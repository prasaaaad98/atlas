// Request budgets reserve conservative allowance before HTTP, including unknown
// outcomes. Rows are never refunded; this favors under-use over quota overspend.
// Called by the generic request-budget API; no provider knowledge lives here.
package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"time"
)

type RequestBudgetConfig struct {
	Key            string    `json:"key"`
	PeriodEnd      time.Time `json:"period_end"`
	Requests       int64     `json:"requests"`
	Rows           int64     `json:"rows"`
	SpacingSeconds float64   `json:"spacing_seconds"`
}
type RequestReservation struct {
	Token       string  `json:"token,omitempty"`
	WaitSeconds float64 `json:"wait_seconds"`
}

func (s *Store) ConfigureRequestBudget(ctx context.Context, c RequestBudgetConfig) error {
	if !limitKeyRE.MatchString(c.Key) || c.Requests < 1 || c.Rows < 0 || math.IsNaN(c.SpacingSeconds) || math.IsInf(c.SpacingSeconds, 0) || c.SpacingSeconds < 1 || !c.PeriodEnd.After(time.Now()) {
		return fmt.Errorf("%w: invalid request budget", ErrInvalid)
	}
	// Conflict never resets counters in a live period, including after restart.
	tag, err := s.pool.Exec(ctx, `INSERT INTO request_budgets(key,period_end,request_budget,row_budget,spacing_seconds)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(key) DO UPDATE SET period_end=$2, request_budget=$3,row_budget=$4,
 spacing_seconds=$5, requests_used=0,rows_reserved=0
 WHERE request_budgets.period_end <= clock_timestamp() AND request_budgets.active_until <= clock_timestamp()`, c.Key, c.PeriodEnd, c.Requests, c.Rows, c.SpacingSeconds)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: budget already configured for active period", ErrInvalid)
	}
	return nil
}

func (s *Store) ReserveRequest(ctx context.Context, key string, rows int64) (RequestReservation, error) {
	if rows < 0 {
		return RequestReservation{}, fmt.Errorf("%w: negative reservation", ErrInvalid)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return RequestReservation{}, err
	}
	defer tx.Rollback(ctx)
	var end, next, active time.Time
	var maxRequests, maxRows, used, reserved int64
	var spacing float64
	// Row lock serializes reservations across workers; clock sampled after locking.
	err = tx.QueryRow(ctx, `SELECT period_end,next_at,active_until,request_budget,row_budget,requests_used,rows_reserved,spacing_seconds FROM request_budgets WHERE key=$1 FOR UPDATE`, key).Scan(&end, &next, &active, &maxRequests, &maxRows, &used, &reserved, &spacing)
	if err != nil {
		return RequestReservation{}, err
	}
	var now time.Time
	if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return RequestReservation{}, err
	}
	// row_budget is a hard row allowance: 0 means metadata-only (zero-row
	// requests). Claim admission cannot know a task's row need, so this is the
	// only place rows are enforced; a shortfall is a distinct, non-retryable
	// error, and nothing is charged.
	if !now.Before(end) {
		return RequestReservation{}, fmt.Errorf("%w: period ended; reconcile account usage", ErrBudgetExhausted)
	}
	if used >= maxRequests || rows > maxRows-reserved {
		return RequestReservation{}, fmt.Errorf("%w: requests %d/%d, rows %d reserved of %d, asked %d",
			ErrBudgetExhausted, used, maxRequests, reserved, maxRows, rows)
	}
	if active.After(next) {
		next = active
	}
	if next.After(now) {
		return RequestReservation{WaitSeconds: next.Sub(now).Seconds()}, nil
	}
	tokenBytes := make([]byte, 16)
	if _, err = rand.Read(tokenBytes); err != nil {
		return RequestReservation{}, err
	}
	token := hex.EncodeToString(tokenBytes)
	// Reserve before I/O. A crash retains charges and holds the slot for 120s;
	// socket timeouts do not bound total wall time, so external concurrency remains
	// best effort if a stalled request outlives this lease. Charges remain reserved.
	_, err = tx.Exec(ctx, `UPDATE request_budgets SET requests_used=requests_used+1,rows_reserved=rows_reserved+$2,
 token=$3,next_at=clock_timestamp()+make_interval(secs=>$4),active_until=clock_timestamp()+interval '120 seconds' WHERE key=$1`, key, rows, token, spacing)
	if err != nil {
		return RequestReservation{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return RequestReservation{}, err
	}
	return RequestReservation{Token: token}, nil
}

func (s *Store) FinishRequest(ctx context.Context, key, token string, cooldown float64) error {
	if cooldown < 0 || math.IsNaN(cooldown) || math.IsInf(cooldown, 0) {
		return fmt.Errorf("%w: invalid cooldown", ErrInvalid)
	}
	// Token comparison fences an old worker from releasing a newer reservation.
	tag, err := s.pool.Exec(ctx, `UPDATE request_budgets SET token=NULL,active_until=clock_timestamp(),
 next_at=greatest(next_at,clock_timestamp()+make_interval(secs=>$3)) WHERE key=$1 AND token=$2`, key, token, cooldown)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: stale request permit", ErrInvalid)
	}
	return nil
}
