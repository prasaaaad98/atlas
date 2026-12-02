// Request reservations count before network I/O; concurrent callers cannot spend
// the same account allowance. Real PostgreSQL tests include stale completion.
package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRequestBudgetReservationAndStaleFinish(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	cfg := RequestBudgetConfig{Key: "sample", PeriodEnd: time.Now().Add(time.Hour), Requests: 2, Rows: 100, SpacingSeconds: 10}
	if err := s.ConfigureRequestBudget(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	a, err := s.ReserveRequest(ctx, "sample", 30)
	if err != nil || a.Token == "" {
		t.Fatalf("reserve: %+v %v", a, err)
	}
	b, err := s.ReserveRequest(ctx, "sample", 30)
	if err != nil || b.Token != "" || b.WaitSeconds <= 0 {
		t.Fatalf("concurrent: %+v %v", b, err)
	}
	if err := s.FinishRequest(ctx, "sample", "incorrect", 0); err == nil {
		t.Fatal("stale finish accepted")
	}
	if err := s.FinishRequest(ctx, "sample", a.Token, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfigureRequestBudget(ctx, cfg); err == nil {
		t.Fatal("configuration reset live budget")
	}
	if _, err := s.ReserveRequest(ctx, "sample", 101); err == nil {
		t.Fatal("oversized request accepted")
	}
}

func TestRequestBudgetConcurrentAndCrashCharges(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if err := s.ConfigureRequestBudget(ctx, RequestBudgetConfig{Key: "race", PeriodEnd: time.Now().Add(time.Hour), Requests: 2, Rows: 50, SpacingSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	tokens := make(chan string, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, e := s.ReserveRequest(ctx, "race", 25)
			if e == nil && r.Token != "" {
				tokens <- r.Token
			}
		}()
	}
	wg.Wait()
	close(tokens)
	if len(tokens) != 1 {
		t.Fatalf("permits %d", len(tokens))
	}
	// Simulate elapsed lease/cooldown; the unknown attempt's charges remain.
	if _, err := s.pool.Exec(ctx, `UPDATE request_budgets SET active_until=now()-interval '1 second', next_at=now()-interval '1 second' WHERE key='race'`); err != nil {
		t.Fatal(err)
	}
	r, err := s.ReserveRequest(ctx, "race", 25)
	if err != nil || r.Token == "" {
		t.Fatalf("second %+v %v", r, err)
	}
	if _, err = s.ReserveRequest(ctx, "race", 1); err == nil {
		t.Fatal("exhausted budget accepted")
	}
}

func TestRequestBudgetWaitDoesNotConsumeTaskAttempts(t *testing.T) {
	for _, condition := range []string{
		"next_at=now()+interval '1 hour'",
		"active_until=now()+interval '1 hour'",
		"period_end=now()-interval '1 second'",
		"requests_used=request_budget",
		"rows_reserved=row_budget",
	} {
		t.Run(condition, func(t *testing.T) {
			s := newStore(t)
			ctx := context.Background()
			if _, err := s.UpsertLimitKey(ctx, LimitKey{Key: "src", MaxConcurrency: 1, RPM: 1000}); err != nil {
				t.Fatal(err)
			}
			if err := s.ConfigureRequestBudget(ctx, RequestBudgetConfig{Key: "src", PeriodEnd: time.Now().Add(time.Hour), Requests: 10, Rows: 100, SpacingSeconds: 10}); err != nil {
				t.Fatal(err)
			}
			mustRegister(t, s, oneTaskKeyed("budgeted", "src"))
			run := mustSubmit(t, s, "budgeted", "2026-11-24", "live")
			if _, err := s.pool.Exec(ctx, "UPDATE request_budgets SET "+condition+" WHERE key='src'"); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 5; i++ {
				if _, ok, err := s.Claim(ctx, ClaimRequest{WorkerID: "poller"}); err != nil || ok {
					t.Fatalf("busy budget admitted: ok=%v err=%v", ok, err)
				}
			}
			var attempts int
			if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM task_attempts WHERE run_id=$1", run.ID).Scan(&attempts); err != nil || attempts != 0 {
				t.Fatalf("attempts=%d err=%v", attempts, err)
			}
			mustRegister(t, s, wideDef("unrelated", 1, 1))
			mustSubmit(t, s, "unrelated", "2026-11-24", "backfill")
			if c := mustClaim(t, s, "other"); c.PipelineName != "unrelated" {
				t.Fatal("budget blocked unrelated work")
			}
			// Simulate replenishment/elapsed cooldown only in this isolated test DB.
			if _, err := s.pool.Exec(ctx, "UPDATE request_budgets SET next_at=now()-interval '1 second',active_until=now()-interval '1 second',period_end=now()+interval '1 hour',requests_used=0,rows_reserved=0 WHERE key='src'"); err != nil {
				t.Fatal(err)
			}
			c := mustClaim(t, s, "resumed")
			if c.PipelineName != "budgeted" || c.AttemptNumber != 1 {
				t.Fatalf("resume %+v", c)
			}
		})
	}
}

func TestRequestBudgetSerializesTaskAdmission(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.UpsertLimitKey(ctx, LimitKey{Key: "src", MaxConcurrency: 5, RPM: 1000}); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfigureRequestBudget(ctx, RequestBudgetConfig{Key: "src", PeriodEnd: time.Now().Add(time.Hour), Requests: 10, Rows: 100, SpacingSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	mustRegister(t, s, oneTaskKeyed("budgeted", "src"))
	mustSubmit(t, s, "budgeted", "2026-11-24", "backfill")
	mustSubmit(t, s, "budgeted", "2026-11-25", "backfill")
	first := mustClaim(t, s, "one")
	if _, ok, err := s.Claim(ctx, ClaimRequest{WorkerID: "two"}); err != nil || ok {
		t.Fatalf("second live task: %v %v", ok, err)
	}
	permit, err := s.ReserveRequest(ctx, "src", 24)
	if err != nil || permit.Token == "" {
		t.Fatalf("permit %+v %v", permit, err)
	}
	if err = s.FinishRequest(ctx, "src", permit.Token, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Start(ctx, first.AttemptID, StartRequest{FencingToken: first.FencingToken}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Complete(ctx, first.AttemptID, CompleteRequest{FencingToken: first.FencingToken}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Claim(ctx, ClaimRequest{WorkerID: "cooldown"}); err != nil || ok {
		t.Fatalf("cooldown admitted: %v %v", ok, err)
	}
	if _, err = s.pool.Exec(ctx, "UPDATE request_budgets SET next_at=now()-interval '1 second' WHERE key='src'"); err != nil {
		t.Fatal(err)
	}
	if c := mustClaim(t, s, "two"); c.AttemptNumber != 1 {
		t.Fatalf("attempt %+v", c)
	}
	var used int
	if err = s.pool.QueryRow(ctx, "SELECT requests_used FROM request_budgets WHERE key='src'").Scan(&used); err != nil || used != 1 {
		t.Fatalf("admission charged budget: %d %v", used, err)
	}
}

func TestRequestBudgetZeroRowAllowanceAdmitsMetadataTask(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.UpsertLimitKey(ctx, LimitKey{Key: "src", MaxConcurrency: 1, RPM: 1000}); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfigureRequestBudget(ctx, RequestBudgetConfig{Key: "src", PeriodEnd: time.Now().Add(time.Hour), Requests: 1, Rows: 0, SpacingSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	mustRegister(t, s, oneTaskKeyed("metadata", "src"))
	mustSubmit(t, s, "metadata", "2026-11-24", "backfill")
	mustClaim(t, s, "metadata-worker")
	if permit, err := s.ReserveRequest(ctx, "src", 0); err != nil || permit.Token == "" {
		t.Fatalf("zero-row permit: %+v %v", permit, err)
	}
}

// Failure test: a task is admitted while some rows remain, but its request needs
// more rows than are left. Reserve must refuse with ErrBudgetExhausted (not a
// generic invalid request) and charge nothing; a zero-row request still fits.
func TestRequestBudgetRowShortfallIsDistinctAndUncharged(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.UpsertLimitKey(ctx, LimitKey{Key: "src", MaxConcurrency: 1, RPM: 1000}); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfigureRequestBudget(ctx, RequestBudgetConfig{Key: "src", PeriodEnd: time.Now().Add(time.Hour), Requests: 5, Rows: 100, SpacingSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, "UPDATE request_budgets SET rows_reserved=95 WHERE key='src'"); err != nil {
		t.Fatal(err)
	}
	mustRegister(t, s, oneTaskKeyed("rows", "src"))
	mustSubmit(t, s, "rows", "2026-11-24", "backfill")
	mustClaim(t, s, "rows-worker") // 5 rows left: admission cannot know the need
	_, err := s.ReserveRequest(ctx, "src", 24)
	if !errors.Is(err, ErrBudgetExhausted) || errors.Is(err, ErrInvalid) {
		t.Fatalf("shortfall error: %v", err)
	}
	var used, rows int
	if err = s.pool.QueryRow(ctx, "SELECT requests_used, rows_reserved FROM request_budgets WHERE key='src'").Scan(&used, &rows); err != nil || used != 0 || rows != 95 {
		t.Fatalf("shortfall charged: used=%d rows=%d %v", used, rows, err)
	}
	if permit, err := s.ReserveRequest(ctx, "src", 0); err != nil || permit.Token == "" {
		t.Fatalf("zero-row permit after shortfall: %+v %v", permit, err)
	}
}
