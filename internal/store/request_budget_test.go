// Request reservations count before network I/O; concurrent callers cannot spend
// the same account allowance. Real PostgreSQL tests include stale completion.
package store

import (
	"context"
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
