package pipeline

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrensioRetrySucceedsAfterTransientFailures(t *testing.T) {
	var calls int32
	policy := RetryPolicy{MaxAttempts: 5, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}

	err := retry(context.Background(), policy, "unit-test", func(attempt int) error {
		atomic.AddInt32(&calls, 1)
		if attempt < 3 {
			return errors.New("leader not available")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("expected 3 attempts, got %d", got)
	}
}

func TestPrensioRetryExhaustsBudget(t *testing.T) {
	var calls int32
	wantErr := errors.New("broker down")
	policy := RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}

	start := time.Now()
	err := retry(context.Background(), policy, "unit-test", func(attempt int) error {
		atomic.AddInt32(&calls, 1)
		return wantErr
	})
	elapsed := time.Since(start)

	if !errors.Is(err, wantErr) {
		t.Fatalf("expected last error %v, got %v", wantErr, err)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("expected exactly 3 attempts, got %d", got)
	}
	// Backoff sleeps are 1ms + 2ms(capped)... attempt1 fail -> 1ms,
	// attempt2 fail -> 2ms; must not hang.
	if elapsed > 5*time.Second {
		t.Fatalf("retry took too long: %s", elapsed)
	}
}

func TestPrensioRetryContextCancellation(t *testing.T) {
	policy := RetryPolicy{MaxAttempts: 10, BaseDelay: 5 * time.Second, MaxDelay: 10 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := retry(ctx, policy, "unit-test", func(attempt int) error {
		return errors.New("still failing")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("retry did not abort promptly: %s", time.Since(start))
	}
}

func TestPrensioBackoffDelay(t *testing.T) {
	base := 100 * time.Millisecond
	max := time.Second
	cases := []struct {
		failedAttempt int
		want          time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, time.Second}, // 1600ms capped
		{6, time.Second},
	}
	for _, tc := range cases {
		if got := backoffDelay(base, max, tc.failedAttempt); got != tc.want {
			t.Errorf("backoffDelay(%d) = %s, want %s", tc.failedAttempt, got, tc.want)
		}
	}
}
