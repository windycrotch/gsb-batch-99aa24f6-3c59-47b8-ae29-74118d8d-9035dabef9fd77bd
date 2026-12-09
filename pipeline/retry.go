package pipeline

import (
	"context"
	"time"

	"github.com/siddontang/go-log/log"
)

// RetryPolicy bounds the attempts made for one unit of work and the backoff
// between attempts. The budget is deliberately finite: a dependency that
// stays broken exhausts the budget and the owning pipeline stops cleanly
// instead of retrying forever or crashing the process.
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts (including the first).
	MaxAttempts int
	// BaseDelay is the backoff after the first failed attempt.
	BaseDelay time.Duration
	// MaxDelay caps the exponential backoff.
	MaxDelay time.Duration
}

func defaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    time.Second,
	}
}

// retry runs fn until it succeeds, the attempt budget is exhausted, or ctx is
// canceled. All attempts for one logical event run sequentially on the same
// goroutine, which preserves per-pipeline event order. The returned error is
// the last error returned by fn (or ctx.Err when the context ended while
// waiting).
func retry(ctx context.Context, policy RetryPolicy, what string, fn func(attempt int) error) error {
	if policy.MaxAttempts < 1 {
		policy.MaxAttempts = 1
	}
	if policy.BaseDelay <= 0 {
		policy.BaseDelay = 100 * time.Millisecond
	}
	if policy.MaxDelay <= 0 {
		policy.MaxDelay = time.Second
	}

	var lastErr error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		lastErr = fn(attempt)
		if lastErr == nil {
			if attempt > 1 {
				log.Infof("[retry] %s succeeded on attempt %d/%d", what, attempt, policy.MaxAttempts)
			}
			return nil
		}

		if attempt == policy.MaxAttempts {
			log.Errorf("[retry] %s exhausted budget after %d attempts: %v", what, policy.MaxAttempts, lastErr)
			break
		}

		delay := backoffDelay(policy.BaseDelay, policy.MaxDelay, attempt)
		log.Warnf(
			"[retry] %s attempt %d/%d failed: %v; next attempt in %s",
			what, attempt, policy.MaxAttempts, lastErr, delay,
		)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	return lastErr
}

// backoffDelay returns base * 2^(failedAttempt-1), capped at max.
func backoffDelay(base, max time.Duration, failedAttempt int) time.Duration {
	d := base << (failedAttempt - 1)
	if d <= 0 || d > max {
		return max
	}
	return d
}
