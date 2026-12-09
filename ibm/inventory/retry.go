// Package inventory contains the framework-agnostic, testable core of the
// region-matrix driven multi-region inventory: bounded retries for regional
// API calls, a concurrency-safe typed client registry, the account-level
// service-instance catalog (fetched at most once per lifecycle) and the
// paginated listers used by the Steampipe table hydrates.
//
// The package deliberately has no dependency on the Steampipe plugin SDK so
// that the same code paths exercised by the production table functions can be
// driven directly against a local fake IBM Cloud endpoint in tests.
package inventory

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Policy controls bounded retries for a single regional API call.
//
// Retries are always local to the call being retried (one region page, one
// account-catalog request). The region fan-out and the account catalog are
// owned by the matrix / catalog layers, so a retry can never re-trigger a
// fetch for another region or for the account-level service instance list.
type Policy struct {
	// MaxAttempts is the total number of attempts including the first one.
	// A value <= 0 defaults to 4.
	MaxAttempts int

	// BaseDelay is the delay before the first retry.
	BaseDelay time.Duration

	// MaxDelay caps the exponential backoff (and any Retry-After hint).
	MaxDelay time.Duration

	// Multiplier is the exponential backoff factor.
	Multiplier float64

	// Jitter is the fractional random perturbation applied to each delay
	// (0 disables jitter; 0.25 is the production default).
	Jitter float64

	// Sleep waits for the backoff. The default implementation is
	// context-aware. Tests may replace it with a no-op.
	Sleep func(ctx context.Context, d time.Duration) error
}

// DefaultPolicy returns the production retry policy: up to 4 attempts with
// exponential backoff, jitter and context-aware sleeps.
func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts: 4,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    2 * time.Second,
		Multiplier:  2,
		Jitter:      0.25,
	}
}

// FastPolicy returns a policy with no real waiting. It is intended for tests
// that exercise retry/ exhaustion behaviour deterministically.
func FastPolicy() Policy {
	p := DefaultPolicy()
	p.BaseDelay = time.Millisecond
	p.MaxDelay = 5 * time.Millisecond
	p.Jitter = 0
	p.Sleep = func(ctx context.Context, _ time.Duration) error {
		return ctx.Err()
	}
	return p
}

// PolicyFromEnv builds a policy from the IBM_RETRY_* environment overrides,
// falling back to DefaultPolicy. The production table hydrates call this on
// every regional page so test harnesses can shrink backoff without editing
// code.
func PolicyFromEnv() Policy {
	p := DefaultPolicy()
	if v := os.Getenv("IBM_RETRY_MAX_ATTEMPTS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			p.MaxAttempts = n
		}
	}
	if v := os.Getenv("IBM_RETRY_BASE_DELAY_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil && ms >= 0 {
			p.BaseDelay = time.Duration(ms) * time.Millisecond
		}
	}
	if v := os.Getenv("IBM_RETRY_MAX_DELAY_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil && ms >= 0 {
			p.MaxDelay = time.Duration(ms) * time.Millisecond
		}
	}
	if v := os.Getenv("IBM_RETRY_JITTER"); v == "0" || strings.EqualFold(v, "false") {
		p.Jitter = 0
	}
	return p
}

func (p Policy) withDefaults() Policy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultPolicy().MaxAttempts
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = DefaultPolicy().BaseDelay
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = DefaultPolicy().MaxDelay
	}
	if p.Multiplier <= 0 {
		p.Multiplier = DefaultPolicy().Multiplier
	}
	if p.Sleep == nil {
		p.Sleep = defaultSleep
	}
	return p
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// CallResult carries the observable HTTP outcome of one attempt.
type CallResult struct {
	// StatusCode is the HTTP status code when the SDK exposed a response.
	// 0 means no HTTP status was available.
	StatusCode int

	// RetryAfter is the parsed Retry-After hint (delay form).
	RetryAfter time.Duration
}

// CallFunc performs one API attempt.
type CallFunc func(ctx context.Context) (CallResult, error)

// Attempt describes one failed (or final) attempt for diagnostics.
type Attempt struct {
	Number     int
	StatusCode int
	Delay      time.Duration
	Err        error
}

// Report summarises a Do call.
type Report struct {
	Attempts    int
	Retries     int
	StatusCodes []int
	Delays      []time.Duration
}

// ErrRetryExhausted wraps the last error when all attempts were consumed.
// Callers can use errors.Is to distinguish exhaustion from a non-retryable
// failure or cancellation.
var ErrRetryExhausted = errors.New("retry attempts exhausted")

// Do invokes call with bounded, context-aware retries.
//
// Retryable conditions are HTTP 429/5xx statuses and transient transport
// errors. Context cancellation is never retried: it propagates immediately.
// A non-retryable error also fails immediately (no silent empty result).
func Do(ctx context.Context, policy Policy, call CallFunc, onAttempt func(Attempt)) (*Report, error) {
	p := policy.withDefaults()
	rep := &Report{}

	var lastErr error
	var lastStatus int

	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return rep, err
		}

		res, err := call(ctx)
		rep.Attempts++
		rep.StatusCodes = append(rep.StatusCodes, res.StatusCode)

		if err == nil {
			return rep, nil
		}
		lastErr = err
		lastStatus = res.StatusCode

		// Cancellation/deadline always wins and must not be retried.
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return rep, ctx.Err()
		}

		if !Retryable(res.StatusCode, err) {
			// Explicit, immediate failure for permanent errors.
			return rep, err
		}

		if attempt == p.MaxAttempts {
			break
		}

		delay := p.backoff(attempt, res.RetryAfter)
		rep.Retries++
		rep.Delays = append(rep.Delays, delay)
		if onAttempt != nil {
			onAttempt(Attempt{Number: attempt, StatusCode: res.StatusCode, Delay: delay, Err: err})
		}
		if sleepErr := p.Sleep(ctx, delay); sleepErr != nil {
			return rep, sleepErr
		}
	}

	return rep, fmt.Errorf("%w after %d attempt(s) (last_http_status=%d): %w",
		ErrRetryExhausted, p.MaxAttempts, lastStatus, lastErr)
}

// backoff computes the delay before retry number `attempt` (1-based retry
// index): exponential growth capped at MaxDelay, with optional jitter and
// respect for a server Retry-After hint.
func (p Policy) backoff(attempt int, retryAfter time.Duration) time.Duration {
	delay := float64(p.BaseDelay) * math.Pow(p.Multiplier, float64(attempt-1))
	if max := float64(p.MaxDelay); delay > max {
		delay = max
	}
	if retryAfter > time.Duration(delay) {
		delay = float64(retryAfter)
	}
	if p.Jitter > 0 {
		factor := 1 + p.Jitter*(rand.Float64()*2-1)
		if factor < 0 {
			factor = 0
		}
		delay *= factor
	}
	return time.Duration(delay)
}

// Retryable reports whether an attempt failure is worth retrying.
func Retryable(statusCode int, err error) bool {
	switch statusCode {
	case 429, 500, 502, 503, 504:
		return true
	}
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Timeout() {
			return true
		}
		if errors.Is(urlErr.Err, context.Canceled) || errors.Is(urlErr.Err, context.DeadlineExceeded) {
			return false
		}
		if isTransientTransportMessage(urlErr.Err.Error()) {
			return true
		}
	}

	// IBM go-sdk-core v5 surfaces HTTP error statuses as plain fmt.Errorf
	// messages (e.g. "Too Many Requests"); the COS SDK returns awserr values.
	if sc := StatusCodeFromError(err); sc > 0 {
		switch sc {
		case 429, 500, 502, 503, 504:
			return true
		}
	}
	return isTransientTransportMessage(err.Error())
}

// StatusCodeFromError extracts an HTTP status code from SDK error types that
// expose one (AWS-style awserr.RequestFailure and friends).
func StatusCodeFromError(err error) int {
	if err == nil {
		return 0
	}
	var sc interface{ StatusCode() int }
	if errors.As(err, &sc) {
		return sc.StatusCode()
	}
	return 0
}

// RetryAfterFromHeader parses an HTTP Retry-After header value (delta-seconds
// or HTTP-date). It returns 0 when absent/unparseable.
func RetryAfterFromHeader(h httpHeader) time.Duration {
	if h == nil {
		return 0
	}
	v := h.Get("Retry-After")
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// httpHeader is the minimal header surface used by RetryAfterFromHeader,
// satisfied by net/http.Header and the IBM SDK DetailedResponse.Headers.
type httpHeader interface {
	Get(string) string
}

func isTransientTransportMessage(msg string) bool {
	m := strings.ToLower(msg)
	needles := []string{
		"too many requests",
		"rate limit",
		"rate-limit",
		"429",
		"temporarily unavailable",
		"service unavailable",
		"bad gateway",
		"gateway timeout",
		"internal server error",
		"connection reset",
		"connection refused",
		"connection abort",
		"broken pipe",
		"eof",
		"i/o timeout",
		"timeout",
		"network is unreachable",
		"no such host",
		"tls handshake timeout",
	}
	for _, n := range needles {
		if strings.Contains(m, n) {
			return true
		}
	}
	return false
}
