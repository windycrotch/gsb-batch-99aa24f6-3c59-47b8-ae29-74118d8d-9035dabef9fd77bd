package getstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// scriptedRetryClient replays a fixed sequence of responses/errors, one per
// call. Panics (via index out of range) if called more times than scripted —
// that's a test bug, not a case to handle gracefully.
type scriptedRetryClient struct {
	calls     int
	responses []func() (*http.Response, error)
}

func (s *scriptedRetryClient) Do(_ *http.Request) (*http.Response, error) {
	step := s.responses[s.calls]
	s.calls++
	return step()
}

func canned(status int, body string, headers map[string]string) func() (*http.Response, error) {
	return func() (*http.Response, error) {
		h := http.Header{}
		h.Set("Content-Type", "application/json")
		for k, v := range headers {
			h.Set(k, v)
		}
		return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	}
}

func newRetryTestClient(t *testing.T, script *scriptedRetryClient, cfg *RetryConfig) *Client {
	t.Helper()
	opts := []ClientOption{WithHTTPClient(script)}
	if cfg != nil {
		opts = append(opts, WithRetry(*cfg))
	}
	c, err := newClient("key", "secret", opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func doGET(c *Client) error {
	var out map[string]any
	_, err := MakeRequest[map[string]any, map[string]any](c, context.Background(), http.MethodGet, "/api/v2/x", url.Values{}, nil, &out, nil)
	return err
}

func TestRetryDisabledByDefault(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, map[string]string{"Retry-After": "1"}),
	}}
	err := doGET(newRetryTestClient(t, script, nil))
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}
	if script.calls != 1 {
		t.Fatalf("want 1 call, got %d", script.calls)
	}
}

func TestRetryEnabledGet429ThenSuccess(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil),
		canned(200, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	if err := doGET(c); err != nil {
		t.Fatalf("want success, got %v", err)
	}
	if script.calls != 2 {
		t.Fatalf("want 2 calls, got %d", script.calls)
	}
}

func TestRetryEnabledHead429ThenSuccess(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil),
		canned(200, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	var out map[string]any
	_, err := MakeRequest[map[string]any, map[string]any](c, context.Background(), http.MethodHead, "/api/v2/x", url.Values{}, nil, &out, nil)
	if err != nil {
		t.Fatalf("want success, got %v", err)
	}
	if script.calls != 2 {
		t.Fatalf("want 2 calls, got %d", script.calls)
	}
}

// Guards shouldRetry's ErrRateLimited||ErrTransport gate: a 5xx (ErrApiResponse
// only) must not be retried even with retry enabled, unlike a 429 or a
// transport error.
func TestRetryEnabledDoesNotRetry5xx(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(500, `{"code":1,"message":"boom"}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	err := doGET(c)
	if !errors.Is(err, ErrApiResponse) || errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrApiResponse (not ErrRateLimited), got %v", err)
	}
	if script.calls != 1 {
		t.Fatalf("want exactly 1 call (5xx must not be retried), got %d", script.calls)
	}
}

// A ctx cancellation during the backoff wait must return promptly, make no
// further attempt, and still emit the final-failure ERROR log (Fix for the
// silent-exit gap: every other final-failure path logs via logRequestFailed).
// Retry-After makes retryDelay deterministic (no jitter), and the fake cancels
// the context synchronously on the first response so the ctx.Done() branch of
// the select is already ready when the loop reaches it — no real sleep, no race.
func TestRetryCtxCancelDuringBackoffEmitsRequestFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		func() (*http.Response, error) {
			resp, err := canned(429, `{}`, map[string]string{"Retry-After": "5"})()
			cancel()
			return resp, err
		},
		canned(429, `{}`, map[string]string{"Retry-After": "5"}),
	}}
	rec := &recordingLogger{}
	c, err := newClient("key", "secret",
		WithHTTPClient(script), WithLogger(rec),
		WithRetry(RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: 50 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	_, err = MakeRequest[map[string]any, map[string]any](c, ctx, http.MethodGet, "/api/v2/x", url.Values{}, nil, &out, nil)
	if err == nil {
		t.Fatal("want error")
	}
	if !errors.Is(err, ErrTransport) {
		t.Fatalf("want ErrTransport wrapping ctx.Err(), got %v", err)
	}
	if script.calls != 1 {
		t.Fatalf("want exactly 1 call (no attempt after ctx cancel), got %d", script.calls)
	}
	count := 0
	for _, e := range rec.errs {
		if strings.Contains(e, "http.request.failed") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("want exactly 1 ERROR http.request.failed, got %d: %v", count, rec.errs)
	}
}

func TestRetryNeverRetriesPost(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	var out map[string]any
	_, err := MakeRequest[map[string]any, map[string]any](c, context.Background(), http.MethodPost, "/api/v2/x", url.Values{}, nil, &out, nil)
	if !errors.Is(err, ErrRateLimited) || script.calls != 1 {
		t.Fatalf("want single rate-limited call, got calls=%d err=%v", script.calls, err)
	}
}

func TestRetryHonorsUnrecoverable(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{"code":9,"message":"nope","unrecoverable":true}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	err := doGET(c)
	if !errors.Is(err, ErrRateLimited) || script.calls != 1 {
		t.Fatalf("want single unrecoverable call, got calls=%d err=%v", script.calls, err)
	}
}

func TestRetryTransportErrorThenSuccess(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		func() (*http.Response, error) { return nil, syscall.ECONNRESET },
		canned(200, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	if err := doGET(c); err != nil {
		t.Fatalf("want success, got %v", err)
	}
	if script.calls != 2 {
		t.Fatalf("want 2 calls, got %d", script.calls)
	}
}

func TestRetryExhaustionSurfacesLastError(t *testing.T) {
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil), canned(429, `{}`, nil), canned(429, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond})
	err := doGET(c)
	if !errors.Is(err, ErrRateLimited) || script.calls != 3 {
		t.Fatalf("want 3 calls ending rate-limited, got calls=%d err=%v", script.calls, err)
	}
}

// With retry enabled, exhausting the attempt budget on 429 must emit exactly
// one ERROR http.request.failed (the final failure), on top of the DEBUG
// retry records — and the rate-limit ERROR must not carry the transport-only
// error.type field. With retry disabled a 429 logs no http.request.failed at
// all (see TestRetryDisabledLoggingMatchesPreRetryBehavior).
func TestRetryExhausted429EmitsFinalErrorLog(t *testing.T) {
	rec := &recordingLogger{}
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil), canned(429, `{}`, nil), canned(429, `{}`, nil),
	}}
	c, err := newClient("key", "secret",
		WithHTTPClient(script), WithLogger(rec),
		WithRetry(RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	if err := doGET(c); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}

	errCount := 0
	for _, e := range rec.errs {
		if !strings.Contains(e, "http.request.failed") {
			continue
		}
		errCount++
		if strings.Contains(e, "error.type=") {
			t.Fatalf("rate-limit final failure must not carry error.type: %q", e)
		}
	}
	if errCount != 1 {
		t.Fatalf("want exactly 1 ERROR http.request.failed, got %d: %v", errCount, rec.errs)
	}

	debugRetries := 0
	for _, e := range rec.debug {
		if strings.Contains(e, "http.request.failed") && strings.Contains(e, "retry.attempt=") {
			debugRetries++
		}
	}
	if debugRetries != 2 {
		t.Fatalf("want 2 DEBUG retry records before the final ERROR, got %d: %v", debugRetries, rec.debug)
	}
}

// Cancelling the context during the backoff wait must return within ~100ms
// (generous bound here for CI jitter; the wait itself is 30s) and must not
// start another attempt.
func TestRetryBackoffCancelReturnsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, map[string]string{"Retry-After": "30"}),
		canned(200, `{}`, nil),
	}}
	c := newRetryTestClient(t, script, &RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: 30 * time.Second})

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	var out map[string]any
	_, err := MakeRequest[map[string]any, map[string]any](c, ctx, http.MethodGet, "/api/v2/x", url.Values{}, nil, &out, nil)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("want error after cancel")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("cancel during backoff took %s, want prompt return", elapsed)
	}
	if script.calls != 1 {
		t.Fatalf("no new attempt after cancel: want 1 call, got %d", script.calls)
	}
}

// 100 concurrent GETs each hit one 429 then succeed on retry. The backoff
// waits must not block other goroutines: P95 per-request latency stays well
// under the 2s budget.
func TestRetryConcurrent429RecoveryP95(t *testing.T) {
	var seen sync.Map
	var total atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		total.Add(1)
		w.Header().Set("Content-Type", "application/json")
		key := r.URL.Query().Get("client")
		if _, loaded := seen.LoadOrStore(key, struct{}{}); !loaded {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, err := newClient("key", "secret",
		WithBaseUrl(srv.URL),
		WithRetry(RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: 100 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}

	const n = 100
	durations := make([]time.Duration, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			var out map[string]any
			q := url.Values{"client": {fmt.Sprintf("%d", i)}}
			_, errs[i] = MakeRequest[map[string]any, map[string]any](c, context.Background(), http.MethodGet, "/api/v2/x", q, nil, &out, nil)
			durations[i] = time.Since(start)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d failed: %v", i, err)
		}
	}
	if got := int(total.Load()); got != 2*n {
		t.Fatalf("want %d server hits (1x429 + 1x200 per request), got %d", 2*n, got)
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(0.95*float64(n))-1]
	if p95 > 2*time.Second {
		t.Fatalf("P95 latency %s exceeds 2s budget", p95)
	}
}

func TestRetryDelayClampAndJitterBounds(t *testing.T) {
	c := &Client{retry: RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: 30 * time.Second}}
	rateLimited := &StreamError{sentinel: ErrRateLimited, RetryAfter: 600 * time.Second}
	if d := c.retryDelay(rateLimited, 0); d != 30*time.Second {
		t.Fatalf("want clamp to 30s, got %s", d)
	}
	transport := &StreamError{sentinel: ErrTransport}
	for attempt := 0; attempt < 3; attempt++ {
		ceil := time.Second << uint(attempt)
		if ceil > c.retry.MaxBackoff {
			ceil = c.retry.MaxBackoff
		}
		for i := 0; i < 50; i++ {
			if d := c.retryDelay(transport, attempt); d < 0 || d > ceil {
				t.Fatalf("attempt %d: delay %s out of [0,%s]", attempt, d, ceil)
			}
		}
	}
}

// Cross-SDK schema rule: error.type is a closed transport-only enum
// (connection_reset/timeout/dns_failure/tls_handshake_failed/unknown), so a
// retried 429 must not carry it, while a retried transport error must.
func TestRetryLogSchemaErrorTypePresenceMatchesFailureKind(t *testing.T) {
	rec := &recordingLogger{}
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil),
		canned(200, `{}`, nil),
	}}
	c, err := newClient("key", "secret",
		WithHTTPClient(script), WithLogger(rec),
		WithRetry(RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	if err := doGET(c); err != nil {
		t.Fatalf("want success, got %v", err)
	}
	var line429 string
	for _, e := range rec.debug {
		if strings.Contains(e, "http.request.failed") {
			line429 = e
		}
	}
	if line429 == "" {
		t.Fatalf("want a retry http.request.failed DEBUG log: %v", rec.debug)
	}
	if !strings.Contains(line429, "retry.attempt=1") {
		t.Fatalf("want retry.attempt=1, got %q", line429)
	}
	if strings.Contains(line429, "error.type=") {
		t.Fatalf("429 retry log must not carry error.type: %q", line429)
	}

	rec2 := &recordingLogger{}
	script2 := &scriptedRetryClient{responses: []func() (*http.Response, error){
		func() (*http.Response, error) { return nil, syscall.ECONNRESET },
		canned(200, `{}`, nil),
	}}
	c2, err := newClient("key", "secret",
		WithHTTPClient(script2), WithLogger(rec2),
		WithRetry(RetryConfig{Enabled: true, MaxAttempts: 3, MaxBackoff: time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	if err := doGET(c2); err != nil {
		t.Fatalf("want success, got %v", err)
	}
	var lineTransport string
	for _, e := range rec2.debug {
		if strings.Contains(e, "http.request.failed") {
			lineTransport = e
		}
	}
	if lineTransport == "" {
		t.Fatalf("want a retry http.request.failed DEBUG log: %v", rec2.debug)
	}
	if !strings.Contains(lineTransport, "error.type=connection_reset") {
		t.Fatalf("transport retry log must carry error.type=connection_reset: %q", lineTransport)
	}
}

// Retry disabled must reproduce today's logging exactly: one ERROR
// http.request.failed on transport failure, none on a non-retried 429.
func TestRetryDisabledLoggingMatchesPreRetryBehavior(t *testing.T) {
	rec := &recordingLogger{}
	script := &scriptedRetryClient{responses: []func() (*http.Response, error){
		func() (*http.Response, error) { return nil, syscall.ECONNRESET },
	}}
	c, err := newClient("key", "secret", WithHTTPClient(script), WithLogger(rec))
	if err != nil {
		t.Fatal(err)
	}
	if err := doGET(c); !errors.Is(err, ErrTransport) {
		t.Fatalf("want ErrTransport, got %v", err)
	}
	count := 0
	for _, e := range rec.errs {
		if strings.Contains(e, "http.request.failed") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("want exactly 1 ERROR http.request.failed, got %d: %v", count, rec.errs)
	}

	rec2 := &recordingLogger{}
	script2 := &scriptedRetryClient{responses: []func() (*http.Response, error){
		canned(429, `{}`, nil),
	}}
	c2, err := newClient("key", "secret", WithHTTPClient(script2), WithLogger(rec2))
	if err != nil {
		t.Fatal(err)
	}
	if err := doGET(c2); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}
	for _, e := range rec2.errs {
		if strings.Contains(e, "http.request.failed") {
			t.Fatalf("non-retried 429 must not emit http.request.failed: %v", rec2.errs)
		}
	}
}
