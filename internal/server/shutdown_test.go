package server_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openchami/magellan/internal/server"
	_ "github.com/openchami/magellan/pkg/bmc/vendors"
	"github.com/openchami/magellan/pkg/secrets"
	"github.com/openchami/magellan/pkg/service"
	"github.com/stmcginnis/gofish/schemas"
)

// startDaemon launches a real server on a loopback port and returns its base
// URL plus a cancel func that triggers graceful shutdown (the SIGTERM
// equivalent). The returned wait channel receives ListenAndServe's result.
func startDaemon(t *testing.T, cfg server.Config) (baseURL string, shutdown context.CancelFunc, wait <-chan error) {
	t.Helper()
	// Reserve a free port, then release it for the server to bind.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	svc := service.New(secrets.NewStaticStore("test", "test"))
	svc.Insecure = true
	t.Cleanup(svc.Close)

	cfg.Addr = addr
	srv := server.New(svc, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe(ctx) }()

	// Wait for the listener to come up.
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("daemon did not start listening")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return "http://" + addr, cancel, done
}

func daemonClient() *http.Client {
	return &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
}

func getStatus(t *testing.T, c *http.Client, url string) (int, http.Header) {
	t.Helper()
	res, err := c.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode, res.Header
}

// TestGracefulShutdownDrainsAndRejects verifies the shutdown contract: once
// termination begins, readiness flips to not-ready, new requests get a
// retryable 503, and an already-accepted request is allowed to finish within
// the grace period.
func TestGracefulShutdownDrainsAndRejects(t *testing.T) {
	mock := newControlledMock(t, schemas.OnPowerState)
	gate := make(chan struct{})
	mock.gate = gate

	baseURL, shutdown, wait := startDaemon(t, server.Config{ShutdownGrace: 5 * time.Second})
	client := daemonClient()

	// Start an operation that stays in flight (its reset is gated at the BMC).
	type result struct {
		status int
		body   string
	}
	aDone := make(chan result, 1)
	go func() {
		res, err := client.Post(baseURL+"/v1/power", "application/json",
			strings.NewReader(fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":"off","wait":true,"timeoutSeconds":30}`, mock.srv.URL)))
		if err != nil {
			aDone <- result{status: -1, body: err.Error()}
			return
		}
		defer func() { _ = res.Body.Close() }()
		b, _ := io.ReadAll(res.Body)
		aDone <- result{status: res.StatusCode, body: string(b)}
	}()
	mock.expectReset(t, 15*time.Second)

	// Termination signal: shutdown begins while the operation is in flight.
	shutdown()

	// Readiness must report not-ready so orchestrators drain the node.
	if code, _ := getStatus(t, client, baseURL+"/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz during shutdown = %d, want 503", code)
	}
	// Liveness stays up.
	if code, _ := getStatus(t, client, baseURL+"/healthz"); code != http.StatusOK {
		t.Fatalf("/healthz during shutdown = %d, want 200", code)
	}
	// New requests are rejected with a retryable refusal.
	if code, header := getStatus(t, client, baseURL+"/v1/power?bmc="+mock.srv.URL+"&system=Node0"); code != http.StatusServiceUnavailable {
		t.Fatalf("GET /v1/power during shutdown = %d, want 503", code)
	} else if header.Get("Retry-After") == "" {
		t.Fatal("503 during shutdown must carry a Retry-After header")
	}

	// The accepted operation completes within the grace period.
	close(gate)
	select {
	case r := <-aDone:
		if r.status != http.StatusOK {
			t.Fatalf("in-flight operation status = %d, want 200; body=%s", r.status, r.body)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight operation did not complete within the grace period")
	}

	select {
	case err := <-wait:
		if err != nil {
			t.Fatalf("ListenAndServe returned %v, want nil (drained within grace)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not stop after the in-flight request drained")
	}
}

// TestShutdownLeavesNoBMCGoroutines verifies that when the grace period
// expires with an operation still in flight, the server cancels that
// operation's BMC I/O: once shutdown is over, no goroutine is still talking
// to the BMC.
func TestShutdownLeavesNoBMCGoroutines(t *testing.T) {
	mock := newControlledMock(t, schemas.OnPowerState)
	// The reset handler blocks until the daemon cancels the request (its
	// context is tied to the service lifecycle) — it never releases on its own.
	mock.gate = make(chan struct{})

	// A very short grace period forces the "in-flight at deadline" path.
	baseURL, shutdown, wait := startDaemon(t, server.Config{ShutdownGrace: 300 * time.Millisecond})
	client := daemonClient()

	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		res, err := client.Post(baseURL+"/v1/power", "application/json",
			strings.NewReader(fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":"off","wait":true,"timeoutSeconds":60}`, mock.srv.URL)))
		if err == nil {
			_, _ = io.Copy(io.Discard, res.Body)
			_ = res.Body.Close()
		}
	}()
	mock.expectReset(t, 15*time.Second)
	if n := mock.inFlight.Load(); n == 0 {
		t.Fatal("expected the mock to be serving the gated reset")
	}

	shutdown()

	// The server must stop promptly even though the operation never finishes:
	// the grace period expires, then the service root is cancelled.
	select {
	case <-wait:
	case <-time.After(15 * time.Second):
		t.Fatal("server did not stop after the grace period expired")
	}

	// After shutdown, nothing may still be talking to the BMC: the cancelled
	// request context must have unwound the mock's in-flight handler.
	deadline := time.Now().Add(5 * time.Second)
	for mock.inFlight.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := mock.inFlight.Load(); n != 0 {
		t.Fatalf("%d request(s) still in flight against the BMC after shutdown", n)
	}
}

// TestPowerStateLatencyUnderLoad subjects the daemon to the acceptance load
// shape — 32 concurrent callers alternating conflicting operations across 8
// BMCs — and asserts the power-state query latency budget (P95 <= 300ms,
// P99 <= 800ms).
func TestPowerStateLatencyUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping load test in -short mode")
	}
	const (
		numBMCs    = 8
		numCallers = 32
		warmup     = 500 * time.Millisecond // heat connection pools before measuring
		duration   = 3 * time.Second
	)
	// The acceptance budgets (P95 <= 300ms, P99 <= 800ms) describe a normal
	// build. Under the race detector the test still runs — the concurrent
	// load is exactly what the detector is good at checking — but its
	// instrumentation inflates latency too much for absolute budgets to be
	// meaningful, so they are only asserted on normal builds.
	p95Budget, p99Budget := 300*time.Millisecond, 800*time.Millisecond
	mocks := make([]*controlledMock, numBMCs)
	for i := range mocks {
		initial := schemas.OnPowerState
		if i%2 == 1 {
			initial = schemas.OffPowerState
		}
		mocks[i] = newControlledMock(t, initial)
	}

	baseURL, shutdown, wait := startDaemon(t, server.Config{})
	defer func() {
		shutdown()
		select {
		case <-wait:
		case <-time.After(15 * time.Second):
			t.Error("daemon did not stop after load test")
		}
	}()

	var (
		wg          sync.WaitGroup
		stop        atomic.Bool
		latenciesMu sync.Mutex
		latencies   []time.Duration
	)
	start := time.Now()
	for c := 0; c < numCallers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			client := &http.Client{
				Timeout: 10 * time.Second,
				Transport: &http.Transport{
					TLSClientConfig:       &tls.Config{InsecureSkipVerify: true},
					MaxIdleConnsPerHost:   4,
					ResponseHeaderTimeout: 5 * time.Second,
				},
			}
			ops := []string{"off", "on"}
			warmupEnd := time.Now().Add(warmup)
			for i := 0; !stop.Load(); i++ {
				mock := mocks[(c+i)%numBMCs]
				if i%2 == 0 {
					// Alternate conflicting power operations.
					body := fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":%q}`, mock.srv.URL, ops[(c+i)%2])
					res, err := client.Post(baseURL+"/v1/power", "application/json", strings.NewReader(body))
					if err == nil {
						_, _ = io.Copy(io.Discard, res.Body)
						_ = res.Body.Close()
					}
					continue
				}
				// ... interleaved with power-state queries, which are timed
				// (once the warmup has the connection pools hot).
				qStart := time.Now()
				res, err := client.Get(fmt.Sprintf("%s/v1/power?bmc=%s&system=Node0", baseURL, mock.srv.URL))
				if err == nil {
					var parsed struct {
						PowerState string `json:"powerState"`
					}
					_ = json.NewDecoder(res.Body).Decode(&parsed)
					_ = res.Body.Close()
					if res.StatusCode == http.StatusOK && parsed.PowerState != "" && time.Now().After(warmupEnd) {
						latenciesMu.Lock()
						latencies = append(latencies, time.Since(qStart))
						latenciesMu.Unlock()
					}
				}
			}
		}(c)
	}
	time.Sleep(duration)
	stop.Store(true)
	wg.Wait()
	_ = start

	if raceEnabled {
		// Latency budgets are asserted on normal builds only; this run served
		// as a concurrency correctness check under the race detector.
		t.Logf("race build: %d latency samples collected (budgets not asserted)", len(latencies))
		return
	}
	if len(latencies) < 50 {
		t.Fatalf("too few latency samples (%d) to be meaningful", len(latencies))
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p float64) time.Duration {
		idx := int(p * float64(len(latencies)))
		if idx >= len(latencies) {
			idx = len(latencies) - 1
		}
		return latencies[idx]
	}
	p95, p99 := percentile(0.95), percentile(0.99)
	t.Logf("samples=%d p50=%v p95=%v p99=%v max=%v",
		len(latencies), percentile(0.50), p95, p99, latencies[len(latencies)-1])
	if p95 > p95Budget {
		t.Fatalf("P95 = %v, exceeds the %v budget", p95, p95Budget)
	}
	if p99 > p99Budget {
		t.Fatalf("P99 = %v, exceeds the %v budget", p99, p99Budget)
	}
}
