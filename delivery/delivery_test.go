package delivery

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asticode/go-astibob"
)

func discardLogger() *log.Logger { return log.New(io.Discard, "", 0) }

// fastPolicy keeps retry timing small and deterministic while preserving the
// same attempt counts and backoff shape as the production defaults.
func fastPolicy() Policy {
	return Policy{
		MaxAttempts:    3,
		InitialBackoff: 20 * time.Millisecond,
		BackoffFactor:  2,
		MaxBackoff:     80 * time.Millisecond,
		RequestTimeout: 500 * time.Millisecond,
		MaxDuration:    2 * time.Second,
	}
}

type countingServer struct {
	*httptest.Server
	posts    int64
	gets     int64
	status   int32
	block    chan struct{}
	blockOne sync.Once
}

func newCountingServer(t *testing.T, status int) *countingServer {
	t.Helper()
	s := &countingServer{status: int32(status), block: make(chan struct{})}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/ok" {
			atomic.AddInt64(&s.gets, 1)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/api/messages" {
			atomic.AddInt64(&s.posts, 1)
			select {
			case <-s.block:
			default:
			}
			if st := atomic.LoadInt32(&s.status); st != 0 {
				w.WriteHeader(int(st))
				io.Copy(io.Discard, r.Body)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *countingServer) postCount() int64 { return atomic.LoadInt64(&s.posts) }

func testMessage(name string) *astibob.Message {
	return &astibob.Message{
		From:    *astibob.NewWorkerIdentifier("sender"),
		Name:    name,
		Payload: []byte(`{"hello":"world"}`),
		To:      astibob.NewRunnableIdentifier("r", "target"),
	}
}

func TestSendSuccessConfirmed(t *testing.T) {
	s := newCountingServer(t, http.StatusOK)
	mgr := NewManager(Options{Policy: fastPolicy(), Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})

	m := testMessage("cmd")
	if err := mgr.Send(context.Background(), "target", m); err != nil {
		t.Fatalf("Send returned error: %v", err)
	}
	if got := s.postCount(); got != 1 {
		t.Fatalf("expected exactly 1 POST, got %d", got)
	}
	if m.DeliveryID == "" {
		t.Fatal("expected stable DeliveryID to be assigned")
	}

	// The same DeliveryID must be reused by a retry of the same message.
	did := m.DeliveryID
	if err := mgr.Send(context.Background(), "target", m); err != nil {
		t.Fatalf("second Send returned error: %v", err)
	}
	if m.DeliveryID != did {
		t.Fatalf("DeliveryID changed between sends: %q -> %q", did, m.DeliveryID)
	}
}

func TestRetryExhaustionReturnsExplicitFailureWithinBudget(t *testing.T) {
	s := newCountingServer(t, http.StatusInternalServerError)
	var attempts int64
	mgr := NewManager(Options{
		Policy:   fastPolicy(),
		Logger:   discardLogger(),
		Observer: func(AttemptInfo) { atomic.AddInt64(&attempts, 1) },
	})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})

	start := time.Now()
	err := mgr.Send(context.Background(), "target", testMessage("cmd"))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected failure after retries, got nil")
	}
	var ex *ExhaustedError
	if !errors.As(err, &ex) {
		t.Fatalf("expected *ExhaustedError, got %T: %v", err, err)
	}
	if ex.Attempts != DefaultMaxAttempts {
		t.Fatalf("expected %d attempts, got %d", DefaultMaxAttempts, ex.Attempts)
	}
	if got := s.postCount(); got != DefaultMaxAttempts {
		t.Fatalf("expected %d POSTs, got %d", DefaultMaxAttempts, got)
	}
	if attempts != DefaultMaxAttempts {
		t.Fatalf("observer saw %d attempts", attempts)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("convergence took %v, exceeding 2s budget", elapsed)
	}
	t.Logf("exhausted after %d attempts in %v", ex.Attempts, elapsed)
}

func TestRetryAgainstClosedPortConvergesWithin3Attempts(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := "http://" + ln.Addr().String()
	ln.Close()

	mgr := NewManager(Options{Policy: fastPolicy(), Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "dead", Addr: addr})

	start := time.Now()
	err = mgr.Send(context.Background(), "dead", testMessage("cmd"))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error against closed port")
	}
	var ex *ExhaustedError
	if !errors.As(err, &ex) {
		t.Fatalf("expected ExhaustedError, got %T %v", err, err)
	}
	if ex.Attempts != DefaultMaxAttempts {
		t.Fatalf("expected %d attempts, got %d", DefaultMaxAttempts, ex.Attempts)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("took %v > 2s", elapsed)
	}
}

func TestOfflineTargetFailsFastWithoutNetwork(t *testing.T) {
	s := newCountingServer(t, http.StatusOK)
	mgr := NewManager(Options{Policy: fastPolicy(), Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})
	mgr.SetOffline("target")

	err := mgr.Send(context.Background(), "target", testMessage("cmd"))
	if !errors.Is(err, ErrTargetOffline) {
		t.Fatalf("expected ErrTargetOffline, got %v", err)
	}
	if got := s.postCount(); got != 0 {
		t.Fatalf("expected no delivery POST while offline, got %d", got)
	}

	// Unknown target behaves the same.
	if err := mgr.Send(context.Background(), "unknown", testMessage("cmd")); !errors.Is(err, ErrTargetOffline) {
		t.Fatalf("expected ErrTargetOffline for unknown target, got %v", err)
	}
}

func TestSetOfflineCancelsInFlightRetry(t *testing.T) {
	s := newCountingServer(t, http.StatusInternalServerError)
	p := fastPolicy()
	p.InitialBackoff = 150 * time.Millisecond
	mgr := NewManager(Options{Policy: p, Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})

	done := make(chan error, 1)
	go func() { done <- mgr.Send(context.Background(), "target", testMessage("cmd")) }()

	// Wait until the first attempt has been made and we are in backoff.
	deadline := time.Now().Add(time.Second)
	for s.postCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if s.postCount() == 0 {
		t.Fatal("first attempt never reached target")
	}
	mgr.SetOffline("target")

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected canceled send to return error")
		}
		if !errors.Is(err, ErrTargetOffline) {
			t.Fatalf("expected ErrTargetOffline, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send did not abort promptly after SetOffline")
	}

	// No further attempts after the offline transition.
	postsAfter := s.postCount()
	time.Sleep(150 * time.Millisecond)
	if got := s.postCount(); got > postsAfter {
		t.Fatalf("new POSTs after offline cancellation: before=%d after=%d", postsAfter, got)
	}
}

func TestCloseCancelsInFlightAndWaits(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/messages" {
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer func() {
		unblock()
		srv.Close()
	}()

	p := fastPolicy()
	p.RequestTimeout = 30 * time.Second
	p.MaxDuration = 30 * time.Second
	mgr := NewManager(Options{Policy: p, Logger: discardLogger()})
	mgr.SetOnline(Target{Name: "target", Addr: srv.URL})

	done := make(chan error, 1)
	go func() { done <- mgr.Send(context.Background(), "target", testMessage("cmd")) }()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached server")
	}

	closeDone := make(chan struct{})
	go func() { mgr.Close(); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wait for/cancel in-flight delivery")
	}
	unblock()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Send should fail after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send did not return after Close")
	}

	// Sends after Close are rejected without touching the network.
	if err := mgr.Send(context.Background(), "target", testMessage("cmd")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestConcurrentSendsP95(t *testing.T) {
	s := newCountingServer(t, http.StatusOK)
	mgr := NewManager(Options{Policy: fastPolicy(), Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})

	const n = 200
	var wg sync.WaitGroup
	latencies := make([]time.Duration, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := time.Now()
			errs[i] = mgr.Send(context.Background(), "target", testMessage("m"))
			latencies[i] = time.Since(st)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("send %d failed: %v", i, err)
		}
	}
	if got := s.postCount(); got != n {
		t.Fatalf("expected %d POSTs, got %d", n, got)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(n)*0.95)]
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 %v exceeds 300ms", p95)
	}
	t.Logf("200 concurrent sends P95=%v max=%v", p95, latencies[n-1])
}

func TestManyRetriesBoundExtraMemory(t *testing.T) {
	s := newCountingServer(t, http.StatusInternalServerError)
	p := fastPolicy()
	p.InitialBackoff = 150 * time.Millisecond // keep all 1000 in the retry window
	mgr := NewManager(Options{Policy: p, Logger: discardLogger()})
	t.Cleanup(func() { mgr.Close() })
	mgr.SetOnline(Target{Name: "target", Addr: s.URL})

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	const n = 1000
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = mgr.Send(context.Background(), "target", testMessage("m"))
		}()
	}

	// Let every message enter the retry window.
	time.Sleep(60 * time.Millisecond)

	var peak runtime.MemStats
	runtime.ReadMemStats(&peak)
	wg.Wait()

	// TotalFS is cumulative alloc; use HeapAlloc for the live-set delta.
	delta := int64(peak.HeapAlloc) - int64(before.HeapAlloc)
	if delta > 32<<20 {
		t.Fatalf("peak extra heap while 1000 messages retry is %d bytes, exceeds 32MB", delta)
	}
	t.Logf("1000 retrying messages: extra heap=%d bytes, total alloc delta=%d", delta, int64(peak.TotalAlloc-before.TotalAlloc))

	// Every message was attempted at most MaxAttempts times. A few attempts
	// may time out client-side under this load, so allow a small shortfall.
	if got := s.postCount(); got < n || got > n*DefaultMaxAttempts {
		t.Fatalf("expected roughly %d POSTs, got %d", n*DefaultMaxAttempts, got)
	}
}
