package worker

import (
	"bytes"
	"encoding/json"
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
	"github.com/asticode/go-astibob/delivery"
)

func testLogger() *log.Logger { return log.New(io.Discard, "", 0) }

// fastDeliveryPolicy mirrors the production retry shape with tight delays so
// tests stay fast and deterministic.
func fastDeliveryPolicy() delivery.Policy {
	return delivery.Policy{
		MaxAttempts:    3,
		InitialBackoff: 20 * time.Millisecond,
		BackoffFactor:  2,
		MaxBackoff:     80 * time.Millisecond,
		RequestTimeout: time.Second,
		MaxDuration:    2 * time.Second,
	}
}

func newTestWorker(t *testing.T, name string, p delivery.Policy) *Worker {
	t.Helper()
	w := New(name, Options{
		Index:    astibob.ServerOptions{Addr: "127.0.0.1:0"},
		Server:   astibob.ServerOptions{Addr: "127.0.0.1:0"},
		Delivery: p,
	}, testLogger())
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// targetServer counts POST /api/messages and serves /api/ok.
type targetServer struct {
	*httptest.Server
	posts  int64
	gets   int64
	status int32
}

func newTargetServer(t *testing.T, status int) *targetServer {
	t.Helper()
	ts := &targetServer{status: int32(status)}
	ts.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/ok":
			atomic.AddInt64(&ts.gets, 1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/messages":
			atomic.AddInt64(&ts.posts, 1)
			if st := atomic.LoadInt32(&ts.status); st != 0 {
				w.WriteHeader(int(st))
				_, _ = io.Copy(io.Discard, r.Body)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

func (ts *targetServer) postCount() int64 { return atomic.LoadInt64(&ts.posts) }

func workerMessage(fromWorker, toWorker, toRunnable, name string) *astibob.Message {
	return &astibob.Message{
		From:    *astibob.NewWorkerIdentifier(fromWorker),
		Name:    name,
		Payload: []byte(`{"ok":true}`),
		To:      astibob.NewRunnableIdentifier(toRunnable, toWorker),
	}
}

// A1: a healthy target receives the message and the synchronous handler
// returns success to the caller.
func TestDeliveryOnlineTargetSucceeds(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts := newTargetServer(t, http.StatusOK)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	if err := w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd")); err != nil {
		t.Fatalf("sendMessageToWorker returned error: %v", err)
	}
	if got := ts.postCount(); got != 1 {
		t.Fatalf("expected 1 delivery POST, got %d", got)
	}
}

// A2: a persistently unreachable target is retried within the bounded budget
// and the caller receives a definitive failure.
func TestDeliveryRetryExhaustionWithin2s(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts := newTargetServer(t, http.StatusInternalServerError)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	start := time.Now()
	err := w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd"))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected failure after retry exhaustion")
	}
	var ex *delivery.ExhaustedError
	if !errors.As(err, &ex) {
		t.Fatalf("expected wrapped ExhaustedError, got %T: %v", err, err)
	}
	if ex.Attempts != delivery.DefaultMaxAttempts {
		t.Fatalf("expected %d attempts, got %d", delivery.DefaultMaxAttempts, ex.Attempts)
	}
	if got := ts.postCount(); got != delivery.DefaultMaxAttempts {
		t.Fatalf("expected %d POSTs, got %d", delivery.DefaultMaxAttempts, got)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("convergence took %v, exceeds 2s", elapsed)
	}
	t.Logf("worker path converged with failure in %v after %d posts", elapsed, ts.postCount())
}

// A3: after the target is unregistered no delivery request is produced; after
// re-registration at a new address delivery resumes within the recovery bound.
func TestDeliveryOfflineAndRecovery(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts1 := newTargetServer(t, http.StatusOK)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts1.URL})

	if err := w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd")); err != nil {
		t.Fatalf("initial delivery failed: %v", err)
	}
	if got := ts1.postCount(); got != 1 {
		t.Fatalf("expected 1 initial POST, got %d", got)
	}

	// Simulate the target machine going down and the control-plane disconnect
	// being processed.
	ts1.Close()
	w.delWorker("B")

	err := w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd"))
	if !errors.Is(err, delivery.ErrTargetOffline) {
		t.Fatalf("expected ErrTargetOffline while down, got %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := ts1.postCount(); got != 1 {
		t.Fatalf("offline window produced delivery requests: posts=%d", got)
	}

	// Target comes back with a new address and the worker list is
	// resynchronized through addWorker.
	ts2 := newTargetServer(t, http.StatusOK)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts2.URL})

	recoveryStart := time.Now()
	if err := w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd")); err != nil {
		t.Fatalf("delivery after recovery failed: %v", err)
	}
	if d := time.Since(recoveryStart); d > 5*time.Second {
		t.Fatalf("recovery delivery took %v > 5s", d)
	}
	if got := ts2.postCount(); got != 1 {
		t.Fatalf("expected 1 POST to recovered target, got %d", got)
	}
}

// A4: closing the worker while a delivery is in its retry window cancels the
// retry and no further network request is issued.
func TestShutdownCancelRetryingDelivery(t *testing.T) {
	p := fastDeliveryPolicy()
	p.MaxAttempts = 5
	p.InitialBackoff = 5 * time.Second
	p.MaxBackoff = 5 * time.Second
	w := New("A", Options{Delivery: p}, testLogger())
	ts := newTargetServer(t, http.StatusInternalServerError)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	sendDone := make(chan error, 1)
	go func() { sendDone <- w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd")) }()

	deadline := time.Now().Add(2 * time.Second)
	for ts.postCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if ts.postCount() == 0 {
		t.Fatal("first attempt never reached target")
	}

	closeDone := make(chan struct{})
	go func() { _ = w.Close(); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Worker.Close did not return (retry not canceled)")
	}

	select {
	case err := <-sendDone:
		if err == nil {
			t.Fatal("expected the retrying send to be canceled with an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sendMessageToWorker did not return after Close")
	}

	posts := ts.postCount()
	time.Sleep(200 * time.Millisecond)
	if got := ts.postCount(); got > posts {
		t.Fatalf("new POSTs after close: before=%d after=%d", posts, got)
	}
}

// A5: 200 concurrent deliveries racing with an offline transition must not
// race and must not keep sending to the removed target.
func TestConcurrentDeliveryRacingOffline(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts := newTargetServer(t, http.StatusOK)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd"))
		}()
	}

	// Race the registry update / target shutdown against the burst.
	time.Sleep(5 * time.Millisecond)
	w.delWorker("B")
	ts.Close()
	wg.Wait()

	// A fresh burst must all fail fast without any delivery reaching a live
	// target.
	ts2 := newTargetServer(t, http.StatusOK)
	w2 := newTestWorker(t, "A", fastDeliveryPolicy())
	w2.addWorker(astibob.Worker{Name: "B", Addr: ts2.URL})
	w2.delWorker("B")

	var failures int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w2.sendMessageToWorker(workerMessage("A", "B", "r", "cmd")); !errors.Is(err, delivery.ErrTargetOffline) {
				atomic.AddInt64(&failures, 1)
			}
		}()
	}
	wg.Wait()
	if failures != 0 {
		t.Fatalf("%d offline sends did not fail with ErrTargetOffline", failures)
	}
	if got := ts2.postCount(); got != 0 {
		t.Fatalf("offline target received %d delivery POSTs", got)
	}
}

// A6: 200 concurrent healthy cross-machine deliveries have P95 under 300ms.
func TestDeliveryBudget200ConcurrentP95(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts := newTargetServer(t, http.StatusOK)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	const n = 200
	var wg sync.WaitGroup
	latencies := make([]time.Duration, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := time.Now()
			errs[i] = w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd"))
			latencies[i] = time.Since(st)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent send %d failed: %v", i, err)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(n)*0.95)]
	t.Logf("worker path 200 concurrent P95=%v max=%v posts=%d", p95, latencies[n-1], ts.postCount())
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 %v exceeds 300ms", p95)
	}
}

// A7: 1000 messages entering the retry window must not add more than 32MB of
// heap, and every message must still converge within the retry budget.
func TestDeliveryBudgetMemoryWith1000RetryingMessages(t *testing.T) {
	p := fastDeliveryPolicy()
	p.MaxAttempts = 3
	p.InitialBackoff = 150 * time.Millisecond // keep all 1000 inside the window
	p.MaxBackoff = 150 * time.Millisecond
	w := newTestWorker(t, "A", p)
	ts := newTargetServer(t, http.StatusInternalServerError)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	const n = 1000
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.sendMessageToWorker(workerMessage("A", "B", "r", "cmd"))
		}()
	}

	// Let every message enter the retry window, then measure the peak.
	time.Sleep(80 * time.Millisecond)
	var peak runtime.MemStats
	runtime.ReadMemStats(&peak)
	wg.Wait()

	delta := int64(peak.HeapAlloc) - int64(before.HeapAlloc)
	if delta > 32<<20 {
		t.Fatalf("peak extra heap while 1000 messages retry is %d bytes, exceeds 32MB", delta)
	}
	t.Logf("1000 retrying messages via worker: extra heap=%d bytes", delta)

	// All messages converged: at most MaxAttempts attempts each.
	if got := ts.postCount(); got < n || got > n*delivery.DefaultMaxAttempts {
		t.Fatalf("expected roughly %d POSTs, got %d", n*delivery.DefaultMaxAttempts, got)
	}
}

// A8: retries carrying the same DeliveryID are acknowledged by the receiver
// but executed by the runnable at most once.
func TestDeliveryReceiverDeduplicatesRetriedMessage(t *testing.T) {
	addr := freeTCPAddr(t)
	w := New("B", Options{Server: astibob.ServerOptions{Addr: addr}, Delivery: fastDeliveryPolicy()}, testLogger())
	t.Cleanup(func() { _ = w.Close() })

	var execs int64
	r := astibob.NewBaseRunnable(astibob.BaseRunnableOptions{
		Metadata: astibob.Metadata{Name: "echo", Description: "counts executions"},
		OnMessage: func(m *astibob.Message) error {
			atomic.AddInt64(&execs, 1)
			return nil
		},
	})
	w.RegisterRunnables(Runnable{Runnable: r})
	w.Serve()

	// Wait for the HTTP server to accept connections.
	base := "http://" + addr
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + "/api/ok")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	post := func(did string) {
		body := map[string]interface{}{
			"from":    map[string]string{"type": "worker", "name": "A"},
			"name":    "echo.cmd",
			"did":     did,
			"to":      map[string]string{"type": "runnable", "name": "echo", "worker": "B"},
			"payload": json.RawMessage(`{"n":1}`),
		}
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.Post(base+"/api/messages", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("post %s: %v", did, err)
		}
		resp.Body.Close()
	}

	// Simulate three HTTP deliveries of the same logical retried message.
	post("same-delivery-id")
	waitForExecs(t, &execs, 1, 2*time.Second)
	post("same-delivery-id")
	post("same-delivery-id")
	time.Sleep(200 * time.Millisecond)
	if got := atomic.LoadInt64(&execs); got != 1 {
		t.Fatalf("same DeliveryID executed %d times, want exactly 1", got)
	}

	// A distinct logical message executes once more.
	post("different-delivery-id")
	waitForExecs(t, &execs, 2, 2*time.Second)
}

func waitForExecs(t *testing.T, counter *int64, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if atomic.LoadInt64(counter) >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("runnable executions = %d, want %d", atomic.LoadInt64(counter), want)
}

// Caller-visible failure: SendMessage with OnDone receives success=false when
// the reliable transport exhausts retries.
func TestDeliveryOnDoneReportsFailure(t *testing.T) {
	w := newTestWorker(t, "A", fastDeliveryPolicy())
	ts := newTargetServer(t, http.StatusInternalServerError)
	w.addWorker(astibob.Worker{Name: "B", Addr: ts.URL})

	callback := make(chan bool, 1)
	err := w.SendMessage(MessageOptions{
		Worker:   "B",
		Runnable: "echo",
		Message:  Message{Name: "cmd", Payload: map[string]string{"hello": "world"}},
		OnDone: func(success bool) error {
			callback <- success
			return nil
		},
	})
	if err != nil {
		t.Fatalf("SendMessage enqueue failed: %v", err)
	}

	select {
	case success := <-callback:
		if success {
			t.Fatal("OnDone reported success despite transport failure")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnDone callback was never invoked with the transport failure")
	}
}
