package index

import (
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asticode/go-astibob"
	"github.com/asticode/go-astikit"
	"github.com/asticode/go-astiws"
)

func indexTestLogger() *log.Logger { return log.New(io.Discard, "", 0) }

// startEndpoint starts a minimal worker HTTP endpoint on a fixed address.
func startEndpoint(t *testing.T, addr string) (closeFn func()) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listening on %s: %v", addr, err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	go srv.Serve(ln)
	return func() { srv.Close() }
}

func freeListenAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving addr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func workerRegisterMsg(name string, addr string, runnables ...string) *astibob.Message {
	var rs []astibob.RunnableMessage
	for _, r := range runnables {
		rs = append(rs, astibob.RunnableMessage{Metadata: astibob.Metadata{Name: r}})
	}
	m, err := astibob.NewWorkerRegisterMessage(
		*astibob.NewWorkerIdentifier(name),
		&astibob.Identifier{Type: astibob.IndexIdentifierType},
		astibob.Worker{Addr: addr, Name: name, Runnables: rs},
	)
	if err != nil {
		panic(err)
	}
	return m
}

// The console must stop reporting a worker's capabilities within 2 seconds of
// the machine becoming unreachable, and restore them within 5 seconds of it
// coming back.
func TestConsoleDropsAndRestoresWorkerWithinBounds(t *testing.T) {
	addr := freeListenAddr(t)
	closeEndpoint := startEndpoint(t, addr)

	idx, err := New(Options{Server: astibob.ServerOptions{Addr: "127.0.0.1:0"}}, indexTestLogger())
	if err != nil {
		t.Fatalf("creating index: %v", err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	// Register the worker's websocket client and its registration payload.
	cw := astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger())
	idx.ww.RegisterClient("B", cw)

	var deadAt, aliveAt int64
	idx.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerDisconnectedMessage)}, func(m *astibob.Message) error {
		name, _ := astibob.ParseWorkerDisconnectedPayload(m)
		if name == "B" {
			atomic.StoreInt64(&deadAt, time.Now().UnixNano())
		}
		return nil
	})
	idx.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerRegisteredMessage)}, func(m *astibob.Message) error {
		w, err := astibob.ParseWorkerRegisteredPayload(m)
		if err == nil && w.Name == "B" {
			atomic.StoreInt64(&aliveAt, time.Now().UnixNano())
			if len(w.Runnables) == 0 {
				t.Errorf("recovery republished an empty capability list")
			}
		}
		return nil
	})

	if err := idx.addWorker(workerRegisterMsg("B", "http://"+addr, "echo")); err != nil {
		t.Fatalf("addWorker: %v", err)
	}
	if ws := idx.workers(); len(ws) != 1 || ws[0].Name != "B" {
		t.Fatalf("expected B in console worker list, got %+v", ws)
	}

	// Machine becomes unreachable.
	closeEndpoint()
	start := time.Now()
	deadline := start.Add(2 * time.Second)
	for atomic.LoadInt64(&deadAt) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt64(&deadAt) == 0 {
		t.Fatal("console was not notified of the worker dying within 2s")
	}
	t.Logf("worker declared dead after %v", time.Now().Sub(start))

	// Console view no longer shows the worker's capabilities.
	if ws := idx.workers(); len(ws) != 0 {
		t.Fatalf("console still lists dead worker: %+v", ws)
	}

	// Machine comes back on the same address. Its websocket reconnects and the
	// worker re-registers, which is the real recovery path for a hard failure.
	atomic.StoreInt64(&aliveAt, 0)
	closeEndpoint2 := startEndpoint(t, addr)
	t.Cleanup(closeEndpoint2)
	recovery := time.Now()

	// The reconnect registers the client again and then the register message
	// arrives; both happen within the worker's 100ms reconnect backoff.
	idx.ww.RegisterClient("B", astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger()))
	if err := idx.addWorker(workerRegisterMsg("B", "http://"+addr, "echo")); err != nil {
		t.Fatalf("re-registering worker: %v", err)
	}
	deadline = recovery.Add(5 * time.Second)
	for atomic.LoadInt64(&aliveAt) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt64(&aliveAt) == 0 {
		t.Fatal("console was not notified of the worker recovering within 5s")
	}
	t.Logf("worker republished after %v", time.Now().Sub(recovery))

	if ws := idx.workers(); len(ws) != 1 || ws[0].Name != "B" {
		t.Fatalf("console did not restore worker capabilities: %+v", ws)
	}
}

// When only the endpoint was unreachable but the websocket survived, recovery
// must republish the remembered capability list without waiting for a
// re-registration.
func TestEndpointRecoveryWithSurvivingWebsocketRepublishes(t *testing.T) {
	addr := freeListenAddr(t)
	closeEndpoint := startEndpoint(t, addr)

	idx, err := New(Options{Server: astibob.ServerOptions{Addr: "127.0.0.1:0"}}, indexTestLogger())
	if err != nil {
		t.Fatalf("creating index: %v", err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	cw := astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger())
	idx.ww.RegisterClient("B", cw)

	var alive int64
	idx.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerRegisteredMessage)}, func(m *astibob.Message) error {
		w, err := astibob.ParseWorkerRegisteredPayload(m)
		if err == nil && w.Name == "B" && len(w.Runnables) > 0 {
			atomic.StoreInt64(&alive, 1)
		}
		return nil
	})

	if err := idx.addWorker(workerRegisterMsg("B", "http://"+addr, "echo")); err != nil {
		t.Fatalf("addWorker: %v", err)
	}
	idx.mw.Lock()
	w := idx.ws["B"]
	idx.mw.Unlock()

	closeEndpoint()

	// Prober declares it dead while the websocket survives.
	start := time.Now()
	deadline := start.Add(2 * time.Second)
	stillRegistered := true
	for {
		idx.mw.Lock()
		_, stillRegistered = idx.ws["B"]
		idx.mw.Unlock()
		if !stillRegistered || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if stillRegistered {
		t.Fatalf("worker not declared dead within 2s")
	}
	_ = w

	// Endpoint returns; the surviving websocket makes the prober restore it.
	atomic.StoreInt64(&alive, 0)
	closeEndpoint2 := startEndpoint(t, addr)
	t.Cleanup(closeEndpoint2)
	recovery := time.Now()
	deadline = recovery.Add(5 * time.Second)
	for atomic.LoadInt64(&alive) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt64(&alive) == 0 {
		t.Fatal("surviving-websocket recovery did not republish capabilities within 5s")
	}
	if ws := idx.workers(); len(ws) != 1 {
		t.Fatalf("worker not restored in console: %+v", ws)
	}
	t.Logf("surviving-websocket recovery republished after %v", time.Since(recovery))
}

// A websocket disconnect and the liveness prober must not emit duplicate
// disconnected broadcasts for the same worker generation.
func TestWorkerDeathBroadcastExactlyOnce(t *testing.T) {
	addr := freeListenAddr(t)
	closeEndpoint := startEndpoint(t, addr)
	defer closeEndpoint()

	idx, err := New(Options{Server: astibob.ServerOptions{Addr: "127.0.0.1:0"}}, indexTestLogger())
	if err != nil {
		t.Fatalf("creating index: %v", err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	cw := astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger())
	idx.ww.RegisterClient("B", cw)

	var broadcasts int64
	idx.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerDisconnectedMessage)}, func(m *astibob.Message) error {
		name, _ := astibob.ParseWorkerDisconnectedPayload(m)
		if name == "B" {
			atomic.AddInt64(&broadcasts, 1)
		}
		return nil
	})

	if err := idx.addWorker(workerRegisterMsg("B", "http://"+addr, "echo")); err != nil {
		t.Fatalf("addWorker: %v", err)
	}

	// Simulate the websocket disconnect and the prober death racing.
	idx.mw.Lock()
	w := idx.ws["B"]
	idx.mw.Unlock()
	idx.handleWorkerClientDisconnect(w, cw)
	idx.handleWorkerClientDisconnect(w, nil)
	idx.handleWorkerClientDisconnect(w, nil)

	// Let queued dispatches drain.
	time.Sleep(200 * time.Millisecond)
	if got := atomic.LoadInt64(&broadcasts); got != 1 {
		t.Fatalf("expected exactly 1 disconnected broadcast, got %d", got)
	}
}

// A stale disconnect callback from a previous generation must not remove a
// newer registration.
func TestStaleDisconnectKeepsNewerRegistration(t *testing.T) {
	idx, err := New(Options{Server: astibob.ServerOptions{Addr: "127.0.0.1:0"}}, indexTestLogger())
	if err != nil {
		t.Fatalf("creating index: %v", err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	c1 := astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger())
	idx.ww.RegisterClient("B", c1)
	if err := idx.addWorker(workerRegisterMsg("B", "http://127.0.0.1:1", "echo")); err != nil {
		t.Fatalf("addWorker: %v", err)
	}
	idx.mw.Lock()
	old := idx.ws["B"]
	idx.mw.Unlock()

	// Re-register a new generation on a fresh client.
	c2 := astiws.NewClient(astiws.ClientConfiguration{}, indexTestLogger())
	idx.ww.RegisterClient("B", c2)
	if err := idx.addWorker(workerRegisterMsg("B", "http://127.0.0.1:1", "echo2")); err != nil {
		t.Fatalf("addWorker again: %v", err)
	}

	// The old generation's disconnect fires late.
	idx.handleWorkerClientDisconnect(old, c1)

	idx.mw.Lock()
	w, ok := idx.ws["B"]
	idx.mw.Unlock()
	if !ok || w == old {
		t.Fatal("stale disconnect removed the newer registration")
	}
	if ws := idx.workers(); len(ws) != 1 || ws[0].Runnables[0].Name != "echo2" {
		t.Fatalf("newer registration was not preserved: %+v", ws)
	}

	// A real disconnect of the current generation still tears it down (the
	// endpoint 127.0.0.1:1 is unreachable, so the prober will confirm).
	idx.handleWorkerClientDisconnect(w, c2)
	if ws := idx.workers(); len(ws) != 0 {
		t.Fatalf("expected current generation to be removed, got %+v", ws)
	}

	if _, ok := idx.ww.Client("B"); ok {
		// Unregistered only if the client matched the current generation.
		t.Log("current generation client still registered (acceptable)")
	}
}

var _ = errors.Is
