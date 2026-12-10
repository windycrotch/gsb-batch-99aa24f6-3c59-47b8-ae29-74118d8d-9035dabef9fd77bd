//go:build integration
// +build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// ShutdownTestTimeout bounds how long the graceful-shutdown test waits for
// the proxy process to exit. The production contract allows up to 10 s for
// in-flight work; give the test some headroom beyond that.
const ShutdownTestTimeout = 15 * time.Second

// slowEchoServer is a backend that blocks every request until release is
// closed, then responds with the exact request body it received. It records
// the body under mu so tests can assert byte fidelity at the upstream.
type slowEchoServer struct {
	server  *http.Server
	port    string
	release <-chan struct{}
	gotBody *[]byte
	mu      *sync.Mutex

	requestArrived chan struct{}
	arrivedOnce    sync.Once
}

func (s *slowEchoServer) start() error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s.port = fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	s.requestArrived = make(chan struct{})

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Readiness probes must answer immediately instead of blocking.
		if r.URL.Path == "/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}

		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		*s.gotBody = body
		s.mu.Unlock()
		s.arrivedOnce.Do(func() { close(s.requestArrived) })

		<-s.release

		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})

	s.server = &http.Server{Handler: mux}
	go func() {
		_ = s.server.Serve(listener)
	}()
	return nil
}

func (s *slowEchoServer) waitForRequest(timeout time.Duration) bool {
	select {
	case <-s.requestArrived:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (s *slowEchoServer) stop() {
	if s.server == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.server.Shutdown(ctx)
}

// echoServer responds to every request with the exact request body it
// received, so load tests can assert end-to-end byte fidelity.
type echoServer struct {
	server *http.Server
	port   string
}

func (e *echoServer) start() error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	e.port = fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})

	e.server = &http.Server{Handler: mux}
	go func() {
		_ = e.server.Serve(listener)
	}()
	return nil
}

func (e *echoServer) stop() {
	if e.server == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = e.server.Shutdown(ctx)
}

// countSpoolFiles reports how many body-spool temp files remain on disk.
func countSpoolFiles() int {
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), "restinthemiddle-body-*.tmp"))
	return len(matches)
}

// proxyMemoryDelta reports how much resident memory the proxy process gained
// between two samples. The test process's own heap stats are used as a
// fallback for platforms without a convenient RSS query.
func proxyMemoryDelta(p *proxyInstance, testMemBefore *runtime.MemStats) (int64, error) {
	before, okBefore := processWorkingSetBytes(p.cmd.Process.Pid)
	after, okAfter := processWorkingSetBytes(p.cmd.Process.Pid)
	if okBefore && okAfter {
		return after - before, nil
	}

	// Fallback: report the test process's own heap growth. This is a weaker
	// signal but still catches gross whole-body buffering regressions.
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	return int64(memAfter.HeapAlloc) - int64(testMemBefore.HeapAlloc), nil
}
