package core

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	config "github.com/restinthemiddle/restinthemiddle/pkg/core/config"
)

// freePort returns a TCP port that is currently free.
func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// waitForReady polls addr until a TCP connection succeeds or the deadline passes.
func waitForReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready", addr)
}

// blockHandler answers /ready immediately and blocks every other request
// until release is closed, signalling each blocking request through inflight.
func blockHandler(inflight chan<- struct{}, release <-chan struct{}) http.HandlerFunc {
	var once sync.Once
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		once.Do(func() { inflight <- struct{}{} })
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "done")
	}
}

func testConfig(t *testing.T, targetURL string) *config.TranslatedConfig {
	t.Helper()
	u, err := url.Parse(targetURL)
	if err != nil {
		t.Fatalf("parse target url: %v", err)
	}
	return &config.TranslatedConfig{TargetURL: u}
}

func TestDefaultHTTPServerGracefulShutdownWaitsForInFlightRequests(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	cfg = testConfig(t, target.URL)

	inflight := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := &DefaultHTTPServer{}
	addr := freePort(t)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.ListenAndServe(addr, blockHandler(inflight, release))
	}()
	waitForReady(t, addr)

	client := &http.Client{Timeout: 5 * time.Second}

	// Launch a request that stays in flight.
	type result struct {
		body string
		err  error
	}
	resultCh := make(chan result, 1)
	go func() {
		resp, err := client.Get("http://" + addr + "/slow")
		if err != nil {
			resultCh <- result{err: err}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		resultCh <- result{body: string(b)}
	}()

	select {
	case <-inflight:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request never reached the handler")
	}

	// Trigger shutdown while the slow request is still running.
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
		defer cancel()
		shutdownDone <- srv.Shutdown(shutdownCtx)
	}()

	// The listener must stop accepting new connections immediately.
	deadline := time.Now().Add(2 * time.Second)
	refused := false
	for time.Now().Before(deadline) {
		if conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err != nil {
			refused = true
			break
		} else {
			_ = conn.Close()
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !refused {
		t.Error("listener still accepts new connections after shutdown started")
	}

	// Allow the in-flight request to complete; Shutdown must have waited.
	close(release)

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("in-flight request failed: %v", res.err)
		}
		if res.body != "done" {
			t.Fatalf("in-flight response = %q, want %q", res.body, "done")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not complete after shutdown")
	}

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return")
	}

	select {
	case err := <-serveErr:
		if err != nil && err != http.ErrServerClosed {
			t.Fatalf("ListenAndServe returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ListenAndServe did not return")
	}
}

func TestDefaultHTTPServerShutdownForciblyClosesAfterTimeout(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	cfg = testConfig(t, target.URL)

	inflight := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := &DefaultHTTPServer{}
	addr := freePort(t)

	go func() {
		_ = srv.ListenAndServe(addr, blockHandler(inflight, release))
	}()
	waitForReady(t, addr)

	client := &http.Client{Timeout: 10 * time.Second}
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		_, _ = client.Get("http://" + addr + "/stuck")
	}()
	select {
	case <-inflight:
	case <-time.After(2 * time.Second):
		t.Fatal("stuck request never reached the handler")
	}

	// A deliberately short shutdown context: the stuck request cannot finish.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := srv.Shutdown(shutdownCtx)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected Shutdown to report a timeout for a stuck request")
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("Shutdown returned too early after %v", elapsed)
	}

	// Release the handler and let the interrupted client goroutine unwind.
	close(release)
	select {
	case <-clientDone:
	case <-time.After(2 * time.Second):
	}
}

func TestDefaultHTTPServerShutdownBeforeListenIsNoop(t *testing.T) {
	srv := &DefaultHTTPServer{}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown on unused server should be a no-op, got %v", err)
	}
}
