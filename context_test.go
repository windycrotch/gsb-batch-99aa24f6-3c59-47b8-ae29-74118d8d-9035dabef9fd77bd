//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package main_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jwkohnen/conntrack-stats-exporter/exporter"
)

// TestBaseContextCancellationAbortsInFlightScrape verifies the exact mechanism
// main.go relies on for the shutdown-budget path: a context fed through
// http.Server.BaseContext, when canceled, cancels the request context seen by
// an in-flight handler.  This is portable and proves that the SIGTERM budget
// logic (which only differs by how the cancellation is triggered) will tear
// down a running scrape and its child tool processes on time.
func TestBaseContextCancellationAbortsInFlightScrape(t *testing.T) {
	installMockOnPath(t)

	handlerEntered := make(chan struct{})
	handlerReleased := make(chan struct{})

	baseCtx, cancelBase := context.WithCancel(context.Background())

	// A handler that blocks until its request context is canceled, exactly like
	// the exporter blocks on the (slow) conntrack child process.
	blocking := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(handlerEntered)
		<-r.Context().Done()
		close(handlerReleased)
	})

	srv := &http.Server{
		Handler:     blocking,
		BaseContext: func(_ net.Listener) context.Context { return baseCtx },
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(func() { _ = srv.Close() })

	go func() {
		resp, err := http.Get("http://" + listener.Addr().String())
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	select {
	case <-handlerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never started")
	}

	// Cancel the base context, the same call main.go makes when the shutdown
	// budget elapses.
	cancelBase()

	select {
	case <-handlerReleased:
		// The in-flight request's context was canceled promptly.
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight handler was not released by base-context cancellation")
	}
}

// TestExporterHonorsRequestContextCancellation confirms the exporter handler
// itself returns promptly when the request context (its parent) is canceled,
// which is the per-request half of the shutdown and client-disconnect paths.
func TestExporterHonorsRequestContextCancellation(t *testing.T) {
	mockDir := installMockOnPath(t)
	t.Setenv("CONNTRACK_MOCK_SLEEP", "30s")

	// Put the mock conntrack directory onto PATH for this process.
	prependPath(t, mockDir)

	handler := exporter.Handler(exporter.WithTimeout(60 * time.Second))

	recorder := httptest.NewRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody)

	done := make(chan struct{})

	go func() {
		handler.ServeHTTP(recorder, req)
		close(done)
	}()

	// Let the scrape spawn the slow tool.
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// Handler unwound promptly rather than waiting the full 30s tool sleep.
	case <-time.After(3 * time.Second):
		t.Fatal("exporter did not return after request-context cancellation")
	}
}
