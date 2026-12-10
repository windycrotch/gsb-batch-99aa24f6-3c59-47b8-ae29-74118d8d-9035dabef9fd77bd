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

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"syscall"

	"github.com/jwkohnen/conntrack-stats-exporter/exporter"
)

func main() {
	// Set Go max procs to 1 even if number of (logical) CPUs is > 1.  This is a low performance program that might run
	// in an environment with very limited CPU resources via cgroups (e.g. Kubernetes resource limit).  GOMAXPROCS of 1
	// prevents the Go scheduler from using too much scheduler overhead in such environments.
	//
	// Usually I'd use go.uber.org/automaxprocs/maxprocs, but hard coding 1 is a better solution than having another
	// dependency.
	_ = runtime.GOMAXPROCS(1)

	if os.Getenv("GOGC") == "" {
		// Reduce memory overhead. This is a low performance program;
		// the CPU penalty is negligible.
		debug.SetGCPercent(10)
	}

	cfg, opts := configure()

	const procPath = "/proc/net/stat/nf_conntrack"
	if !cfg.quiet && checkProc(procPath) {
		cfg.logf("HINT: the file %q is available, you may use prometheus/node_exporter instead.", procPath)
	}

	mux := http.NewServeMux()
	mux.Handle(cfg.path, newAbortHandler(exporter.Handler(opts...)))

	// baseCtx is canceled once the configured shutdown budget elapses after
	// SIGTERM.  It feeds http.Server.BaseContext, so every in-flight request's
	// context (and therefore every conntrack tool process spawned for it) is
	// canceled at the same moment the budget runs out.  Nothing cancels it
	// during normal operation, so it never interferes with a live scrape.
	baseCtx, cancelBaseCtx := context.WithCancel(context.Background())
	defer cancelBaseCtx()

	srv := &http.Server{
		Addr:    cfg.addr,
		Handler: mux,

		// ReadHeaderTimeout limits slowloris-style slow headers without bounding
		// the body phase of a legitimate scrape.
		ReadHeaderTimeout: cfg.timeoutHTTP,
		ReadTimeout:       cfg.timeoutHTTP,
		WriteTimeout:      cfg.timeoutHTTP,

		BaseContext: func(_ net.Listener) context.Context { return baseCtx },
	}

	shutdown := make(chan os.Signal, 1)

	var receivedSignal os.Signal

	// Sadly Kubernetes sends SIGTERM, not SIGINT.  CTRL+C on a TTY sends SIGINT.
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	serveErr := make(chan error, 1)

	go func() {
		cfg.logf("listening on %s with endpoint %q\n", cfg.addr, cfg.path)

		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		// The server stopped without a signal (unexpected).  Preserve the
		// historical behavior of aborting with exit code 1.
		if !errors.Is(err, http.ErrServerClosed) && err != nil {
			abort(err)
		}

		return

	case receivedSignal = <-shutdown:
	}

	signal.Stop(shutdown)

	cfg.logf("received %s, shutting down within %s\n", receivedSignal, cfg.timeoutShutdown)

	// Stop accepting new connections immediately and let in-flight scrapes
	// finish, but no longer than the shutdown budget.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.timeoutShutdown)
	defer cancelShutdown()

	shutdownDone := make(chan error, 1)

	go func() {
		shutdownDone <- srv.Shutdown(shutdownCtx)
	}()

	select {
	case err := <-shutdownDone:
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			abort(fmt.Errorf("error shutting down server: %w", err))
		}

	case <-shutdownCtx.Done():
		// Budget exhausted: cancel every in-flight request's context so the
		// conntrack child processes are killed (their exec.Cmd Cancel/WaitDelay
		// reaps them) and the handler goroutines wind down.  Server.Close then
		// closes all remaining connections immediately.
		cancelBaseCtx()

		if err := <-shutdownDone; err != nil && !errors.Is(err, context.DeadlineExceeded) {
			abort(fmt.Errorf("error shutting down server after budget: %w", err))
		}

		if err := srv.Close(); err != nil {
			cfg.logf("error closing server connections: %v\n", err)
		}
	}

	// Shutdown/Close always stops ListenAndServe; its return is now available.
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		abort(err)
	}

	const signaledExitCodeBase = 128

	if sig, ok := receivedSignal.(syscall.Signal); ok {
		os.Exit(signaledExitCodeBase + int(sig))
	}

	os.Exit(1)
}
