// Package server exposes magellan's shared BMC service core (pkg/service) over a
// REST API, so other OpenCHAMI tools can delegate discovery, inventory, and
// power operations to a long-lived magellan daemon instead of each talking to
// BMCs directly (RFD #133). The CLI and this daemon drive the same in-process
// service.Service, so behavior stays identical across front-ends.
package server

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/openchami/magellan/pkg/service"
	"github.com/rs/zerolog/log"
)

// DefaultRequestTimeout bounds how long a single API request may run before the
// server cancels its context. BMC operations can be slow, so it is generous.
const DefaultRequestTimeout = 120 * time.Second

// DefaultShutdownGrace bounds how long graceful shutdown waits for in-flight
// requests before the service's root context is cancelled and any remaining
// BMC I/O is aborted.
const DefaultShutdownGrace = 15 * time.Second

// Config configures the daemon HTTP server.
type Config struct {
	// Addr is the listen address, e.g. ":8500".
	Addr string
	// TLSCert and TLSKey, when both set, enable HTTPS.
	TLSCert string
	TLSKey  string
	// AuthToken, when non-empty, requires a matching `Authorization: Bearer`
	// token on all /v1 routes. Empty disables auth (suitable behind a gateway).
	AuthToken string
	// RequestTimeout overrides DefaultRequestTimeout when > 0. It applies to
	// read endpoints; POST /v1/power is bounded by its own per-request
	// confirmation timeout instead (see MaxPowerWait).
	RequestTimeout time.Duration
	// ShutdownGrace overrides DefaultShutdownGrace when > 0.
	ShutdownGrace time.Duration
}

// Server is the magellan REST daemon. It is a thin HTTP front-end over a
// service.Service; it holds no BMC logic of its own.
type Server struct {
	svc      *service.Service
	cfg      Config
	handler  http.Handler
	draining atomic.Bool
	// inflight tracks accepted /v1 requests so shutdown can let them finish
	// (while rejecting new ones) before the listener is closed.
	inflight sync.WaitGroup
}

// New builds a Server over the given service core.
func New(svc *service.Service, cfg Config) *Server {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = DefaultShutdownGrace
	}
	s := &Server{svc: svc, cfg: cfg}
	s.handler = s.routes()
	return s
}

// Handler returns the server's HTTP handler, primarily for testing.
func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(s.requestLogger)
	r.Use(middleware.Recoverer)

	// Liveness/readiness are unauthenticated so orchestrators can probe them.
	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)

	r.Route("/v1", func(r chi.Router) {
		if s.cfg.AuthToken != "" {
			r.Use(s.requireBearer)
		}
		// The drain guard rejects new work once shutdown begins and ties every
		// accepted request's context to the service lifecycle, so cancelling
		// the service root (at the end of the shutdown grace period) aborts
		// in-flight BMC I/O instead of letting it run on past the deadline.
		r.Use(s.drainGuard)

		// Reads and inventory get a fixed server-side timeout.
		r.With(middleware.Timeout(s.cfg.RequestTimeout)).Post("/inventory", s.handleInventory)
		r.With(middleware.Timeout(s.cfg.RequestTimeout)).Get("/power", s.handlePowerState)
		r.With(middleware.Timeout(s.cfg.RequestTimeout)).Get("/power/reset-types", s.handleResetTypes)

		// Power actions carry their own confirmation budget (timeoutSeconds,
		// capped by MaxPowerWait), so they are not also capped by the generic
		// request timeout — a fixed cap would cut a legitimate wait short and
		// report a generic 503 instead of the operation's actual outcome.
		r.Post("/power", s.handlePowerAction)
	})

	return r
}

// ListenAndServe runs the server until ctx is cancelled, then drains
// gracefully. It serves HTTPS when TLS cert/key are set.
//
// Shutdown sequence, once ctx is cancelled:
//
//  1. The server flips to draining: readiness starts reporting not-ready and
//     new /v1 requests are rejected with a retryable 503 — the listener stays
//     open so those rejections (and health probes) are actually served.
//  2. Already-accepted requests are given the grace period to finish.
//  3. The service root context is cancelled, aborting any BMC I/O still
//     running past the grace period, and the service waits for those
//     operations to unwind — so when ListenAndServe returns, no goroutine is
//     still talking to a BMC.
//  4. The HTTP server is shut down.
//
// It returns nil when everything drained within the grace period.
func (s *Server) ListenAndServe(ctx context.Context) error {
	httpSrv := &http.Server{Addr: s.cfg.Addr, Handler: s.handler}

	errCh := make(chan error, 1)
	go func() {
		tls := s.cfg.TLSCert != "" && s.cfg.TLSKey != ""
		log.Info().Str("addr", s.cfg.Addr).Bool("tls", tls).Bool("auth", s.cfg.AuthToken != "").Msg("magellan daemon listening")
		var err error
		if tls {
			err = httpSrv.ListenAndServeTLS(s.cfg.TLSCert, s.cfg.TLSKey)
		} else {
			err = httpSrv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	log.Info().Msg("shutting down magellan daemon")

	// (1) Stop accepting new work; the drain guard now rejects new /v1
	// requests with a retryable 503 and readiness reports not-ready.
	s.draining.Store(true)

	// (2) Give accepted requests the grace period to finish.
	drained := make(chan struct{})
	go func() {
		s.inflight.Wait()
		close(drained)
	}()
	graceTimer := time.NewTimer(s.cfg.ShutdownGrace)
	var err error
	select {
	case <-drained:
	case <-graceTimer.C:
		err = context.DeadlineExceeded
		log.Warn().Dur("grace", s.cfg.ShutdownGrace).Msg("shutdown grace period expired with requests still in flight")
	}
	graceTimer.Stop()

	// (3) Cancel the service root so any surviving operation stops talking to
	// BMCs, and wait (bounded) for the stragglers to unwind.
	unwindCtx, unwindCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer unwindCancel()
	if serr := s.svc.Shutdown(unwindCtx); serr != nil {
		log.Warn().Err(serr).Msg("service operations did not fully unwind after shutdown")
	}
	// In-flight handlers depend on the service operations above, so they
	// should have returned as well; bound the wait anyway so a wedged
	// handler can never hang shutdown forever.
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		log.Warn().Msg("HTTP handlers did not all return after service shutdown")
	}

	// (4) Close the listener and any remaining connections.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	if cerr := httpSrv.Shutdown(closeCtx); cerr != nil && err == nil {
		err = cerr
	}
	return err
}
