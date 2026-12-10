package server

import (
	"context"
	"crypto/subtle"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/rs/zerolog/log"
)

// requestLogger emits one structured zerolog line per request. It is the
// foundation of the RFD #133 audit trail: it records the requestor, endpoint,
// outcome, and latency of every API call, including the BMC-affecting ones.
func (s *Server) requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		start := time.Now()
		defer func() {
			log.Info().
				Str("method", r.Method).
				Str("path", r.URL.RequestURI()).
				Int("status", ww.Status()).
				Int("bytes", ww.BytesWritten()).
				Dur("duration", time.Since(start)).
				Str("requestor", r.RemoteAddr).
				Str("request_id", middleware.GetReqID(r.Context())).
				Msg("api request")
		}()
		next.ServeHTTP(ww, r)
	})
}

// drainGuard rejects new API requests once shutdown begins, so callers get a
// retryable refusal instead of a half-processed operation. Requests already
// accepted are tracked (shutdown waits for them up to the grace period) and
// their contexts are tied to the service lifecycle: when the service root is
// cancelled at the end of the grace period, every still-running request's
// context is cancelled too, which aborts its BMC I/O.
func (s *Server) drainGuard(next http.Handler) http.Handler {
	reject := func(w http.ResponseWriter) {
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "server is shutting down; retry the request later")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.draining.Load() {
			reject(w)
			return
		}
		s.inflight.Add(1)
		if s.draining.Load() {
			// Lost a race with the shutdown flag; back out so the shutdown
			// wait cannot miss this request.
			s.inflight.Done()
			reject(w)
			return
		}
		defer s.inflight.Done()
		// Derive the request's context from its own (preserving client
		// disconnect and route timeouts) but cancel it when the service shuts
		// down. stop() releases the AfterFunc hook when the request ends.
		ctx, cancel := context.WithCancel(r.Context())
		stop := context.AfterFunc(s.svc.Context(), cancel)
		defer func() {
			stop()
			cancel()
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requireBearer enforces a static bearer token on protected routes. It is a
// deliberately simple Phase-1 gate (suitable for a token shared with trusted
// callers or injected by a gateway); JWT validation via pkg/auth is a later
// enhancement. The comparison is constant-time to avoid leaking the token.
func (s *Server) requireBearer(next http.Handler) http.Handler {
	const prefix = "Bearer "
	want := []byte(s.cfg.AuthToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, prefix) ||
			subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(auth, prefix)), want) != 1 {
			writeError(w, http.StatusUnauthorized, "missing or invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}
