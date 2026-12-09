package service

import (
	"context"
	"errors"
	"net/http"
	"time"

	browsersvcclient "github.com/alcounit/browser-service/pkg/client"
	browserclient "github.com/alcounit/browser-service/pkg/client/browser"
	"github.com/rs/zerolog"
)

const (
	// defaultBrowserCleanupTimeout bounds how long a single reclaim attempt
	// may spend deleting a temporary Browser resource. It is short enough to
	// converge well inside the post-load residual window while still allowing
	// a handful of retries against a slow API server.
	defaultBrowserCleanupTimeout = 5 * time.Second

	cleanupRetryInitialDelay = 50 * time.Millisecond
	cleanupRetryMaxDelay     = 250 * time.Millisecond
)

// BrowserReaper reclaims the temporary Browser resource allocated for a
// session creation that did not converge into a ready, usable session
// (create error, start timeout, browser failure, stream failure or client
// cancellation).
//
// Every Reap call addresses exactly one resource by its unique generated
// name. Names are per-request UUIDs, so reclaiming one session can never
// delete or touch another concurrent session's resource.
//
// Deletion is idempotent: a repeated Reap of a resource that is already gone
// observes a 404 and returns successfully without any additional side effect.
// Reap is synchronous and spawns no goroutines, which keeps the gateway's
// goroutine count bounded under concurrent creation load.
type BrowserReaper struct {
	client      browserclient.Client
	timeout     time.Duration
	interval    time.Duration
	maxInterval time.Duration
}

// NewBrowserReaper constructs a reaper backed by the browser-service client.
// A non-positive cleanupTimeout selects the built-in default budget.
func NewBrowserReaper(client browserclient.Client, cleanupTimeout time.Duration) *BrowserReaper {
	if cleanupTimeout <= 0 {
		cleanupTimeout = defaultBrowserCleanupTimeout
	}

	return &BrowserReaper{
		client:      client,
		timeout:     cleanupTimeout,
		interval:    cleanupRetryInitialDelay,
		maxInterval: cleanupRetryMaxDelay,
	}
}

// Reap deletes the named Browser resource in namespace.
//
// The derived context is detached from parent: the trigger for a reclaim is
// often a client cancellation or an expired readiness context, and reusing
// that context would make the Delete call fail immediately with
// context canceled/deadline exceeded. Values carried by parent (such as the
// request logger) are preserved by context.WithoutCancel; the reclaim gets
// its own bounded deadline.
//
// Reap blocks until the delete is acknowledged, the resource is already
// absent, or the cleanup budget is exhausted. All failures are logged and
// never panic; the caller's error response path is unaffected.
func (r *BrowserReaper) Reap(parent context.Context, namespace, name string, log zerolog.Logger) {
	if r == nil || r.client == nil || name == "" {
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), r.timeout)
	defer cancel()

	delay := r.interval

	for attempt := 1; ; attempt++ {
		err := r.client.Delete(ctx, namespace, name)
		if err == nil {
			log.Info().
				Str("browser", name).
				Int("attempts", attempt).
				Msg("temporary browser resource reclaimed after unsuccessful session creation")
			return
		}

		if isBrowserNotFound(err) {
			log.Debug().
				Str("browser", name).
				Msg("browser resource already deleted; repeated reclaim is a no-op")
			return
		}

		log.Warn().
			Err(err).
			Str("browser", name).
			Int("attempt", attempt).
			Dur("budget", r.timeout).
			Msg("failed to reclaim temporary browser resource; will retry within cleanup budget")

		if ctx.Err() != nil {
			log.Error().
				Err(ctx.Err()).
				Str("browser", name).
				Dur("budget", r.timeout).
				Msg("cleanup budget exhausted before browser resource was reclaimed")
			return
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			log.Error().
				Err(ctx.Err()).
				Str("browser", name).
				Dur("budget", r.timeout).
				Msg("cleanup budget exhausted while waiting to retry browser deletion")
			return
		case <-timer.C:
		}
		timer.Stop()

		if delay < r.maxInterval {
			delay = min(delay*2, r.maxInterval)
		}
	}
}

// isBrowserNotFound reports whether err is the browser-service API client's
// 404 response. The Delete client wraps API errors with fmt.Errorf("...: %w",
// err), so errors.As (not a direct assertion) is required.
func isBrowserNotFound(err error) bool {
	var apiErr *browsersvcclient.APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound
}
