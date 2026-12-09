// Package service provides service registry and management capabilities.
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jtdowney/tsbridge/internal/config"
	tserrors "github.com/jtdowney/tsbridge/internal/errors"
	"github.com/jtdowney/tsbridge/internal/funnel"
	"github.com/jtdowney/tsbridge/internal/metrics"
	"github.com/jtdowney/tsbridge/internal/middleware"
	"github.com/jtdowney/tsbridge/internal/proxy"
	"github.com/jtdowney/tsbridge/internal/tailscale"
	"github.com/jtdowney/tsbridge/internal/tsnet"
)

const (
	defaultWhoisCacheSize = 1000
	defaultWhoisCacheTTL  = 5 * time.Minute
	serviceStopTimeout    = 5 * time.Second
)

// Registry manages all services
type Registry struct {
	config           *config.Config
	tsServer         *tailscale.Server
	services         map[string]*Service
	metricsCollector *metrics.Collector
	// mu serializes lifecycle operations (start/add/remove/update/shutdown)
	// and guards the services map. Reads of the map take the read lock.
	mu sync.RWMutex
	// shutdownOnce/closed make Shutdown idempotent: repeated invocations
	// (e.g. duplicate termination signals) return the same result without
	// double-closing listeners or skewing active-service metrics.
	shutdownOnce sync.Once
	closed       bool
}

// Service represents a single service instance
type Service struct {
	Name             string
	Config           config.Service
	globalConfig     *config.Config
	listener         net.Listener
	server           *http.Server
	tsServer         *tailscale.Server // Reference to Tailscale server for WhoIs
	tsnetServer      tsnet.TSNetServer // The tsnet server backing this service instance
	metricsCollector *metrics.Collector
	handler          http.Handler // Pre-created handler to catch config errors early
	// stopOnce/stopped make Stop idempotent across reload rollback, removal
	// and process shutdown paths.
	stopOnce sync.Once
	stopErr  error
	// serving is closed once the Serve goroutine has returned, i.e. the
	// listener is fully drained and no further connections will be accepted.
	serving chan struct{}
}

// handlerWithClose wraps an http.Handler and preserves the Close method from the underlying proxy.Handler
type handlerWithClose struct {
	http.Handler
	closeHandler proxy.Handler
}

// Close delegates to the underlying proxy handler's Close method
func (h *handlerWithClose) Close() error {
	if h.closeHandler != nil {
		return h.closeHandler.Close()
	}
	return nil
}

// NewRegistry creates a new service registry
func NewRegistry(cfg *config.Config, tsServer *tailscale.Server) *Registry {
	return &Registry{
		config:   cfg,
		tsServer: tsServer,
		services: make(map[string]*Service, len(cfg.Services)),
	}
}

// SetMetricsCollector sets the metrics collector for the registry
func (r *Registry) SetMetricsCollector(collector *metrics.Collector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metricsCollector = collector
}

// GetMetricsCollector returns the metrics collector for the registry
func (r *Registry) GetMetricsCollector() *metrics.Collector {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.metricsCollector
}

// GetService returns a service by name
func (r *Registry) GetService(name string) (*Service, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	svc, exists := r.services[name]
	return svc, exists
}

// ActiveServiceConfigs returns the configuration of every service currently
// serving traffic, keyed by service name. It is the source of truth used to
// reconcile a hot reload so that failed switches retain their previous
// configuration.
func (r *Registry) ActiveServiceConfigs() map[string]config.Service {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]config.Service, len(r.services))
	for name, svc := range r.services {
		out[name] = svc.Config
	}
	return out
}

// ServiceCount returns the number of currently active services.
func (r *Registry) ServiceCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.services)
}

// StartServices starts all configured services
func (r *Registry) StartServices() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	startTime := time.Now()
	totalServices := len(r.config.Services)
	failedServices := make(map[string]error)
	successfulCount := 0

	slog.Debug("starting all configured services",
		"total_services", totalServices,
	)

	for i, svcCfg := range r.config.Services {
		serviceStart := time.Now()
		slog.Debug("starting service",
			"service", svcCfg.Name,
			"index", i+1,
			"of", totalServices,
		)

		svc, err := r.startService(svcCfg)
		if err != nil {
			slog.Debug("service start failed",
				"service", svcCfg.Name,
				"duration", time.Since(serviceStart),
				"error", err,
			)
			failedServices[svcCfg.Name] = err
			continue // Skip failed services as per spec
		}

		// Commit so the service begins accepting connections. A commit
		// failure is treated like a start failure and the prepared instance
		// is rolled back; other services are unaffected.
		previous, err := svc.Commit()
		if err != nil {
			rollbackCtx, rollbackCancel := context.WithTimeout(context.Background(), serviceStopTimeout)
			_ = svc.Stop(rollbackCtx)
			rollbackCancel()
			slog.Debug("service commit failed",
				"service", svcCfg.Name,
				"duration", time.Since(serviceStart),
				"error", err,
			)
			failedServices[svcCfg.Name] = tserrors.WrapResource(err, "committing listener")
			continue
		}
		if previous != nil && r.tsServer != nil {
			if closeErr := r.tsServer.CloseServerInstance(previous, svcCfg.Name); closeErr != nil {
				slog.Error("failed to close superseded tsnet server", "service", svcCfg.Name, "error", closeErr)
			}
		}

		r.services[svcCfg.Name] = svc
		slog.Info("started service", "service", svcCfg.Name)
		slog.Debug("service started successfully",
			"service", svcCfg.Name,
			"duration", time.Since(serviceStart),
		)
		successfulCount++
	}

	// Update active services count if metrics collector is available
	if r.metricsCollector != nil {
		r.metricsCollector.SetActiveServices(len(r.services))
	}

	// Create ServiceStartupError if any services failed
	failedCount := len(failedServices)
	slog.Debug("service startup complete",
		"total_services", totalServices,
		"successful", successfulCount,
		"failed", failedCount,
		"total_duration", time.Since(startTime),
	)

	if failedCount > 0 {
		return tserrors.NewServiceStartupError(totalServices, successfulCount, failedCount, failedServices)
	}

	return nil
}

// startService prepares a single service: it brings up the tsnet node,
// creates the listener and handler, and starts the HTTP server on a gated
// listener. The gate stays closed until Commit() is invoked, so no client
// connection is accepted while the service has not been published in the
// registry. On any failure all resources created here are torn down.
func (r *Registry) startService(svcCfg config.Service) (*Service, error) {
	funnelEnabled := svcCfg.FunnelEnabled != nil && *svcCfg.FunnelEnabled

	phaseStart := time.Now()
	slog.Debug("creating listener for service",
		"service", svcCfg.Name,
		"tls_mode", svcCfg.TLSMode,
		"funnel_enabled", funnelEnabled,
	)

	// Create listener for this service. The backing tsnet server stays in a
	// pending state inside the tailscale server until CommitService runs.
	listener, err := r.tsServer.Listen(svcCfg, svcCfg.TLSMode, funnelEnabled)
	if err != nil {
		return nil, tserrors.WrapResource(err, "creating listener")
	}
	// The only tsnet server that can be pending for this name right now is
	// the one backing the listener we just received.
	tsnetServer := r.tsServer.GetServiceServerPending(svcCfg.Name)

	slog.Debug("listener created for service",
		"service", svcCfg.Name,
		"duration", time.Since(phaseStart),
		"address", listener.Addr(),
	)

	// Gate the listener: Accept blocks until Commit so that no traffic can
	// reach an uncommitted (or rolled-back) service instance.
	gate := newGatedListener(listener)

	// Create service instance
	svc := &Service{
		Name:             svcCfg.Name,
		Config:           svcCfg,
		globalConfig:     r.config,
		listener:         gate,
		tsServer:         r.tsServer,
		tsnetServer:      tsnetServer,
		metricsCollector: r.metricsCollector,
		serving:          make(chan struct{}),
	}

	// Create handler early to catch configuration errors
	handlerStart := time.Now()
	slog.Debug("creating handler for service",
		"service", svcCfg.Name,
		"backend_addr", svcCfg.BackendAddr,
	)
	handler, err := svc.CreateHandler()
	if err != nil {
		_ = gate.Close()
		if tsnetServer != nil {
			if discardErr := r.tsServer.DiscardService(svcCfg.Name, tsnetServer); discardErr != nil {
				slog.Debug("failed to discard tsnet server after handler failure",
					"service", svcCfg.Name,
					"error", discardErr,
				)
			}
		}
		slog.Debug("handler creation failed",
			"service", svcCfg.Name,
			"duration", time.Since(handlerStart),
			"error", err,
		)
		return nil, err
	}
	svc.handler = handler
	slog.Debug("handler created for service",
		"service", svcCfg.Name,
		"duration", time.Since(handlerStart),
	)

	// Create HTTP server with timeouts
	svc.server = &http.Server{
		Handler:           svc.handler,
		ReadHeaderTimeout: config.DefaultReadHeaderTimeout,
	}

	// For Funnel-enabled services, extract the real client IP from FunnelConn
	if funnelEnabled {
		svc.server.ConnContext = funnel.ConnContext
	}

	// Override with configured values if provided
	if svcCfg.ReadHeaderTimeout != nil {
		svc.server.ReadHeaderTimeout = *svcCfg.ReadHeaderTimeout
	}
	if svcCfg.WriteTimeout != nil {
		svc.server.WriteTimeout = *svcCfg.WriteTimeout
	}
	if svcCfg.IdleTimeout != nil {
		svc.server.IdleTimeout = *svcCfg.IdleTimeout
	}

	slog.Debug("HTTP server configured",
		"service", svcCfg.Name,
		"read_header_timeout", svc.server.ReadHeaderTimeout,
		"write_timeout", svc.server.WriteTimeout,
		"idle_timeout", svc.server.IdleTimeout,
	)

	// Track active connections per service when metrics are enabled
	if svc.metricsCollector != nil {
		svc.server.ConnState = svc.metricsCollector.ConnStateHook(svcCfg.Name)
	}

	// Start serving in background. Serve blocks on the gated Accept until
	// either Commit opens the gate or Close shuts the server down.
	go func() {
		defer close(svc.serving)
		slog.Debug("service listening", "service", svcCfg.Name, "address", listener.Addr())
		if err := svc.server.Serve(gate); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("service serve error", "service", svcCfg.Name, "error", err)
		}
	}()

	return svc, nil
}

// Commit publishes the prepared service: the backing tsnet server replaces
// any previous instance atomically and the listener gate opens, after which
// the service immediately serves traffic with its new configuration. It
// returns the previous tsnet node without closing it; the caller is
// responsible for closing it only after the old service has drained its
// in-flight requests, so active connections are never severed prematurely.
func (s *Service) Commit() (tsnet.TSNetServer, error) {
	var previous tsnet.TSNetServer
	if s.tsServer != nil && s.tsnetServer != nil {
		prev, err := s.tsServer.CommitService(s.Name, s.tsnetServer)
		if err != nil {
			return nil, err
		}
		previous = prev
	}
	if g, ok := s.listener.(*gatedListener); ok {
		g.Open()
	}
	return previous, nil
}

// Handler returns the HTTP handler for this service
func (s *Service) Handler() http.Handler {
	return s.handler
}

// SetHandler sets the handler for the service (used for testing)
func (s *Service) SetHandler(h http.Handler) {
	s.handler = h
}

// CreateHandler creates the HTTP handler for the service, returning an error if configuration is invalid
func (s *Service) CreateHandler() (http.Handler, error) {
	// Create transport config from global settings
	transportConfig := &proxy.TransportConfig{}
	if s.Config.ResponseHeaderTimeout != nil {
		transportConfig.ResponseHeaderTimeout = *s.Config.ResponseHeaderTimeout
	}

	// Get trusted proxies from global config
	var trustedProxies []string
	if s.globalConfig != nil {
		trustedProxies = s.globalConfig.Global.TrustedProxies
		// Set transport timeouts from global config
		if s.globalConfig.Global.DialTimeout != nil {
			transportConfig.DialTimeout = *s.globalConfig.Global.DialTimeout
		}
		if s.globalConfig.Global.KeepAliveTimeout != nil {
			transportConfig.KeepAliveTimeout = *s.globalConfig.Global.KeepAliveTimeout
		}
		if s.globalConfig.Global.IdleConnTimeout != nil {
			transportConfig.IdleConnTimeout = *s.globalConfig.Global.IdleConnTimeout
		}
		if s.globalConfig.Global.TLSHandshakeTimeout != nil {
			transportConfig.TLSHandshakeTimeout = *s.globalConfig.Global.TLSHandshakeTimeout
		}
		if s.globalConfig.Global.ExpectContinueTimeout != nil {
			transportConfig.ExpectContinueTimeout = *s.globalConfig.Global.ExpectContinueTimeout
		}
	}

	// Create proxy handler with unified configuration
	insecureSkipVerify := s.Config.InsecureSkipVerify != nil && *s.Config.InsecureSkipVerify
	handler, err := proxy.NewHandler(&proxy.HandlerConfig{
		BackendAddr:        s.Config.BackendAddr,
		TransportConfig:    transportConfig,
		TrustedProxies:     trustedProxies,
		MetricsCollector:   s.metricsCollector,
		ServiceName:        s.Config.Name,
		UpstreamHeaders:    s.Config.UpstreamHeaders,
		DownstreamHeaders:  s.Config.DownstreamHeaders,
		RemoveUpstream:     s.Config.RemoveUpstream,
		RemoveDownstream:   s.Config.RemoveDownstream,
		FlushInterval:      s.Config.FlushInterval,
		InsecureSkipVerify: insecureSkipVerify,
	})
	if err != nil {
		return nil, err
	}

	// Log security warning if TLS verification is disabled
	if insecureSkipVerify {
		slog.Warn("TLS certificate verification disabled for service connection to backend",
			"service", s.Config.Name,
			"backend", s.Config.BackendAddr)
	}

	// Wrap with middleware - convert to http.Handler for middleware chaining
	var httpHandler http.Handler = handler

	// Wrap with request ID middleware - this should be early in the chain
	httpHandler = middleware.RequestID(httpHandler)

	// Apply request body size limit
	maxBodySize := s.getMaxRequestBodySize()
	if maxBodySize > 0 {
		httpHandler = middleware.MaxBytesHandler(maxBodySize)(httpHandler)
	}

	// Wrap with whois middleware if enabled
	whoisEnabled := s.Config.WhoisEnabled != nil && *s.Config.WhoisEnabled
	if whoisEnabled && s.tsServer != nil {
		// Get the tsnet server instance for this service
		serviceServer := s.tsServer.GetServiceServer(s.Config.Name)
		if serviceServer != nil {
			var whoisTimeout time.Duration
			if s.Config.WhoisTimeout != nil {
				whoisTimeout = *s.Config.WhoisTimeout
			} else {
				whoisTimeout = config.DefaultWhoisTimeout
			}
			// Create a whois client adapter for the tsnet server
			whoisClient := tailscale.NewWhoisClientAdapter(serviceServer, s.metricsCollector, s.Config.Name)
			// Use the whois middleware with internalized cache
			httpHandler = middleware.Whois(whoisClient, whoisEnabled, whoisTimeout, defaultWhoisCacheSize, defaultWhoisCacheTTL)(httpHandler)
		}
	}

	// Strip X-Tailscale-* headers unconditionally to prevent identity spoofing.
	// This wraps the whois middleware so spoofed headers are removed before
	// reaching any handler, regardless of whether whois lookup is enabled.
	httpHandler = middleware.StripTailscaleHeaders(httpHandler)

	// Wrap with metrics middleware if collector is available
	if s.metricsCollector != nil {
		httpHandler = s.metricsCollector.Middleware(s.Config.Name, httpHandler)
	}

	// Wrap with access logging middleware if enabled
	if s.isAccessLogEnabled() {
		httpHandler = middleware.AccessLog(slog.Default(), s.Config.Name)(httpHandler)
	}

	// Create a wrapper that preserves the Close method from the original handler
	return &handlerWithClose{
		Handler:      httpHandler,
		closeHandler: handler,
	}, nil
}

// isAccessLogEnabled returns whether access logging is enabled for this service
func (s *Service) isAccessLogEnabled() bool {
	// First check service-specific setting
	if s.Config.AccessLog != nil {
		return *s.Config.AccessLog
	}
	// Then check global setting
	if s.globalConfig != nil && s.globalConfig.Global.AccessLog != nil {
		return *s.globalConfig.Global.AccessLog
	}
	// Default to true
	return true
}

// getMaxRequestBodySize returns the max request body size for this service
// It returns the service-specific override if set, otherwise the global value
// A negative value means no limit should be applied
func (s *Service) getMaxRequestBodySize() int64 {
	if s.Config.MaxRequestBodySize != nil {
		// If explicitly set, use the value as-is. 0 is a valid explicit limit.
		return *s.Config.MaxRequestBodySize
	}
	if s.globalConfig != nil && s.globalConfig.Global.MaxRequestBodySize != nil {
		// If explicitly set globally, use the value as-is.
		return *s.globalConfig.Global.MaxRequestBodySize
	}
	// Default if no config available or not explicitly set anywhere
	return config.DefaultMaxRequestBodySize
}

// Stop gracefully stops the service: it stops accepting new connections,
// waits for in-flight requests to complete within ctx's deadline, then closes
// the listener and handler. Idempotent — repeat calls return the result of
// the first run and never double-close resources.
func (s *Service) Stop(ctx context.Context) error {
	s.stopOnce.Do(func() {
		s.stopErr = s.stop(ctx)
	})
	return s.stopErr
}

// stop performs the one-time shutdown work for Stop. The wait on the Serve
// goroutine is bounded by ctx, so a handler that ignores cancellation cannot
// pin a reload or shutdown indefinitely; once ctx expires the in-flight
// request contexts are cancelled and the caller proceeds to tear down the
// underlying node, which force-closes any stragglers' connections.
func (s *Service) stop(ctx context.Context) error {
	if s.server != nil {
		// http.Server.Shutdown closes the listener and waits for active
		// handlers; requests that outlive ctx are cancelled with
		// context.DeadlineExceeded.
		if err := s.server.Shutdown(ctx); err != nil {
			s.stopErr = err
		}
	}

	// Close the (possibly gated) listener. Shutdown already closed it in the
	// normal path; tolerate net.ErrClosed so rollback/removal paths are safe.
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			slog.Warn("failed to close listener", "service", s.Config.Name, "error", err)
		}
	}

	// Best-effort bounded wait for the Serve goroutine. On a clean Shutdown it
	// has already returned; on a timeout we do not block past the budget.
	if s.serving != nil && ctx != nil {
		select {
		case <-s.serving:
		case <-ctx.Done():
		}
	}

	// Close the handler if it implements Close
	if s.handler != nil {
		if closer, ok := s.handler.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				slog.Warn("failed to close handler", "service", s.Config.Name, "error", err)
			}
		}
	}

	return s.stopErr
}

// Shutdown gracefully shuts down all services. It stops accepting new
// connections immediately and lets every service drain in-flight requests
// within ctx's deadline. Concurrent or repeated calls converge to a single
// shutdown: only the first invocation performs work and its result is
// returned to every caller, so duplicate termination signals cannot
// double-close listeners or corrupt metrics.
func (r *Registry) Shutdown(ctx context.Context) error {
	var result error
	r.shutdownOnce.Do(func() {
		result = r.performShutdown(ctx)
	})
	return result
}

// performShutdown executes the one-time shutdown sequence.
func (r *Registry) performShutdown(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	services := r.services
	// Detach the map so no further lifecycle mutation can reach these
	// instances; active-service metrics reflect the drained state.
	r.services = make(map[string]*Service)
	if r.metricsCollector != nil {
		r.metricsCollector.SetActiveServices(0)
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	errCh := make(chan error, len(services))

	for _, svc := range services {
		wg.Add(1)
		go func(s *Service) {
			defer wg.Done()
			if err := s.Stop(ctx); err != nil {
				errCh <- tserrors.WrapInternal(err, fmt.Sprintf("shutting down service %q", s.Config.Name))
			}
		}(svc)
	}

	wg.Wait()
	close(errCh)

	// Collect any errors
	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

// AddService dynamically prepares and registers a new service. The service is
// fully started (node up, listener and handler created) before it is
// published in the registry; only then does its listener begin accepting
// connections. Returns an error if the service already exists, the registry
// is shut down, or preparation fails — in which case all new resources are
// rolled back and existing services are unaffected. Thread-safe.
func (r *Registry) AddService(svcCfg config.Service) error {
	start := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("add", false, time.Since(start))
		}
		return fmt.Errorf("cannot add service %s: registry is shut down", svcCfg.Name)
	}

	// Check if service already exists
	if _, exists := r.services[svcCfg.Name]; exists {
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("add", false, time.Since(start))
		}
		return fmt.Errorf("service %s already exists", svcCfg.Name)
	}

	// Prepare the service without publishing it. Nothing accepts traffic yet.
	svc, err := r.startService(svcCfg)
	if err != nil {
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("add", false, time.Since(start))
		}
		return fmt.Errorf("failed to start service %s: %w", svcCfg.Name, err)
	}

	// Publish atomically and open the listener gate. If the tsnet commit
	// fails (old node could not be swapped in), roll the whole service back.
	// A brand-new add has no previous node, so any returned instance is closed.
	previous, err := svc.Commit()
	if err != nil {
		rollbackCtx, rollbackCancel := context.WithTimeout(context.Background(), serviceStopTimeout)
		_ = svc.Stop(rollbackCtx)
		rollbackCancel()
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("add", false, time.Since(start))
		}
		return fmt.Errorf("failed to commit service %s: %w", svcCfg.Name, err)
	}
	if previous != nil {
		if closeErr := r.tsServer.CloseServerInstance(previous, svcCfg.Name); closeErr != nil {
			slog.Error("failed to close superseded tsnet server", "service", svcCfg.Name, "error", closeErr)
		}
	}

	// Add to registry only after the service is serving, so readers never
	// observe a service that cannot accept connections.
	r.services[svcCfg.Name] = svc

	// Record metrics
	if r.metricsCollector != nil {
		r.metricsCollector.RecordServiceOperation("add", true, time.Since(start))
		r.metricsCollector.SetActiveServices(len(r.services))
	}

	slog.Info("added service", "service", svcCfg.Name)
	return nil
}

// RemoveService gracefully stops and removes a service from the registry.
// In-flight requests are drained within the service stop budget before the
// listener and tsnet node are torn down. Returns an error if the service is
// not found or fails to stop. Thread-safe and idempotent across shutdown.
func (r *Registry) RemoveService(name string) error {
	start := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	svc, exists := r.services[name]
	if !exists {
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("remove", false, time.Since(start))
		}
		return fmt.Errorf("service %s not found", name)
	}

	// Drop the registry entry first so no caller can look the service up
	// while it drains; the local reference keeps it alive for Stop.
	delete(r.services, name)
	if r.metricsCollector != nil {
		r.metricsCollector.SetActiveServices(len(r.services))
	}

	// Stop the service (drains in-flight requests, closes listener and handler).
	// http.Server.Shutdown closes the listener immediately, so once Stop runs
	// the service cannot accept new connections regardless of whether the
	// drain finishes in budget; the table entry therefore stays removed to
	// keep the service table identical to the real listening sockets.
	ctx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
	defer cancel()

	stopErr := svc.Stop(ctx)

	// Close the tsnet server for this service
	if r.tsServer != nil {
		if err := r.tsServer.CloseService(name); err != nil {
			slog.Error("failed to close tsnet server for service", "service", name, "error", err)
			// Continue with removal even if tsnet close fails
		}
	}

	// Record metrics
	if r.metricsCollector != nil {
		r.metricsCollector.RecordServiceOperation("remove", stopErr == nil, time.Since(start))
	}

	if stopErr != nil {
		slog.Warn("service removed but in-flight drain did not finish in budget",
			"service", name, "error", stopErr)
		return fmt.Errorf("failed to stop service %s: %w", name, stopErr)
	}

	slog.Info("removed service", "service", name)
	return nil
}

// validateServiceConfig checks service config for common errors before updating.
//
// Validates:
//   - Non-empty service name and backend address
//   - Absolute unix socket paths (unix://)
//   - TLS mode is one of "off" or "auto"
//   - Non-negative timeouts
//
// Returns error if invalid.
func (r *Registry) validateServiceConfig(cfg config.Service) error {
	// Validate service name
	if cfg.Name == "" {
		return fmt.Errorf("service name is required")
	}

	// Validate backend address
	if cfg.BackendAddr == "" {
		return fmt.Errorf("backend address is required")
	}

	// Validate backend address format
	path, unix := strings.CutPrefix(cfg.BackendAddr, "unix://")
	if unix {
		// Unix socket path validation
		if !filepath.IsAbs(path) {
			return fmt.Errorf("unix socket path must be absolute: %s", path)
		}
	} else {
		// TCP address validation
		// Add scheme if missing, consistent with proxy.parseBackendURL
		addr := cfg.BackendAddr
		if !strings.Contains(addr, "://") {
			addr = "http://" + addr
		}
		if _, err := url.Parse(addr); err != nil {
			return fmt.Errorf("invalid backend address: %w", err)
		}
	}

	// Validate TLS mode
	switch cfg.TLSMode {
	case config.TLSModeOff, config.TLSModeAuto:
		// Valid modes
	default:
		return fmt.Errorf("invalid TLS mode: %s (must be '%s' or '%s')", cfg.TLSMode, config.TLSModeOff, config.TLSModeAuto)
	}

	// Validate timeout values
	if cfg.ReadHeaderTimeout != nil && *cfg.ReadHeaderTimeout < 0 {
		return fmt.Errorf("read header timeout must be non-negative")
	}
	if cfg.WriteTimeout != nil && *cfg.WriteTimeout < 0 {
		return fmt.Errorf("write timeout must be non-negative")
	}
	if cfg.IdleTimeout != nil && *cfg.IdleTimeout < 0 {
		return fmt.Errorf("idle timeout must be non-negative")
	}
	if cfg.ResponseHeaderTimeout != nil && *cfg.ResponseHeaderTimeout < 0 {
		return fmt.Errorf("response header timeout must be non-negative")
	}

	return nil
}

// UpdateService swaps a running service to newCfg with a converging
// prepare-then-commit switch:
//
//  1. The new instance is fully prepared (node up, listener, handler) while
//     the old one keeps serving. The new listener is gated, so it accepts no
//     traffic yet.
//  2. On successful preparation the new instance is committed atomically and
//     starts serving with the new configuration; the old instance is then
//     drained and removed.
//  3. If anything fails before commit, the prepared instance is discarded and
//     the old service keeps serving with its previous configuration.
//
// Requests therefore complete against either the old or the new handler,
// never a half-switched one. Thread-safe.
func (r *Registry) UpdateService(name string, newCfg config.Service) error {
	start := time.Now()
	failed := func(err error) error {
		if r.metricsCollector != nil {
			r.metricsCollector.RecordServiceOperation("update", false, time.Since(start))
		}
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return failed(fmt.Errorf("cannot update service %s: registry is shut down", name))
	}

	// Check if service exists
	oldSvc, exists := r.services[name]
	if !exists {
		return failed(fmt.Errorf("service %s not found", name))
	}

	// Validate the new configuration before touching the running service so a
	// bad config never causes even a brief outage.
	if err := r.validateServiceConfig(newCfg); err != nil {
		return failed(fmt.Errorf("invalid service configuration: %w", err))
	}

	// Store old service config for logging/debugging
	oldConfig := oldSvc.Config

	// Prepare the replacement while the old service keeps serving. The gate
	// ensures the replacement accepts no connections yet.
	newSvc, err := r.startService(newCfg)
	if err != nil {
		slog.Error("failed to prepare updated service; keeping previous configuration",
			"service", name, "error", err)
		return failed(fmt.Errorf("failed to start updated service %s: %w", name, err))
	}

	// Commit the replacement: atomically swap the active tsnet node and open
	// the new gate. The old node is returned but kept open so requests still
	// in flight against the old listener can finish uninterrupted.
	previousTsnet, err := newSvc.Commit()
	if err != nil {
		// Roll back the prepared instance; the old service is untouched. The
		// gate never opened, so the replacement accepted no connections and
		// its shutdown is immediate.
		rollbackCtx, rollbackCancel := context.WithTimeout(context.Background(), serviceStopTimeout)
		_ = newSvc.Stop(rollbackCtx)
		rollbackCancel()
		slog.Error("failed to commit updated service; keeping previous configuration",
			"service", name, "error", err)
		return failed(fmt.Errorf("failed to commit updated service %s: %w", name, err))
	}

	// Publish the replacement. The old instance is removed from the table but
	// kept locally so it can drain in-flight requests to completion.
	r.services[name] = newSvc

	// Drain the old instance. Its listener can no longer accept new
	// connections (the gate/entry swapped at commit); Shutdown only waits for
	// requests already in flight, bounded by the service stop budget. The old
	// tsnet node stays up until this drain completes, so in-flight responses
	// are delivered in full rather than reset.
	drainCtx, cancel := context.WithTimeout(context.Background(), serviceStopTimeout)
	drainErr := oldSvc.Stop(drainCtx)
	cancel()

	// Only now, after the old server is quiesced, tear down its tsnet node.
	if previousTsnet != nil && r.tsServer != nil {
		if closeErr := r.tsServer.CloseServerInstance(previousTsnet, name); closeErr != nil {
			slog.Error("failed to close previous tsnet server after drain",
				"service", name, "error", closeErr)
		}
	}

	if drainErr != nil {
		// The new service is already live; a drain timeout only means some
		// old requests were cancelled once the budget elapsed. Log it but do
		// not fail the switch.
		slog.Warn("old service did not drain fully during update",
			"service", name, "error", drainErr)
	}

	// Record success metric
	if r.metricsCollector != nil {
		r.metricsCollector.RecordServiceOperation("update", true, time.Since(start))
		// Active services count doesn't change on update
	}

	slog.Info("updated service",
		"service", name,
		"old_backend", oldConfig.BackendAddr,
		"new_backend", newCfg.BackendAddr,
	)
	return nil
}
