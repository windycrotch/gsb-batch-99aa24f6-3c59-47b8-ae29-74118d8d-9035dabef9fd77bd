// Package app provides the main application lifecycle management for tsbridge.
package app

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jtdowney/tsbridge/internal/config"
	tserrors "github.com/jtdowney/tsbridge/internal/errors"
	"github.com/jtdowney/tsbridge/internal/metrics"
	"github.com/jtdowney/tsbridge/internal/service"
	"github.com/jtdowney/tsbridge/internal/tailscale"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// App encapsulates the tsbridge application lifecycle
type App struct {
	cfg           *config.Config
	provider      config.Provider
	tsServer      *tailscale.Server
	registry      *service.Registry
	metricsServer *metrics.Server
	startOnce     sync.Once
	stopOnce      sync.Once
	configWatcher context.CancelFunc
	// mu serializes configuration reloads and makes them mutually exclusive
	// with shutdown, so concurrent signals/reloads converge to a single
	// consistent outcome and the service table can never diverge from the
	// listening sockets.
	mu sync.RWMutex
	// shutting is set under mu when shutdown begins; reloads arriving
	// afterwards are rejected instead of mutating a draining registry.
	shutting bool
}

// Options allows customizing App creation for testing
type Options struct {
	TSServer *tailscale.Server
	Registry *service.Registry
	Provider config.Provider
}

// NewApp creates a new App instance with the given configuration
func NewApp(cfg *config.Config) (*App, error) {
	return NewAppWithOptions(cfg, Options{})
}

// NewAppWithOptions creates a new App instance with custom options
func NewAppWithOptions(cfg *config.Config, opts Options) (*App, error) {
	if opts.Provider != nil {
		loaded, err := opts.Provider.Load(context.Background())
		if err != nil {
			return nil, tserrors.WrapConfig(err, "failed to load config from provider")
		}
		cfg = loaded
	}

	if cfg == nil {
		return nil, tserrors.NewValidationError("config cannot be nil")
	}

	providerName := ""
	if opts.Provider != nil {
		providerName = opts.Provider.Name()
	}
	if err := cfg.Validate(providerName); err != nil {
		// The error from Validate is already a validation error
		return nil, err
	}

	tsServer := opts.TSServer
	if tsServer == nil {
		slog.Debug("creating tailscale server")
		var err error
		tsServer, err = tailscale.NewServer(cfg.Tailscale)
		if err != nil {
			return nil, tserrors.WrapResource(err, "failed to create tailscale server")
		}
	}

	registry := opts.Registry
	if registry == nil {
		registry = service.NewRegistry(cfg, tsServer)
	}

	app := &App{
		cfg:      cfg,
		provider: opts.Provider,
		tsServer: tsServer,
		registry: registry,
	}

	if cfg.Global.MetricsAddr != "" {
		if err := app.setupMetrics(); err != nil {
			// Clean up tsServer if metrics setup fails and we created it
			if opts.TSServer == nil {
				tsServer.Close()
			}
			return nil, tserrors.WrapResource(err, "failed to setup metrics")
		}
	}

	return app, nil
}

// setupMetrics initializes the metrics server and collector
func (a *App) setupMetrics() error {
	slog.Debug("creating metrics collector")
	collector := metrics.NewCollector()
	reg := prometheus.NewRegistry()

	// Register default collectors (Go runtime and process metrics)
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	if err := collector.Register(reg); err != nil {
		return tserrors.WrapResource(err, "failed to register metrics")
	}

	a.registry.SetMetricsCollector(collector)

	// Create metrics server (but don't start it yet)
	var metricsTimeout time.Duration
	if a.cfg.Global.MetricsReadHeaderTimeout != nil {
		metricsTimeout = *a.cfg.Global.MetricsReadHeaderTimeout
	}
	a.metricsServer = metrics.NewServer(a.cfg.Global.MetricsAddr, reg, metricsTimeout)

	return nil
}

// Start starts the application and all its services
func (a *App) Start(ctx context.Context) error {
	var startErr error
	a.startOnce.Do(func() {
		// Start watching for configuration changes if provider supports it
		if a.provider != nil {
			watchCtx, cancel := context.WithCancel(ctx)
			a.configWatcher = cancel

			configCh, err := a.provider.Watch(watchCtx)
			if err != nil {
				slog.Warn("failed to start config watcher", "error", err)
			} else if configCh != nil {
				go a.watchConfigChanges(watchCtx, configCh)
			}
		}

		if a.metricsServer != nil {
			slog.Debug("starting metrics server", "address", a.cfg.Global.MetricsAddr)
			if err := a.metricsServer.Start(ctx); err != nil {
				startErr = tserrors.WrapResource(err, "failed to start metrics server")
				return
			}
			slog.Info("metrics server listening", "address", a.metricsServer.Addr())
		}

		slog.Info("starting services")
		if err := a.registry.StartServices(); err != nil {
			// Check if this is a partial failure
			if startupErr, ok := tserrors.AsServiceStartupError(err); ok && !startupErr.AllFailed() {
				// Some services started successfully, log the failures but continue
				slog.Warn("some services failed to start",
					"successful", startupErr.Successful,
					"failed", startupErr.Failed,
					"total", startupErr.Total,
					"failures", startupErr.Failures)
				// Continue running with partial services
			} else {
				// All services failed or other error type
				startErr = err
				// If all services fail, shut down metrics server
				if a.metricsServer != nil {
					if shutdownErr := a.metricsServer.Shutdown(context.Background()); shutdownErr != nil {
						slog.Error("failed to shutdown metrics server", "error", shutdownErr)
					}
				}
				return
			}
		}
	})

	return startErr
}

// Shutdown gracefully shuts down the application
func (a *App) Shutdown(ctx context.Context) error {
	var shutdownErr error
	a.stopOnce.Do(func() {
		shutdownErr = a.performShutdown(ctx)
	})
	return shutdownErr
}

// performShutdown performs the actual shutdown sequence. It takes the same
// lock as ReloadConfig so a reload and shutdown cannot interleave, and marks
// the app as shutting so any reload queued afterwards is rejected.
func (a *App) performShutdown(ctx context.Context) error {
	a.mu.Lock()
	a.shutting = true
	a.mu.Unlock()

	var errs []error

	if a.configWatcher != nil {
		a.configWatcher()
	}

	if err := a.registry.Shutdown(ctx); err != nil {
		// The error from Shutdown is already typed
		slog.Error("failed to shutdown services", "error", err)
		errs = append(errs, err)
	}

	if a.metricsServer != nil {
		if err := a.metricsServer.Shutdown(ctx); err != nil {
			slog.Error("failed to shutdown metrics server", "error", err)
			errs = append(errs, tserrors.WrapInternal(err, "failed to shutdown metrics server"))
		}
	}

	if err := a.tsServer.Close(); err != nil {
		// Timeout on close is logged but does not fail shutdown
		if tserrors.IsTimeout(err) {
			slog.Warn("tailscale server close timed out but continuing shutdown", "error", err)
		} else {
			slog.Error("failed to close tailscale server", "error", err)
			errs = append(errs, tserrors.WrapResource(err, "failed to close tailscale server"))
		}
	}

	if len(errs) == 0 {
		slog.Info("shutdown complete")
		return nil
	}

	return errors.Join(errs...)
}

// watchConfigChanges monitors for configuration changes from the provider
func (a *App) watchConfigChanges(ctx context.Context, configCh <-chan *config.Config) {
	for {
		select {
		case <-ctx.Done():
			return
		case newCfg, ok := <-configCh:
			if !ok {
				return
			}

			slog.Info("configuration changed, reloading services")
			if err := a.ReloadConfig(newCfg); err != nil {
				slog.Error("failed to reload configuration", "error", err)
			}
		}
	}
}

// ReloadConfig converges the running services toward newCfg. The switch is
// per-service and atomic: each service either fully adopts its new
// configuration or keeps serving its previous one, and a failure never
// affects another service. On return, a.cfg is reconciled to match the
// services that are actually listening, so repeated or concurrent reloads
// converge to the same end state as a single reload.
//
// This method is exported for testing purposes.
func (a *App) ReloadConfig(newCfg *config.Config) error {
	start := time.Now()

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.shutting {
		return tserrors.NewValidationError("cannot reload configuration while shutting down")
	}

	oldCfg := a.cfg
	result, err := reloadConfigWithRegistry(oldCfg, newCfg, a.registry)

	// Reconcile the persisted config with the services that are actually
	// serving. Successful changes take effect; failed services retain their
	// previous configuration, matching the live listener table exactly.
	active := a.registry.ActiveServiceConfigs()
	a.cfg = reconcileConfig(newCfg, active)

	if a.registry != nil {
		if collector := a.registry.GetMetricsCollector(); collector != nil {
			collector.RecordConfigReload(err == nil, time.Since(start))
			// Surface each failed per-service switch as its own metric so
			// operators can see which service kept its previous configuration.
			for name, failure := range result.failed {
				collector.RecordConfigReloadFailure(failure.operation, name)
			}
		}
	}

	return err
}

// findServicesToRemove returns names of services in old config not present in new config.
func findServicesToRemove(old, new *config.Config) []string {
	newServices := make(map[string]bool)
	for _, svc := range new.Services {
		newServices[svc.Name] = true
	}

	var toRemove []string
	for _, svc := range old.Services {
		if !newServices[svc.Name] {
			toRemove = append(toRemove, svc.Name)
		}
	}
	return toRemove
}

// findServicesToAdd returns services in new config but not in old.
func findServicesToAdd(old, new *config.Config) []config.Service {
	oldServices := make(map[string]bool)
	for _, svc := range old.Services {
		oldServices[svc.Name] = true
	}

	var toAdd []config.Service
	for _, svc := range new.Services {
		if !oldServices[svc.Name] {
			toAdd = append(toAdd, svc)
		}
	}
	return toAdd
}

// findServicesToUpdate returns services present in both configs with changed configuration.
func findServicesToUpdate(old, new *config.Config) []config.Service {
	oldServices := make(map[string]config.Service)
	for _, svc := range old.Services {
		oldServices[svc.Name] = svc
	}

	var toUpdate []config.Service
	for _, newSvc := range new.Services {
		if oldSvc, exists := oldServices[newSvc.Name]; exists {
			if !config.ServiceConfigEqual(oldSvc, newSvc) {
				toUpdate = append(toUpdate, newSvc)
			}
		}
	}
	return toUpdate
}

// MetricsAddr returns the actual address the metrics server is listening on.
// Returns empty string if metrics server is not running.
func (a *App) MetricsAddr() string {
	if a.metricsServer == nil {
		return ""
	}
	return a.metricsServer.Addr()
}

// ShutdownTimeout returns the configured graceful-shutdown budget. It always
// returns a positive duration, falling back to the package default when the
// configuration is missing or unset.
func (a *App) ShutdownTimeout() time.Duration {
	if a.cfg != nil && a.cfg.Global.ShutdownTimeout != nil && *a.cfg.Global.ShutdownTimeout > 0 {
		return *a.cfg.Global.ShutdownTimeout
	}
	return config.DefaultShutdownTimeout
}
