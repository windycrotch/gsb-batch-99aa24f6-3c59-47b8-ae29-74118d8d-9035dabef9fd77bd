package main

import (
	"context"
	"game-server-selector/internal/domain"
	serverhttp "game-server-selector/internal/server/http"
	"game-server-selector/internal/services"
	"game-server-selector/internal/storage"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configService := services.NewConfigService()
	//TODO: after added new storage support we need to check config and init storage
	inMemoryStorage := storage.NewInMemoryStorage()
	metricService := services.NewMetricService()
	metricService.Register()
	serverService := services.NewServerService(inMemoryStorage, metricService)
	serverDomain := domain.NewServerDomain(serverService, configService)

	// Standalone Prometheus endpoint (kept for the PROMETHEUS_PORT config).
	// The same registry is also exposed on the game port at /metrics.
	var metricsServer *http.Server
	if configService.IsPrometheusEnabled() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metricService.Handler())
		metricsServer = &http.Server{
			Addr:              configService.GetPrometheusPort(),
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Default().Println("Metrics server stopped:", err)
			}
		}()
	}

	// Periodic reclamation makes expiry reliable even when no list/search
	// traffic arrives; list/search also run the same idempotent pass inline.
	reclaimStop := make(chan struct{})
	go runExpirySweeper(serverDomain, configService, reclaimStop)

	fiberServer := serverhttp.NewFiberServer(serverDomain, configService, metricService)

	shutdownSignal := make(chan os.Signal, 1)
	signal.Notify(shutdownSignal, os.Interrupt, syscall.SIGTERM)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- fiberServer.Start()
	}()

	select {
	case err := <-serverErr:
		// The HTTP server exited on its own (e.g. failed to bind). Stop the
		// background work and exit with the error.
		close(reclaimStop)
		if err != nil {
			panic(err)
		}
	case sig := <-shutdownSignal:
		log.Default().Printf("Received %s, draining in-flight requests and shutting down", sig)
		close(reclaimStop)

		// Stop accepting new work and wait for in-flight requests to finish.
		if err := fiberServer.Stop(); err != nil {
			log.Default().Println("Error during HTTP graceful shutdown:", err)
		}

		if metricsServer != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := metricsServer.Shutdown(ctx); err != nil {
				log.Default().Println("Error shutting down metrics server:", err)
			}
			cancel()
		}
		log.Default().Println("Shutdown complete")
	}
}

// runExpirySweeper triggers one reclaim pass every half TTL (bounded to
// [100ms, 5s]) so expired rooms are removed promptly and the online count
// stays aligned with the catalog even under idle traffic.
func runExpirySweeper(serverDomain domain.ServerDomain, configService services.ConfigService, stop <-chan struct{}) {
	ttl := time.Duration(configService.GetServerDirtySeconds()) * time.Second
	interval := ttl / 2
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	if interval > 5*time.Second {
		interval = 5 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	reclaimer, ok := serverDomain.(domain.ExpiryReclaimer)
	if !ok {
		return
	}

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if removed, err := reclaimer.ReclaimExpired(); err != nil {
				log.Default().Println("Error reclaiming expired servers:", err)
			} else if removed > 0 {
				log.Default().Printf("Expiry sweeper removed %d expired server(s)", removed)
			}
		}
	}
}
