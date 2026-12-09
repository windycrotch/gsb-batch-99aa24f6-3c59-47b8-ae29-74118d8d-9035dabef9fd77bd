package service

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jtdowney/tsbridge/internal/config"
	"github.com/jtdowney/tsbridge/internal/tailscale"
	"github.com/jtdowney/tsbridge/internal/tsnet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// realListenerFactory builds a tailscale server whose tsnet instances back
// every listener with a real loopback TCP socket, so the full
// prepare -> gate -> commit -> drain path runs against genuine connections
// instead of the immediately-closing mock listener.
func realListenerFactory(t *testing.T, cfg config.Tailscale) *tailscale.Server {
	t.Helper()
	factory := func(serviceName string) tsnet.TSNetServer {
		mock := tsnet.NewMockTSNetServer()
		mock.ListenFunc = func(_, _ string) (net.Listener, error) {
			return net.Listen("tcp", "127.0.0.1:0")
		}
		mock.ListenTLSFunc = func(_, _ string) (net.Listener, error) {
			return net.Listen("tcp", "127.0.0.1:0")
		}
		mock.ListenFunnelFunc = func(_, _ string) (net.Listener, error) {
			return net.Listen("tcp", "127.0.0.1:0")
		}
		return mock
	}
	server, err := tailscale.NewServerWithFactory(cfg, factory)
	require.NoError(t, err)
	return server
}

func newPerfRegistry(t *testing.T, backends map[string]*httptest.Server) (*Registry, *config.Config) {
	t.Helper()
	cfg := &config.Config{
		Global: config.Global{ShutdownTimeout: new(5 * time.Second)},
		Tailscale: config.Tailscale{
			AuthKey:  "test-key",
			StateDir: t.TempDir(),
		},
	}
	names := make([]string, 0, len(backends))
	for name := range backends {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		cfg.Services = append(cfg.Services, config.Service{
			Name:        name,
			BackendAddr: backends[name].Listener.Addr().String(),
			TLSMode:     config.TLSModeOff,
		})
	}
	cfg.SetDefaults()

	tsServer := realListenerFactory(t, cfg.Tailscale)
	registry := NewRegistry(cfg, tsServer)
	require.NoError(t, registry.StartServices())
	return registry, cfg
}

// TestUpdate_BatchSwitchDoesNotDisturbUntouchedService drives the documented
// performance scenario: with many concurrent long-lived clients hitting an
// untouched service, a batch update of several other services must leave the
// untouched service at 100% success while every updated service converges to
// its new backend within the two-second switch budget.
func TestUpdate_BatchSwitchDoesNotDisturbUntouchedService(t *testing.T) {
	const (
		workers       = 50
		updatedCount  = 5
		switchBudget  = 2 * time.Second
		latencyBudget = 200 * time.Millisecond
	)

	backends := map[string]*httptest.Server{}
	// One service that is never reloaded plus five that are switched.
	backends["steady"] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("steady"))
	}))
	for i := range updatedCount {
		name := fmt.Sprintf("svc-%d", i)
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(name))
		}))
		backends[name] = b
	}
	t.Cleanup(func() {
		for _, b := range backends {
			b.Close()
		}
	})

	registry, cfg := newPerfRegistry(t, backends)
	t.Cleanup(func() { _ = registry.Shutdown(context.Background()) })

	steadySvc, ok := registry.GetService("steady")
	require.True(t, ok)
	steadyAddr := steadySvc.listener.Addr().String()
	client := &http.Client{Timeout: 3 * time.Second}

	var (
		stop      atomic.Bool
		failures  int64
		latencies []time.Duration
		latMu     sync.Mutex
		wg        sync.WaitGroup
	)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				start := time.Now()
				resp, err := client.Get("http://" + steadyAddr + "/")
				latency := time.Since(start)
				if err != nil {
					atomic.AddInt64(&failures, 1)
					continue
				}
				if resp.StatusCode != http.StatusOK {
					atomic.AddInt64(&failures, 1)
				}
				_ = resp.Body.Close()
				latMu.Lock()
				latencies = append(latencies, latency)
				latMu.Unlock()
			}
		}()
	}

	// Let the load ramp up before the batch switch begins.
	time.Sleep(150 * time.Millisecond)

	// New backends for the five updated services.
	newBackends := make(map[string]*httptest.Server, updatedCount)
	for i := range updatedCount {
		name := fmt.Sprintf("svc-%d", i)
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("new-" + name))
		}))
		newBackends[name] = b
	}
	t.Cleanup(func() {
		for _, b := range newBackends {
			b.Close()
		}
	})

	switchStart := time.Now()
	for i := range updatedCount {
		name := fmt.Sprintf("svc-%d", i)
		newCfg := config.Service{
			Name:        name,
			BackendAddr: newBackends[name].Listener.Addr().String(),
			TLSMode:     config.TLSModeOff,
		}
		require.NoError(t, registry.UpdateService(name, newCfg))
	}
	switchElapsed := time.Since(switchStart)

	// Keep generating load briefly after the switch so the drain path is
	// exercised while clients remain connected.
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	assert.Less(t, switchElapsed, switchBudget,
		"batch update of %d services must converge within %s", updatedCount, switchBudget)
	assert.Equal(t, int64(0), atomic.LoadInt64(&failures),
		"untouched service must keep 100%% request success during the batch reload")

	// Every updated service now points at its new backend.
	for i := range updatedCount {
		name := fmt.Sprintf("svc-%d", i)
		svc, exists := registry.GetService(name)
		require.True(t, exists)
		assert.Equal(t, newBackends[name].Listener.Addr().String(), svc.Config.BackendAddr)
	}

	require.NotEmpty(t, latencies)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	assert.Less(t, p95, latencyBudget, "P95 latency of untouched service exceeded budget")

	// The registry table must match the configured service count exactly.
	assert.Equal(t, len(cfg.Services), registry.ServiceCount())
}

// TestShutdown_DrainsInflightRequestsToCompleteResponse verifies that requests
// already being handled when shutdown begins receive a complete response
// rather than a reset, as long as they finish inside the shutdown budget.
func TestShutdown_DrainsInflightRequestsToCompleteResponse(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("complete"))
	}))
	t.Cleanup(backend.Close)

	registry, _ := newPerfRegistry(t, map[string]*httptest.Server{"drain": backend})

	svc, ok := registry.GetService("drain")
	require.True(t, ok)
	addr := svc.listener.Addr().String()
	client := &http.Client{Timeout: 5 * time.Second}

	const inFlight = 20
	var wg sync.WaitGroup
	statuses := make([]int, inFlight)
	errs := make([]error, inFlight)
	for i := range inFlight {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := client.Get("http://" + addr + "/")
			if err != nil {
				errs[idx] = err
				return
			}
			defer resp.Body.Close()
			statuses[idx] = resp.StatusCode
		}(i)
	}

	// Give the requests time to enter the backend before shutting down.
	time.Sleep(50 * time.Millisecond)

	budget := 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	require.NoError(t, registry.Shutdown(ctx))

	wg.Wait()

	completed := 0
	for i := range inFlight {
		require.NoError(t, errs[i], "in-flight request must not be reset during graceful shutdown")
		if statuses[i] == http.StatusOK {
			completed++
		}
	}
	assert.Equal(t, inFlight, completed, "all in-budget requests should finish with a full response")
	assert.Equal(t, 0, registry.ServiceCount(), "no service entries remain after shutdown")
}
