// SPDX-FileCopyrightText: 2026 Paulo Almeida <almeidapaulopt@gmail.com>
// SPDX-License-Identifier: MIT

package proxymanager

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/almeidapaulopt/tsdproxy/internal/model"
	"github.com/almeidapaulopt/tsdproxy/internal/targetproviders"
)

// These tests pin the graceful-shutdown contract:
//
//  1. Teardown order: stop accepting new connections → drain established
//     ones → release listeners → release cert/domain resources (never the
//     other way around, or in-flight TLS handshakes fail).
//  2. Replacement: the old instance's teardown must not disturb the new
//     instance's listeners, DNS record or certificate, and must not block
//     the new instance from accepting connections.
//  3. Shutdown: all proxies finish teardown within a bounded time and
//     release their listeners so ports are immediately rebindable.
//  4. Status monotonicity: the externally visible status never regresses
//     to an earlier phase once teardown begins.
//  5. Scale: 200 proxies tearing down concurrently stay within the
//     P95 ≤ 3s / P99 ≤ 8s budget and goroutines return to baseline.

// -- order-recording test doubles ----------------------------------------------

type callOrder struct {
	mu    sync.Mutex
	calls []string
}

func (o *callOrder) record(name string) {
	o.mu.Lock()
	o.calls = append(o.calls, name)
	o.mu.Unlock()
}

func (o *callOrder) indexOf(name string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, c := range o.calls {
		if c == name {
			return i
		}
	}
	return -1
}

type orderDNSProvider struct {
	order *callOrder
}

func (p *orderDNSProvider) Name() string { return "order-dns" }
func (p *orderDNSProvider) CreateRecord(_ context.Context, _, _, _ string) error {
	return nil
}
func (p *orderDNSProvider) DeleteRecord(_ context.Context, _, _ string) error {
	p.order.record("dnsDelete")
	return nil
}
func (p *orderDNSProvider) ValidateRecord(_ context.Context, _, _, _ string) (bool, error) {
	return true, nil
}

type orderTLSProvider struct {
	order *callOrder
}

func (p *orderTLSProvider) Name() string { return "order-tls" }
func (p *orderTLSProvider) Provision(_ context.Context, _ string) error {
	return nil
}
func (p *orderTLSProvider) GetCertificate(_ context.Context, _ string) (tls.Certificate, error) {
	return tls.Certificate{}, nil
}
func (p *orderTLSProvider) Cleanup(_ context.Context, _ string) error {
	p.order.record("tlsCleanup")
	return nil
}

// -- 1. teardown order ----------------------------------------------------------

// TestTeardownProxy_ClosesListenersBeforeDomainCleanup proves that
// teardownProxy stops the proxy (listeners + provider) BEFORE releasing the
// TLS certificate and DNS record. Releasing domain resources first would
// make in-flight TLS handshakes fail against listeners that are still open.
func TestTeardownProxy_ClosesListenersBeforeDomainCleanup(t *testing.T) {
	pm := newConcurrentTestPM(t)
	order := &callOrder{}

	p := newPrebuiltProxy("orderproxy", "containerOrder")
	p.Config.Domain = "app.example.com"
	p.dnsProvider = &orderDNSProvider{order: order}
	p.tlsProvider = &orderTLSProvider{order: order}
	p.providerProxy.(*mockProxyInterface).closeFn = func() error {
		order.record("proxyClose")
		return nil
	}

	pm.teardownProxy(p)

	closed := order.indexOf("proxyClose")
	require.GreaterOrEqual(t, closed, 0, "provider proxy was never closed")
	require.Greater(t, order.indexOf("tlsCleanup"), closed,
		"TLS cert released before listeners/provider were closed — "+
			"in-flight handshakes would lose their certificate mid-handshake")
	require.Greater(t, order.indexOf("dnsDelete"), closed,
		"DNS record released before listeners/provider were closed")
	require.Equal(t, model.ProxyStatusStopped, p.GetStatus())
}

// TestClose_DrainsInFlightRequest proves that an in-flight proxied request
// completes naturally when the proxy closes, instead of being aborted by
// context cancellation before the drain.
func TestClose_DrainsInFlightRequest(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(backend.Close)

	pm := newConcurrentTestPM(t)
	targetURL, err := url.Parse(backend.URL)
	require.NoError(t, err)
	pc := model.PortConfig{ProxyProtocol: model.ProtoHTTP, ProxyPort: 8080}
	pc.AddTarget(targetURL)
	cfg := &model.Config{
		Hostname:           "draintest",
		TargetID:           "containerDrain",
		TargetProvider:     "mock",
		ProxyProvider:      "default",
		HealthCheckEnabled: false,
		Ports:              map[string]model.PortConfig{"1": pc},
	}
	p, err := pm.newProxy("draintest", cfg)
	require.NoError(t, err)
	require.NoError(t, p.Start())

	provider := pm.ProxyProviders["default"].(*mockProxyProvider)
	iface := provider.ifaces[len(provider.ifaces)-1]
	iface.listenersMu.Lock()
	require.Len(t, iface.listeners, 1)
	addr := iface.listeners[0].Addr().String()
	iface.listenersMu.Unlock()

	respCh := make(chan error, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/") //nolint:gosec // test-only local request
		if err != nil {
			respCh <- fmt.Errorf("in-flight request aborted: %w", err)
			return
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != http.StatusOK {
			respCh <- fmt.Errorf("expected 200 from drained request, got %d", resp.StatusCode)
			return
		}
		respCh <- nil
	}()

	// Let the request get in flight, then tear the proxy down.
	time.Sleep(100 * time.Millisecond)
	pm.teardownProxy(p)

	select {
	case err := <-respCh:
		require.NoError(t, err, "established connection must drain naturally, not be aborted")
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete within drain budget")
	}
}

// -- 2. replacement -------------------------------------------------------------

// TestReplacement_SkipsOldInstanceDomainCleanup proves that when a hostname
// is replaced, the old instance's teardown does NOT delete the DNS record or
// TLS cert — those now belong to the new instance.
func TestReplacement_SkipsOldInstanceDomainCleanup(t *testing.T) {
	pm := newConcurrentTestPM(t)

	dnsProv := &trackingDNSProvider{name: "tracking"}
	old := newPrebuiltProxyWithDNS("myapp", "containerA", "app.example.com", dnsProv)
	pm.Proxies["myapp"] = old
	pm.targetIndex["containerA"] = "myapp"

	pm.closeAndRemoveProxy("myapp", "default")
	pm.teardownWg.Wait()

	require.Equal(t, int64(0), dnsProv.deleteCount.Load(),
		"replaced instance's teardown deleted the DNS record owned by the replacement")
	require.Equal(t, int64(1), old.providerProxy.(*mockProxyInterface).closeCallCount.Load(),
		"old instance must still be closed (listeners released)")
}

// TestRemoveProxy_StillCleansUpDomain is the contrast case: a plain removal
// (container stopped, no replacement) MUST release domain resources.
func TestRemoveProxy_StillCleansUpDomain(t *testing.T) {
	pm := newConcurrentTestPM(t)

	dnsProv := &trackingDNSProvider{name: "tracking"}
	p := newPrebuiltProxyWithDNS("gone", "containerGone", "gone.example.com", dnsProv)
	pm.Proxies["gone"] = p
	pm.targetIndex["containerGone"] = "gone"

	pm.removeProxy("gone")

	require.Equal(t, int64(1), dnsProv.deleteCount.Load(),
		"plain removal must delete the DNS record")
}

// TestReplacement_DoesNotBlockNewInstance proves that a slow teardown of the
// old instance does not stall creation of its replacement: newProxy must
// return (with the new instance registered) well within 2 seconds even when
// the old instance's Close is still blocked.
func TestReplacement_DoesNotBlockNewInstance(t *testing.T) {
	pm := newConcurrentTestPM(t)

	oldClose := make(chan struct{})
	old := newPrebuiltProxy("myapp", "containerA")
	old.providerProxy.(*mockProxyInterface).closeFn = func() error {
		<-oldClose
		return nil
	}
	pm.Proxies["myapp"] = old
	pm.targetIndex["containerA"] = "myapp"

	cfg := newTestProxyConfig("myapp", "containerB")

	start := time.Now()
	p, err := pm.newProxy("myapp", cfg)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.Less(t, elapsed, 2*time.Second,
		"new instance creation blocked behind old instance teardown")

	current, ok := pm.GetProxy("myapp")
	require.True(t, ok, "new instance must be registered immediately")
	require.Equal(t, p, current)

	close(oldClose)
	pm.teardownWg.Wait()
	cleanupProxy(t, p)
}

// -- 3. shutdown ----------------------------------------------------------------

// TestStopAllProxies_ReleasesPortsWithinBudget starts 200 proxies with real
// listeners, shuts everything down, and verifies: completion within the 10s
// budget, all listeners released (ports immediately rebindable), and
// goroutines settling back to baseline.
func TestStopAllProxies_ReleasesPortsWithinBudget(t *testing.T) {
	// NOTE: not parallel — measures goroutine counts and wall-clock budget.
	pm := newConcurrentTestPM(t)

	const n = 200
	baseline := runtime.NumGoroutine()

	for i := range n {
		cfg := newTestProxyConfig(fmt.Sprintf("bulk-%d", i), fmt.Sprintf("container-%d", i))
		require.NoError(t, pm.restartProxyLocked(cfg.Hostname, cfg))
	}

	// Snapshot listener addresses before shutdown.
	provider := pm.ProxyProviders["default"].(*mockProxyProvider)
	var addrs []string
	provider.mu.Lock()
	for _, iface := range provider.ifaces {
		iface.listenersMu.Lock()
		for _, ln := range iface.listeners {
			addrs = append(addrs, ln.Addr().String())
		}
		iface.listenersMu.Unlock()
	}
	provider.mu.Unlock()
	require.Len(t, addrs, n, "each proxy should hold exactly one listener")

	start := time.Now()
	pm.StopAllProxies()
	elapsed := time.Since(start)

	require.Less(t, elapsed, stopAllTimeout,
		"StopAllProxies exceeded the %v shutdown budget", stopAllTimeout)
	require.Empty(t, pm.GetProxies(), "all proxies must be removed")

	// Ports must be rebindable immediately after shutdown.
	for _, addr := range addrs {
		ln, err := net.Listen("tcp", addr)
		require.NoError(t, err, "port %s still occupied after shutdown", addr)
		_ = ln.Close()
	}

	// Goroutines must settle back near baseline (a few stragglers are
	// allowed to wind down; poll briefly).
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+10
	}, 5*time.Second, 50*time.Millisecond,
		"goroutines did not return to baseline after shutdown")
}

// TestConcurrentTeardown_MeetsLatencyBudget tears down 200 proxies
// concurrently and asserts the per-proxy teardown latency budget:
// P95 ≤ 3s, P99 ≤ 8s.
func TestConcurrentTeardown_MeetsLatencyBudget(t *testing.T) {
	// NOTE: not parallel — measures latency percentiles.
	pm := newConcurrentTestPM(t)

	const n = 200
	for i := range n {
		cfg := newTestProxyConfig(fmt.Sprintf("lat-%d", i), fmt.Sprintf("container-%d", i))
		require.NoError(t, pm.restartProxyLocked(cfg.Hostname, cfg))
	}

	durations := make([]time.Duration, n)
	var wg sync.WaitGroup
	for i, cfg := range snapshotConfigs(pm) {
		wg.Add(1)
		go func(i int, hostname string) {
			defer wg.Done()
			start := time.Now()
			pm.removeProxy(hostname)
			durations[i] = time.Since(start)
		}(i, cfg)
	}
	wg.Wait()

	sort.Slice(durations, func(a, b int) bool { return durations[a] < durations[b] })
	p95 := durations[n*95/100-1]
	p99 := durations[n*99/100-1]
	t.Logf("teardown latency: P95=%v P99=%v max=%v", p95, p99, durations[n-1])
	require.LessOrEqual(t, p95, 3*time.Second, "P95 teardown latency exceeds 3s")
	require.LessOrEqual(t, p99, 8*time.Second, "P99 teardown latency exceeds 8s")
}

func snapshotConfigs(pm *ProxyManager) []string {
	pm.proxyMu.RLock()
	defer pm.proxyMu.RUnlock()
	names := make([]string, 0, len(pm.Proxies))
	for name := range pm.Proxies {
		names = append(names, name)
	}
	return names
}

// -- 4. status monotonicity -----------------------------------------------------

// TestSetStatus_NoRegressDuringTeardown proves that once a proxy enters
// Stopping, late provider events cannot regress its visible status to an
// earlier phase, and that Stopped is terminal.
func TestSetStatus_NoRegressDuringTeardown(t *testing.T) {
	t.Parallel()
	p := &Proxy{
		log:           zerolog.Nop(),
		Config:        &model.Config{Hostname: "mon"},
		status:        model.ProxyStatusStopping,
		statusHistory: make([]StatusTransition, 0, maxStatusHistory),
	}

	for _, s := range []model.ProxyStatus{
		model.ProxyStatusRunning,
		model.ProxyStatusAuthenticating,
		model.ProxyStatusStarting,
		model.ProxyStatusInitializing,
	} {
		p.setStatus(s)
		require.Equal(t, model.ProxyStatusStopping, p.GetStatus(),
			"status regressed from Stopping to %s", s)
	}

	p.setStatus(model.ProxyStatusStopped)
	require.Equal(t, model.ProxyStatusStopped, p.GetStatus())

	p.setStatus(model.ProxyStatusRunning)
	require.Equal(t, model.ProxyStatusStopped, p.GetStatus(),
		"Stopped must be terminal")
}

// -- 5. concurrent pause/restart/delete -----------------------------------------

// TestConcurrentPauseRestartStop_FinalStateConsistent hammers one proxy with
// concurrent pause, restart and delete operations. The final state must be
// unique and consistent: either the proxy is gone (deleted) or it is
// registered with a non-teardown status — never stuck mid-teardown, never
// both present and closed.
func TestConcurrentPauseRestartStop_FinalStateConsistent(t *testing.T) {
	pm := newConcurrentTestPM(t)

	cfg := newTestProxyConfig("churn", "containerChurn")
	require.NoError(t, pm.restartProxyLocked("churn", cfg))

	stopProvider := &mockTargetProvider{}
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(3)
		go func() {
			defer wg.Done()
			_ = pm.PauseProxy("churn")
		}()
		go func() {
			defer wg.Done()
			_ = pm.RestartProxy("churn")
		}()
		go func() {
			defer wg.Done()
			pm.HandleProxyEvent(targetproviders.TargetEvent{
				ID:             "containerChurn",
				Action:         targetproviders.ActionStopProxy,
				TargetProvider: stopProvider,
			})
		}()
	}
	wg.Wait()
	pm.teardownWg.Wait()

	p, ok := pm.GetProxy("churn")
	if !ok {
		// Deleted: must not resurface on a second read, and no proxy may
		// remain indexed under the target.
		_, stillThere := pm.GetProxy("churn")
		require.False(t, stillThere, "deleted proxy resurfaced")
		return
	}

	// Present: must be in a stable, servable-or-paused state — never stuck
	// in a teardown phase while still registered.
	status := p.GetStatus()
	require.NotEqual(t, model.ProxyStatusStopping, status,
		"registered proxy stuck in Stopping")
	require.NotEqual(t, model.ProxyStatusStopped, status,
		"registered proxy stuck in Stopped")

	pm.removeProxy("churn")
	pm.teardownWg.Wait()
}
