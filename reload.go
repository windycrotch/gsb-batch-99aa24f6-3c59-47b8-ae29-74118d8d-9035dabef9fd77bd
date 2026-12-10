package warnlist

import (
	"context"
	"time"
)

// shutdownWaitBudget bounds how long Shutdown waits for the reload loop to
// exit. A refresh aborts as soon as its context is cancelled (HTTP request and
// line scan both observe it), so the wait normally returns immediately; the
// budget is only a safety net for a source operation that cannot be
// interrupted. The acceptance limit for background goroutines exiting is 3s.
const shutdownWaitBudget = 3 * time.Second

// newWarnlistPlugin wires the atomic snapshot coordinator around the initial
// (already complete and successfully built) snapshot. The background reload loop
// is launched separately by start, typically from the CoreDNS OnStartup hook.
func newWarnlistPlugin(options PluginOptions, initial *snapshot, labels []string) *WarnlistPlugin {
	ctx, cancel := context.WithCancel(context.Background())

	wp := &WarnlistPlugin{
		Options:      options,
		ctx:          ctx,
		cancel:       cancel,
		loopDone:     make(chan struct{}),
		shutdownDone: make(chan struct{}),
		configLabels: dedupeLabels(labels),
		reloadAt:     time.Now(),
	}

	if len(wp.configLabels) == 0 {
		// Fall back to the empty server label that metrics.WithServer returns
		// when the context carries no server (unit tests and embedded use).
		wp.configLabels = []string{""}
	}

	if initial != nil {
		initial.gen = 1
		wp.gen = 1
		wp.warnlist = initial.warnlist
		wp.current.Store(initial)
	}
	// The initial build succeeded (setup only constructs the plugin after a
	// successful build), so the last successful refresh time is now.
	wp.lastReloadTime = wp.reloadAt
	wp.lastOK.Store(true)

	empty := ""
	wp.lastServer.Store(&empty)

	return wp
}

// ensureRuntime lazily initialises the coordinator state for a plugin value
// that was constructed directly (for example with the legacy
// WarnlistPlugin{warnlist: ...} literal) and then driven through
// rebuildWarnlist. Plugins created with newWarnlistPlugin are already fully
// initialised and this is a no-op for them.
func (wp *WarnlistPlugin) ensureRuntime() {
	wp.initOnce.Do(func() {
		if wp.ctx != nil {
			return
		}

		ctx, cancel := context.WithCancel(context.Background())
		wp.ctx = ctx
		wp.cancel = cancel
		wp.loopDone = make(chan struct{})
		wp.shutdownDone = make(chan struct{})
		wp.reloadAt = time.Now()
		wp.lastOK.Store(true)

		if wp.current.Load() == nil && wp.warnlist != nil {
			snap := &snapshot{warnlist: wp.warnlist, size: wp.warnlist.Len(), gen: 1}
			wp.gen = 1
			wp.current.Store(snap)
		}

		labels := wp.configLabels
		if len(labels) == 0 && wp.serverName != "" {
			labels = []string{wp.serverName}
		}
		wp.configLabels = dedupeLabels(labels)
		if len(wp.configLabels) == 0 {
			wp.configLabels = []string{""}
		}

		empty := ""
		wp.lastServer.Store(&empty)
	})
}

// start publishes the initial metrics and launches the single reload loop owned
// by the plugin. It is safe to call more than once: only the first call starts
// the loop.
func (wp *WarnlistPlugin) start() {
	if !wp.started.CompareAndSwap(false, true) {
		return
	}
	wp.ensureRuntime()

	wp.stateMu.RLock()
	if !wp.closed {
		wp.emitState(wp.current.Load())
	}
	wp.stateMu.RUnlock()

	go wp.run()
}

// run is the only background goroutine owned by the plugin. Reloads run
// synchronously inside it, so refreshes never overlap and repeated failures
// cannot accumulate goroutines. It exits promptly when the shutdown context is
// cancelled, including while a refresh is in progress.
func (wp *WarnlistPlugin) run() {
	defer close(wp.loopDone)

	if wp.Options.ReloadPeriod <= 0 {
		<-wp.ctx.Done()
		return
	}

	ticker := time.NewTicker(wp.Options.ReloadPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-wp.ctx.Done():
			return
		case <-ticker.C:
			wp.refresh()
		}
	}
}

// refresh performs one full reload. A successful build is published atomically;
// any failure leaves the published snapshot untouched and only updates the
// failure accounting and the status/size metrics of the version in service.
func (wp *WarnlistPlugin) refresh() {
	wp.ensureRuntime()

	if wp.ctx.Err() != nil {
		// Shutting down: never start new work.
		return
	}

	snap, err := buildCacheFromSource(wp.ctx, wp.Options)
	if err != nil {
		if wp.ctx.Err() != nil {
			// Aborted by shutdown cancellation rather than a source failure:
			// must not increment the failure counter or write metrics.
			return
		}
		log.Errorf("error rebuilding warnlist: %v", err)
		wp.recordFailure()
		return
	}

	wp.publish(snap, time.Now())
}

// publish installs a freshly built, complete snapshot unless shutdown has
// already begun, in which case the result is dropped without any metric write
// or list replacement.
func (wp *WarnlistPlugin) publish(snap *snapshot, when time.Time) {
	if snap == nil {
		return
	}

	wp.stateMu.Lock()
	defer wp.stateMu.Unlock()

	if wp.closed {
		return
	}

	wp.gen++
	snap.gen = wp.gen

	// The atomic pointer is the single switch point observed by queries.
	wp.current.Store(snap)
	// Keep the legacy field consistent for code/tests that read it directly.
	wp.warnlist = snap.warnlist
	wp.lastReloadTime = when
	wp.reloadAt = when
	wp.lastOK.Store(true)

	wp.emitStateLocked(snap)
}

// recordFailure accounts for one failed refresh. The served list and its size
// are left exactly as they were, so the size gauge keeps describing the
// version queries actually see.
func (wp *WarnlistPlugin) recordFailure() {
	wp.stateMu.Lock()
	defer wp.stateMu.Unlock()

	if wp.closed {
		return
	}

	wp.lastOK.Store(false)
	for _, label := range wp.labelsLocked() {
		reloadsFailedCount.WithLabelValues(label).Inc()
	}
	if snap := wp.current.Load(); snap != nil {
		// Re-emit size (unchanged), the failure status (0) and the last
		// successful timestamp (unchanged) so all series agree with state.
		wp.emitStateLocked(snap)
	}
}

// recordQueryMetrics writes the per-query metrics. Holding stateMu (read) makes
// Shutdown wait for an in-progress write; the closed check then guarantees no
// write starts after shutdown has marked the plugin closed.
func (wp *WarnlistPlugin) recordQueryMetrics(server, requestor, domain string, checkDuration time.Duration, hit bool, snap *snapshot) {
	wp.stateMu.RLock()
	defer wp.stateMu.RUnlock()

	if wp.closed {
		return
	}

	warnlistCheckDuration.WithLabelValues(server).Observe(checkDuration.Seconds())
	if hit {
		warnlistCount.WithLabelValues(server, requestor, domain).Inc()
	}
	// The gauge for the exact label this query ran under must always match the
	// complete snapshot the query just looked up.
	if snap != nil {
		warnlistSize.WithLabelValues(server).Set(float64(snap.size))
	}
}

// observeServer remembers the server label carried by query contexts so that
// periodic reload bookkeeping reports on the same series as query metrics even
// when the Corefile-derived label could not be computed. The fast path is a
// single atomic pointer comparison; a metric re-emit happens only once per new
// label.
func (wp *WarnlistPlugin) observeServer(server string) {
	if last := wp.lastServer.Load(); last != nil && *last == server {
		return
	}
	serverCopy := server
	wp.lastServer.Store(&serverCopy)

	if _, loaded := wp.knownServers.LoadOrStore(server, struct{}{}); loaded {
		return
	}

	wp.stateMu.RLock()
	defer wp.stateMu.RUnlock()
	if wp.closed {
		return
	}
	if snap := wp.current.Load(); snap != nil {
		wp.emitStateLocked(snap)
	}
}

// emitState writes the size, last-success timestamp and last-reload status for
// every known server label. The caller holds stateMu in either mode; all
// shared scalar state read here is protected by that lock and gaugedGen is
// atomic.
func (wp *WarnlistPlugin) emitState(snap *snapshot) {
	wp.emitStateLocked(snap)
}

func (wp *WarnlistPlugin) emitStateLocked(snap *snapshot) {
	if snap == nil {
		return
	}

	successful := 0.0
	if wp.lastOK.Load() {
		successful = 1
	}
	lastSuccessUnix := float64(wp.reloadAt.Unix())

	for _, label := range wp.labelsLocked() {
		warnlistSize.WithLabelValues(label).Set(float64(snap.size))
		warnlistLastReloadSuccessTimestamp.WithLabelValues(label).Set(lastSuccessUnix)
		warnlistLastReloadSuccessful.WithLabelValues(label).Set(successful)
	}

	wp.gaugedGen.Store(snap.gen)
}

// labelsLocked returns the de-duplicated union of Corefile-derived labels and
// labels observed on the query path, with an empty-label fallback.
func (wp *WarnlistPlugin) labelsLocked() []string {
	out := make([]string, 0, len(wp.configLabels)+4)
	seen := make(map[string]struct{}, len(wp.configLabels)+4)

	add := func(label string) {
		if _, ok := seen[label]; ok {
			return
		}
		seen[label] = struct{}{}
		out = append(out, label)
	}

	for _, label := range wp.configLabels {
		add(label)
	}

	wp.knownServers.Range(func(key, _ any) bool {
		if label, ok := key.(string); ok {
			add(label)
		}
		return true
	})

	if len(out) == 0 {
		out = append(out, "")
	}
	return out
}

// Shutdown cancels any in-flight refresh, waits for the reload loop to exit,
// and prevents further snapshot replacements and metric writes. It is
// idempotent and safe to call concurrently from multiple goroutines.
func (wp *WarnlistPlugin) Shutdown() {
	wp.shutdownOnce.Do(func() {
		defer close(wp.shutdownDone)

		wp.ensureRuntime()

		// Mark closed under the same lock used by every metric/publish path:
		// the exclusive lock also drains writes already in progress.
		wp.stateMu.Lock()
		wp.closed = true
		wp.stateMu.Unlock()

		// Cancellation aborts an in-flight build (HTTP/scan) and makes the
		// loop's select return.
		wp.cancel()

		if wp.started.CompareAndSwap(false, true) {
			// The loop was never started, or Shutdown won the start race: no
			// goroutine will close loopDone, so close it here. A later start()
			// loses the CAS and does not launch a loop.
			close(wp.loopDone)
			return
		}

		select {
		case <-wp.loopDone:
		case <-time.After(shutdownWaitBudget):
			log.Warningf("warnlist reload loop did not stop within %s; continuing shutdown", shutdownWaitBudget)
		}
	})

	// Concurrent callers wait until the first Shutdown has fully completed.
	<-wp.shutdownDone
}

// ReloadTime returns the time of the most recent successful refresh. It is
// intended for diagnostics and tests; a failed refresh does not change it.
func (wp *WarnlistPlugin) ReloadTime() time.Time {
	wp.stateMu.RLock()
	defer wp.stateMu.RUnlock()
	return wp.lastReloadTime
}

// CurrentSize returns the size of the published snapshot. It is intended for
// diagnostics and tests.
func (wp *WarnlistPlugin) CurrentSize() int {
	if snap := wp.current.Load(); snap != nil {
		return snap.size
	}
	if wp.warnlist != nil {
		return wp.warnlist.Len()
	}
	return 0
}

func dedupeLabels(labels []string) []string {
	seen := make(map[string]struct{}, len(labels))
	out := make([]string, 0, len(labels))
	for _, label := range labels {
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		out = append(out, label)
	}
	return out
}
