package warnlist

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coredns/caddy"
	"github.com/coredns/coredns/core/dnsserver"
	"github.com/coredns/coredns/plugin/pkg/dnstest"
	"github.com/coredns/coredns/plugin/test"
	"github.com/miekg/dns"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// awLabel returns a unique Prometheus label value per test so gauge/counter
// assertions never read series left by another test in the same binary.
func awLabel(t *testing.T) string {
	t.Helper()
	return "aw-" + t.Name()
}

// awNewPlugin creates, starts and registers cleanup for a coordinator plugin
// backed by the given snapshot and server label.
func awNewPlugin(t *testing.T, opts PluginOptions, initial *snapshot, label string) *WarnlistPlugin {
	t.Helper()
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)
	return wp
}

// awServe runs one full plugin query with a fresh message and recorder.
func awServe(t *testing.T, wp *WarnlistPlugin, ctx context.Context, name string) error {
	t.Helper()
	r := new(dns.Msg)
	r.SetQuestion(name, dns.TypeA)
	rec := dnstest.NewRecorder(&test.ResponseWriter{})
	_, err := wp.ServeDNS(ctx, rec, r)
	return err
}

// awMapSnapshot builds a small exact-match (Go map) snapshot.
func awMapSnapshot(domains ...string) *snapshot {
	list := NewWarnlist()
	for _, d := range domains {
		list.Add(d)
	}
	if err := list.Close(); err != nil {
		panic(err)
	}
	return &snapshot{warnlist: list, size: list.Len()}
}

// awWriteTextFile writes one domain per line and returns the path.
func awWriteTextFile(t *testing.T, lines ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "domains.txt")
	body := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// awCountRunGoroutines counts live goroutines executing the plugin reload loop.
func awCountRunGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "coredns-warnlist-plugin.(*WarnlistPlugin).run")
}

// awWaitFor polls cond until it is true or the timeout elapses.
func awWaitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

// awBlockedServer is an HTTP source whose handler holds the request open until
// the request context is cancelled (or release is closed).
func awBlockedServer(t *testing.T) (*httptest.Server, <-chan struct{}, chan<- struct{}) {
	t.Helper()
	arrived := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(arrived) })
		select {
		case <-release:
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, "awblocked.example.org\n")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	return srv, arrived, release
}

// TestReloadAtomicSwapUnderConcurrentQueries verifies that 8 query goroutines
// running while the source alternates between two disjoint complete versions
// never observe a nil/partial snapshot and never receive a ServeDNS error.
func TestReloadAtomicSwapUnderConcurrentQueries(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "domains.txt")

	const n = 2000
	writeVersion := func(prefix string) {
		var b strings.Builder
		for i := 0; i < n; i++ {
			fmt.Fprintf(&b, "%s-%d.example.org.\n", prefix, i)
		}
		if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
			t.Fatalf("write version: %v", err)
		}
	}
	writeVersion("awold")

	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
	}
	initial, err := buildCacheFromSource(context.Background(), opts)
	if err != nil {
		t.Fatalf("initial build: %v", err)
	}

	label := awLabel(t)
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	var stop atomic.Bool
	var queryErrors, badSnapshots, partialVersions atomic.Int64
	var wg sync.WaitGroup

	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			r := new(dns.Msg)
			// Miss names: never in either version, so the worker does not emit
			// hit logs while spinning; snapshot completeness is checked directly.
			r.SetQuestion(fmt.Sprintf("awmiss-%d.example.org.", worker), dns.TypeA)
			rec := dnstest.NewRecorder(&test.ResponseWriter{})

			idx := worker
			for !stop.Load() {
				if _, err := wp.ServeDNS(context.TODO(), rec, r); err != nil {
					queryErrors.Add(1)
					return
				}

				snap := wp.current.Load()
				if snap == nil || snap.warnlist == nil || snap.size != n {
					badSnapshots.Add(1)
					return
				}

				// A complete version contains every sampled old name or none.
				hits := 0
				const sample = 32
				for j := 0; j < sample; j++ {
					name := fmt.Sprintf("awold-%d.example.org.", (idx*7+j)%n)
					if snap.warnlist.Contains(name) {
						hits++
					}
				}
				if hits != 0 && hits != sample {
					partialVersions.Add(1)
				}
				idx++
			}
		}(worker)
	}

	// Alternate the source between the two disjoint versions and force a full
	// rebuild + atomic publish each round.
	for round := 0; round < 10; round++ {
		if round%2 == 0 {
			writeVersion("awold")
		} else {
			writeVersion("awnew")
		}
		wp.refresh()

		snap := wp.current.Load()
		if snap.size != n {
			t.Errorf("round %d: published size = %d, want %d", round, snap.size, n)
		}
		wantOld := round%2 == 0
		if got := snap.warnlist.Contains("awold-0.example.org."); got != wantOld {
			t.Errorf("round %d: old-0 presence = %v, want %v", round, got, wantOld)
		}
		if got := snap.warnlist.Contains("awnew-0.example.org."); got != !wantOld {
			t.Errorf("round %d: new-0 presence = %v, want %v", round, got, !wantOld)
		}
	}

	time.Sleep(50 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	if got := queryErrors.Load(); got != 0 {
		t.Errorf("ServeDNS errors during concurrent refresh: %d", got)
	}
	if got := badSnapshots.Load(); got != 0 {
		t.Errorf("queries observed %d invalid snapshots", got)
	}
	if got := partialVersions.Load(); got != 0 {
		t.Errorf("queries observed %d partially built versions", got)
	}
}

// TestReloadFailureKeepsPreviousListAndMetricsConsistent covers A2/A8: a failed
// refresh increments the failure counter once, keeps serving the previous list,
// leaves the size gauge at the real size, sets the last-reload status to 0 and
// does not move the last-success timestamp; a later success restores status 1
// and advances the timestamp and size.
func TestReloadFailureKeepsPreviousListAndMetricsConsistent(t *testing.T) {
	path := awWriteTextFile(t, "awgood.example.org.", "awsub.awgood.example.org.")
	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
	}
	initial, err := buildCacheFromSource(context.Background(), opts)
	if err != nil {
		t.Fatalf("initial build: %v", err)
	}

	label := awLabel(t)
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	failures := reloadsFailedCount.WithLabelValues(label)
	failuresBefore := testutil.ToFloat64(failures)
	sizeGauge := warnlistSize.WithLabelValues(label)
	statusGauge := warnlistLastReloadSuccessful.WithLabelValues(label)
	tsGauge := warnlistLastReloadSuccessTimestamp.WithLabelValues(label)

	tsAtStart := testutil.ToFloat64(tsGauge)
	if tsAtStart <= 0 {
		t.Fatal("last-success timestamp gauge was not initialised")
	}
	if got := testutil.ToFloat64(statusGauge); got != 1 {
		t.Fatalf("initial last-reload status = %v, want 1", got)
	}
	if got := testutil.ToFloat64(sizeGauge); got != 2 {
		t.Fatalf("initial size gauge = %v, want 2", got)
	}

	// Remove the source: the next refresh must fail and retain the old list.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove source: %v", err)
	}
	wp.refresh()

	if got := testutil.ToFloat64(failures) - failuresBefore; got != 1 {
		t.Errorf("failure counter delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(sizeGauge); got != 2 {
		t.Errorf("size gauge after failure = %v, want 2", got)
	}
	if got := testutil.ToFloat64(statusGauge); got != 0 {
		t.Errorf("last-reload status after failure = %v, want 0", got)
	}
	if got := testutil.ToFloat64(tsGauge); got != tsAtStart {
		t.Errorf("last-success timestamp moved on failure: %v -> %v", tsAtStart, got)
	}
	if got := float64(wp.ReloadTime().Unix()); got != tsAtStart {
		t.Errorf("ReloadTime %d does not match timestamp gauge %v", wp.ReloadTime().Unix(), tsAtStart)
	}

	snap := wp.current.Load()
	if snap.size != 2 {
		t.Fatalf("published size after failure = %d, want 2", snap.size)
	}
	if !snap.warnlist.Contains("awgood.example.org.") {
		t.Error("previous exact domain no longer served after failure")
	}
	if !snap.warnlist.Contains("x.awsub.awgood.example.org.") {
		t.Error("previous subdomain match lost after failure")
	}

	// A query through the plugin must keep succeeding and must not perturb the
	// reload-labelled size series.
	if err := awServe(t, wp, context.TODO(), "awgood.example.org."); err != nil {
		t.Fatalf("ServeDNS after failed reload: %v", err)
	}
	if got := testutil.ToFloat64(sizeGauge); got != 2 {
		t.Errorf("reload label size gauge changed after query: %v, want 2", got)
	}

	// Restore the source with a larger list and wait across a one-second
	// boundary so the Unix timestamp is observably advanced.
	path = awWriteTextFile(t, "awgood.example.org.", "awsub.awgood.example.org.", "awnew.example.org.")
	opts.DomainSource = path
	wp.Options = opts
	time.Sleep(1100 * time.Millisecond)
	wp.refresh()

	if got := testutil.ToFloat64(failures) - failuresBefore; got != 1 {
		t.Errorf("successful recovery changed failure count: delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(sizeGauge); got != 3 {
		t.Errorf("size gauge after recovery = %v, want 3", got)
	}
	if got := testutil.ToFloat64(statusGauge); got != 1 {
		t.Errorf("last-reload status after recovery = %v, want 1", got)
	}
	if got := testutil.ToFloat64(tsGauge); got <= tsAtStart {
		t.Errorf("last-success timestamp did not advance after recovery: %v, want > %v", got, tsAtStart)
	}
	if wp.current.Load().size != 3 {
		t.Errorf("published size after recovery = %d, want 3", wp.current.Load().size)
	}
}

// TestReloadNon200IsFailureAndRecovers verifies the HTTP source contract:
// non-200 responses are failed refreshes that keep the old list, and a later
// 200 refresh switches in the new list.
func TestReloadNon200IsFailureAndRecovers(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		code := int(status.Load())
		w.WriteHeader(code)
		if code == http.StatusOK {
			_, _ = io.WriteString(w, "awhttp-a.example.org\nawejhttp-b.example.org\n")
		}
	}))
	t.Cleanup(server.Close)

	opts := PluginOptions{
		DomainSource:     server.URL,
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  false,
	}
	initial, err := buildCacheFromSource(context.Background(), opts)
	if err != nil {
		t.Fatalf("initial build from 200 source: %v", err)
	}

	label := awLabel(t)
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	failures := reloadsFailedCount.WithLabelValues(label)
	before := testutil.ToFloat64(failures)

	status.Store(http.StatusServiceUnavailable)
	wp.refresh()
	if got := testutil.ToFloat64(failures) - before; got != 1 {
		t.Errorf("failure delta after 503 = %v, want 1", got)
	}
	if snap := wp.current.Load(); snap.size != 2 {
		t.Errorf("list after non-200 has %d entries, want 2", snap.size)
	}
	if got := testutil.ToFloat64(warnlistLastReloadSuccessful.WithLabelValues(label)); got != 0 {
		t.Errorf("status gauge after non-200 = %v, want 0", got)
	}

	status.Store(http.StatusOK)
	wp.refresh()
	if got := testutil.ToFloat64(failures) - before; got != 1 {
		t.Errorf("recovery added failures: delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(warnlistLastReloadSuccessful.WithLabelValues(label)); got != 1 {
		t.Errorf("status gauge after 200 recovery = %v, want 1", got)
	}
	if snap := wp.current.Load(); snap.size != 2 {
		t.Errorf("list after recovery has %d entries, want 2", snap.size)
	}
}

// TestBuildFromUnreachableSourceFails is the direct source-level contract for
// an unreachable URL.
func TestBuildFromUnreachableSourceFails(t *testing.T) {
	_, err := buildCacheFromSource(context.Background(), PluginOptions{
		DomainSource:     "http://127.0.0.1:1/never",
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
	})
	if err == nil {
		t.Fatal("expected an error for an unreachable URL")
	}
}

// TestRepeatedFailuresDoNotCrashOrLeakGoroutines drives the loop with a very
// short period against an unreachable source and then shuts it down.
func TestRepeatedFailuresDoNotCrashOrLeakGoroutines(t *testing.T) {
	initial := awMapSnapshot("awstable.example.org.")
	label := awLabel(t)
	opts := PluginOptions{
		DomainSource:     "http://127.0.0.1:1/never",
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
		ReloadPeriod:     10 * time.Millisecond,
	}
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()

	failures := reloadsFailedCount.WithLabelValues(label)
	before := testutil.ToFloat64(failures)
	awWaitFor(t, 2*time.Second, func() bool {
		return testutil.ToFloat64(failures)-before >= 5
	}, "at least 5 repeated failures")

	shutdownStart := time.Now()
	wp.Shutdown()
	if elapsed := time.Since(shutdownStart); elapsed > 3*time.Second {
		t.Fatalf("Shutdown took %s, want <= 3s", elapsed)
	}
	if snap := wp.current.Load(); snap.size != 1 {
		t.Errorf("published list after repeated failures has %d entries, want 1", snap.size)
	}

	awWaitFor(t, 2*time.Second, func() bool { return awCountRunGoroutines() == 0 },
		"reload loop goroutine exited after Shutdown")
}

// TestShutdownWaitsForLoopInFlightRefresh is the production shutdown path:
// the loop itself is blocked inside a refresh against a hanging source when
// Shutdown is called; cancellation must abort the build and Shutdown must wait
// for the loop goroutine to exit within the 3s budget, counting no failure.
func TestShutdownWaitsForLoopInFlightRefresh(t *testing.T) {
	server, arrived, _ := awBlockedServer(t)

	initial := awMapSnapshot("awcancel.example.org.")
	label := awLabel(t)
	opts := PluginOptions{
		DomainSource:     server.URL,
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
		ReloadPeriod:     10 * time.Millisecond,
	}
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	failures := reloadsFailedCount.WithLabelValues(label)
	before := testutil.ToFloat64(failures)

	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("loop refresh never reached the hanging source")
	}

	start := time.Now()
	wp.Shutdown()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Shutdown waited %s for an in-flight refresh, budget 3s", elapsed)
	}

	awWaitFor(t, 2*time.Second, func() bool { return awCountRunGoroutines() == 0 },
		"reload loop goroutine exited")

	if got := testutil.ToFloat64(failures) - before; got != 0 {
		t.Errorf("cancelled refresh recorded %v failures, want 0", got)
	}
	if snap := wp.current.Load(); snap.size != 1 {
		t.Errorf("list changed during shutdown: size %d, want 1", snap.size)
	}

	// Metrics must be frozen after shutdown.
	size := testutil.ToFloat64(warnlistSize.WithLabelValues(label))
	time.Sleep(100 * time.Millisecond)
	if got := testutil.ToFloat64(warnlistSize.WithLabelValues(label)); got != size {
		t.Errorf("size gauge changed after shutdown: %v -> %v", size, got)
	}

	// The retained snapshot still serves queries without error and without
	// writing metrics after the closed gate.
	if err := awServe(t, wp, context.TODO(), "awcancel.example.org."); err != nil {
		t.Fatalf("ServeDNS after Shutdown: %v", err)
	}
}

// TestShutdownCancelsDirectRefresh confirms a refresh invoked outside the loop
// also aborts promptly when the plugin context is cancelled.
func TestShutdownCancelsDirectRefresh(t *testing.T) {
	server, arrived, _ := awBlockedServer(t)

	wp := newWarnlistPlugin(PluginOptions{
		DomainSource:     server.URL,
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
	}, awMapSnapshot("awdirect.example.org."), []string{awLabel(t)})
	wp.Next = test.ErrorHandler()

	done := make(chan struct{})
	go func() {
		defer close(done)
		wp.refresh()
	}()

	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("direct refresh never reached the source")
	}

	start := time.Now()
	wp.Shutdown()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Shutdown took %s, want <= 3s", elapsed)
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight direct refresh did not exit after cancellation")
	}
}

// TestShutdownIsIdempotentAndConcurrent verifies repeated and concurrent
// Shutdown calls return without panicking or blocking.
func TestShutdownIsIdempotentAndConcurrent(t *testing.T) {
	wp := awNewPlugin(t, PluginOptions{}, awMapSnapshot("awidempotent.example.org."), awLabel(t))

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wp.Shutdown()
		}()
	}
	wg.Wait()

	done := make(chan struct{})
	go func() {
		defer close(done)
		wp.Shutdown()
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a repeated Shutdown blocked")
	}
}

// TestRepeatedStartShutdownCyclesDoNotLeakLoop verifies every start/stop cycle
// leaves no reload loop goroutine behind.
func TestRepeatedStartShutdownCyclesDoNotLeakLoop(t *testing.T) {
	path := awWriteTextFile(t, "awcycle.example.org.\n")
	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
		ReloadPeriod:     5 * time.Millisecond,
	}

	for cycle := 0; cycle < 20; cycle++ {
		initial, err := buildCacheFromSource(context.Background(), opts)
		if err != nil {
			t.Fatalf("cycle %d initial build: %v", cycle, err)
		}
		wp := newWarnlistPlugin(opts, initial, []string{"aw-cycle"})
		wp.Next = test.ErrorHandler()
		wp.start()
		time.Sleep(15 * time.Millisecond)
		wp.Shutdown()

		awWaitFor(t, time.Second, func() bool { return awCountRunGoroutines() == 0 },
			fmt.Sprintf("cycle %d leaked the run goroutine", cycle))
	}
}

// TestCancelBuildContextStopsScan verifies buildCacheFromSource honours a
// cancelled/deadline context while reading a slow source.
func TestCancelBuildContextStopsScan(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err := buildCacheFromSource(ctx, PluginOptions{
		DomainSource:     server.URL,
		DomainSourceType: DomainSourceTypeURL,
		FileFormat:       DomainFileFormatTextList,
	})
	if err == nil {
		t.Fatal("expected build to fail after context deadline")
	}
}

// TestSetupRegistersPluginAndRejectsBadSource exercises the setup entry point
// used by CoreDNS configuration parsing.
func TestSetupRegistersPluginAndRejectsBadSource(t *testing.T) {
	path := awWriteTextFile(t, "# comment\nawsetup.example.org\nawsetup.net.\n")

	corefile := fmt.Sprintf("warnlist {\n file %s text\n reload 1h\n}", path)
	c := caddy.NewTestController("dns", corefile)
	if err := setup(c); err != nil {
		t.Fatalf("setup with valid source: %v", err)
	}
	if n := len(dnsserver.GetConfig(c).Plugin); n != 1 {
		t.Fatalf("expected the plugin registered once, found %d", n)
	}

	bad := caddy.NewTestController("dns", "warnlist {\n url http://127.0.0.1:1/never text\n}")
	if err := setup(bad); err == nil {
		t.Fatal("expected setup to fail for an unreachable URL")
	}

	missing := filepath.Join(t.TempDir(), "missing.txt")
	mc := caddy.NewTestController("dns", fmt.Sprintf("warnlist {\n file %s text\n}", missing))
	if err := setup(mc); err == nil {
		t.Fatal("expected setup to fail for a missing file")
	}
}

// TestQueryServerLabelAlignsWithReloadMetrics proves the server label carried
// by the query context (the CoreDNS listener address) is the same series the
// reload bookkeeping reports on, so hits, size and refresh state stay aligned.
func TestQueryServerLabelAlignsWithReloadMetrics(t *testing.T) {
	path := awWriteTextFile(t, "awlabel.example.org.\n")
	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  false,
	}
	initial, err := buildCacheFromSource(context.Background(), opts)
	if err != nil {
		t.Fatalf("initial build: %v", err)
	}

	label := "dns://aw-label-test:53"
	wp := newWarnlistPlugin(opts, initial, []string{label})
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	ctx := context.WithValue(context.Background(), dnsserver.Key{}, &dnsserver.Server{Addr: label})

	hitCounter := warnlistCount.WithLabelValues(label, "10.240.0.1", "awlabel.example.org.")
	before := testutil.ToFloat64(hitCounter)
	if err := awServe(t, wp, ctx, "awlabel.example.org."); err != nil {
		t.Fatalf("ServeDNS: %v", err)
	}
	if got := testutil.ToFloat64(hitCounter) - before; got != 1 {
		t.Errorf("hit counter on the server label delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(warnlistSize.WithLabelValues(label)); got != 1 {
		t.Errorf("size gauge on server label = %v, want 1", got)
	}
	if got := testutil.ToFloat64(warnlistLastReloadSuccessful.WithLabelValues(label)); got != 1 {
		t.Errorf("status gauge on server label = %v, want 1", got)
	}

	// A failed reload must account on the exact same server label.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove source: %v", err)
	}
	failures := reloadsFailedCount.WithLabelValues(label)
	fBefore := testutil.ToFloat64(failures)
	wp.refresh()
	if got := testutil.ToFloat64(failures) - fBefore; got != 1 {
		t.Errorf("failure counter on server label delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(warnlistSize.WithLabelValues(label)); got != 1 {
		t.Errorf("size gauge on server label after failure = %v, want 1", got)
	}
	if got := testutil.ToFloat64(warnlistLastReloadSuccessful.WithLabelValues(label)); got != 0 {
		t.Errorf("status gauge on server label after failure = %v, want 0", got)
	}
}
