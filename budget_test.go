package warnlist

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coredns/coredns/plugin/pkg/dnstest"
	"github.com/coredns/coredns/plugin/test"
	"github.com/miekg/dns"
)

// Acceptance budgets from the task statement, measured at 50k entries with 8
// concurrent query goroutines.
const (
	awBudgetListSize  = 50000
	awBudgetWorkers   = 8
	awBudgetP95Limit  = 200 * time.Microsecond
	awBudgetP99Limit  = 500 * time.Microsecond
	awBudgetRebuildLi = 2 * time.Second
	awBudgetWindow    = 1200 * time.Millisecond
)

// awPercentile returns the nearest-rank percentile of sorted-or-unsorted
// samples. The input is sorted in place.
func awPercentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	idx := int(float64(len(samples)-1) * p)
	return samples[idx]
}

// awWriteBudgetList writes count unique domains with the given prefix.
func awWriteBudgetList(t *testing.T, path, prefix string, count int) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer f.Close() //nolint:errcheck
	buf := make([]byte, 0, count*24)
	for i := 0; i < count; i++ {
		buf = fmt.Appendf(buf, "%s-%d.example.org.\n", prefix, i)
	}
	if _, err := f.Write(buf); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// TestQueryLatencyBudget50k8Workers runs 8 query goroutines against a 50k-entry
// list for a sustained window while full refreshes alternate the source between
// two disjoint versions. It asserts the acceptance P95/P99 budgets for the
// full ServeDNS call and zero query errors.
//
// The strict latency assertion is skipped under the race detector, whose
// per-operation instrumentation overhead is unrelated to the production budget;
// the race-enabled probe runs the concurrency/lifecycle tests repeatedly.
func TestQueryLatencyBudget50k8Workers(t *testing.T) {
	if awRaceEnabled {
		t.Skip("latency budget is asserted in non-race builds; race runs validate correctness")
	}
	if testing.Short() {
		t.Skip("latency budget test skipped in short mode")
	}

	dir := t.TempDir()
	pathA := filepath.Join(dir, "a.txt")
	pathB := filepath.Join(dir, "b.txt")
	awWriteBudgetList(t, pathA, "awbudget-a", awBudgetListSize)
	awWriteBudgetList(t, pathB, "awbudget-b", awBudgetListSize)

	opts := PluginOptions{
		DomainSource:     pathA,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
	}
	initial, err := buildCacheFromSource(t.Context(), opts)
	if err != nil {
		t.Fatalf("initial build: %v", err)
	}
	if initial.size != awBudgetListSize {
		t.Fatalf("initial size = %d, want %d", initial.size, awBudgetListSize)
	}

	wp := newWarnlistPlugin(opts, initial, nil)
	wp.Next = test.ErrorHandler()
	wp.start()
	t.Cleanup(wp.Shutdown)

	var stop atomic.Bool
	var queryErrors atomic.Int64
	samples := make([][]time.Duration, awBudgetWorkers)

	var wg sync.WaitGroup
	for worker := 0; worker < awBudgetWorkers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			own := make([]time.Duration, 0, 256*1024)
			r := new(dns.Msg)
			r.SetQuestion(fmt.Sprintf("awbudget-miss-%d.example.org.", worker), dns.TypeA)
			rec := dnstest.NewRecorder(&test.ResponseWriter{})

			// Warm up caches and the prometheus label series outside timing.
			for i := 0; i < 2000; i++ {
				if _, err := wp.ServeDNS(t.Context(), rec, r); err != nil {
					queryErrors.Add(1)
					return
				}
			}

			for !stop.Load() {
				start := time.Now()
				if _, err := wp.ServeDNS(t.Context(), rec, r); err != nil {
					queryErrors.Add(1)
					return
				}
				own = append(own, time.Since(start))
			}
			samples[worker] = own
		}(worker)
	}

	// Drive real full refreshes (parse + build + atomic publish) throughout
	// the measurement window.
	deadline := time.Now().Add(awBudgetWindow)
	round := 0
	for time.Now().Before(deadline) {
		if round%2 == 0 {
			wp.Options.DomainSource = pathA
		} else {
			wp.Options.DomainSource = pathB
		}
		wp.refresh()
		round++
		time.Sleep(40 * time.Millisecond)
	}

	stop.Store(true)
	wg.Wait()

	if got := queryErrors.Load(); got != 0 {
		t.Fatalf("query errors during sustained load: %d", got)
	}

	total := 0
	for _, s := range samples {
		total += len(s)
	}
	if total == 0 {
		t.Fatal("no latency samples collected")
	}
	all := make([]time.Duration, 0, total)
	for _, s := range samples {
		all = append(all, s...)
	}

	p50 := awPercentile(all, 0.50)
	p95 := awPercentile(all, 0.95)
	p99 := awPercentile(all, 0.99)
	max := all[len(all)-1]
	t.Logf("n=%d queries across %d workers, refreshes=%d: P50=%s P95=%s P99=%s max=%s",
		total, awBudgetWorkers, round, p50, p95, p99, max)

	if p95 > awBudgetP95Limit {
		t.Errorf("query P95 = %s exceeds budget %s", p95, awBudgetP95Limit)
	}
	if p99 > awBudgetP99Limit {
		t.Errorf("query P99 = %s exceeds budget %s", p99, awBudgetP99Limit)
	}
}

// TestRebuildDurationBudget50k measures full parse-and-build cycles at 50k
// entries and asserts each stays within the 2s refresh budget. Two cycles are
// measured so the assertion covers both a cold and a warmed allocator.
func TestRebuildDurationBudget50k(t *testing.T) {
	if testing.Short() {
		t.Skip("rebuild budget test skipped in short mode")
	}

	path := filepath.Join(t.TempDir(), "domains.txt")
	awWriteBudgetList(t, path, "awrebuild", awBudgetListSize)

	opts := PluginOptions{
		DomainSource:     path,
		DomainSourceType: DomainSourceTypeFile,
		FileFormat:       DomainFileFormatTextList,
		MatchSubdomains:  true,
	}

	for cycle := 0; cycle < 2; cycle++ {
		start := time.Now()
		snap, err := buildCacheFromSource(t.Context(), opts)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("rebuild cycle %d: %v", cycle, err)
		}
		if snap.size != awBudgetListSize {
			t.Fatalf("rebuild cycle %d built %d entries, want %d", cycle, snap.size, awBudgetListSize)
		}
		t.Logf("full rebuild cycle %d (50k entries, parse+build) took %s", cycle, elapsed)
		if elapsed > awBudgetRebuildLi {
			t.Errorf("full rebuild cycle %d took %s, budget %s", cycle, elapsed, awBudgetRebuildLi)
		}
	}
}
