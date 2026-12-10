package join

import (
	"math"
	"runtime"
	"sort"
	"testing"
	"time"
)

// percentile returns the p-th percentile (0..100) of durations using the
// nearest-rank method: rank = ceil(p/100 * n), 1-based.
func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// TestStress50kLatencyAndCorrectness runs the acceptance stress shape: one
// partition, 50,000 user_events, ~50% of users profiled (hit rate ~50%).
// It measures the per-event Joiner.Apply latency (the event-processing hot
// path; durability is batched by Runtime and is not part of this unit) and
// asserts the spec budgets P95 <= 2ms and P99 <= 5ms plus exact join counts.
func TestStress50kLatencyAndCorrectness(t *testing.T) {
	if testing.Short() {
		t.Skip("stress test skipped in -short mode")
	}
	ds := NewSampleDataset(DefaultSampleConfig())
	if len(ds.Events) != 50_000 {
		t.Fatalf("dataset events=%d want 50000", len(ds.Events))
	}

	j := NewJoiner(ds.Plan)
	// Load the dimension topic first (state build, not measured).
	for i := range ds.Profiles {
		j.Apply(ds.Profiles[i])
	}
	runtime.GC()

	lat := make([]time.Duration, len(ds.Events))
	var results int
	startAll := time.Now()
	for i := range ds.Events {
		t0 := time.Now()
		res, _ := j.Apply(ds.Events[i])
		lat[i] = time.Since(t0)
		results += len(res)
	}
	wall := time.Since(startAll)

	p50 := percentile(lat, 50)
	p95 := percentile(lat, 95)
	p99 := percentile(lat, 99)
	p999 := percentile(lat, 99.9)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	max := lat[len(lat)-1]

	st := j.Stats()
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)

	t.Logf("STRESS 50k: results=%d (expected %d) wall=%v throughput=%.0f ev/s",
		results, ds.ExpectedResults, wall, float64(len(ds.Events))/wall.Seconds())
	t.Logf("LATENCY p50=%v p95=%v p99=%v p99.9=%v max=%v", p50, p95, p99, p999, max)
	t.Logf("STATE seen=%d buckets=%d L=%d R=%d | heapAlloc=%dMB sys=%dMB",
		st.SeenCoords, st.Buckets, st.LeftEntries, st.RightEntries,
		ms.HeapAlloc>>20, ms.Sys>>20)

	if results != ds.ExpectedResults {
		t.Fatalf("join results=%d want %d", results, ds.ExpectedResults)
	}
	if p95 > 2*time.Millisecond {
		t.Errorf("P95=%v exceeds 2ms budget", p95)
	}
	if p99 > 5*time.Millisecond {
		t.Errorf("P99=%v exceeds 5ms budget", p99)
	}
}

// BenchmarkJoinApplyMatched measures the steady-state cost of applying one
// event that hits a retained profile (the ~50% hit path).
func BenchmarkJoinApplyMatched(b *testing.B) {
	ds := NewSampleDataset(SampleConfig{Users: 1000, EventsPerUser: 1, ProfileRatio: 1.0, Seed: 1})
	j := NewJoiner(ds.Plan)
	for i := range ds.Profiles {
		j.Apply(ds.Profiles[i])
	}
	ev := ds.Events[0]
	// Use a fresh coordinate per iteration so dedup does not short-circuit.
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		ev.Offset = int64(n + 1_000_000)
		_, _ = j.Apply(ev)
	}
}

// BenchmarkJoinApplyUnmatched measures a miss (no profile for the key).
func BenchmarkJoinApplyUnmatched(b *testing.B) {
	ds := NewSampleDataset(SampleConfig{Users: 1000, EventsPerUser: 1, ProfileRatio: 0.0, Seed: 1})
	j := NewJoiner(ds.Plan)
	ev := ds.Events[0]
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		ev.Offset = int64(n + 1_000_000)
		_, _ = j.Apply(ev)
	}
}

func TestPercentileHelper(t *testing.T) {
	in := []time.Duration{
		time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond,
		4 * time.Millisecond, 5 * time.Millisecond,
	}
	if got := percentile(in, 95); got != 5*time.Millisecond {
		t.Fatalf("p95 nearest-rank = %v", got)
	}
	if got := percentile(in, 0); got != time.Millisecond {
		t.Fatalf("p0 = %v", got)
	}
}
