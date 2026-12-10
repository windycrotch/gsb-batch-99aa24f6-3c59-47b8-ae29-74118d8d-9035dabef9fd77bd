package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
)

// benchReport is the JSON artifact written by `acceptance bench`.
type benchReport struct {
	GeneratedAt        time.Time `json:"generated_at"`
	Events             int       `json:"events"`
	Users              int       `json:"users"`
	EventsPerUser      int       `json:"events_per_user"`
	ProfileRatio       float64   `json:"profile_ratio"`
	ExpectedResults    int       `json:"expected_results"`
	MeasuredResults    int       `json:"measured_results"`
	HitRate            float64   `json:"hit_rate"`
	LatencySamples     int       `json:"latency_samples"`
	P50Micros          float64   `json:"p50_us"`
	P95Micros          float64   `json:"p95_us"`
	P99Micros          float64   `json:"p99_us"`
	P999Micros         float64   `json:"p999_us"`
	MaxMicros          float64   `json:"max_us"`
	BudgetP95MS        float64   `json:"budget_p95_ms"`
	BudgetP99MS        float64   `json:"budget_p99_ms"`
	LatencyPass        bool      `json:"latency_pass"`
	EndToEndWallMS     float64   `json:"e2e_wall_ms"`
	EndToEndEventsS    float64   `json:"e2e_events_per_s"`
	WALCommits         int64     `json:"wal_commits"`
	MemoryJoinHeapMB   float64   `json:"memory_join_heap_mb"`
	MemoryLegacyHeapMB float64   `json:"memory_legacy_heap_mb"`
	MemoryRatio        float64   `json:"memory_ratio"`
	MemoryBudget       float64   `json:"memory_budget_ratio"`
	MemoryPass         bool      `json:"memory_pass"`
	RSSMB              float64   `json:"rss_mb"`
	OverallPass        bool      `json:"overall_pass"`
	ClockNote          string    `json:"clock_note,omitempty"`
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	events := fs.Int("events", 50_000, "number of input events on the single partition")
	users := fs.Int("users", 10_000, "distinct user ids")
	ratio := fs.Float64("ratio", 0.5, "fraction of users with a profile (hit rate)")
	reportPath := fs.String("report", filepath.Join("artifacts", "acceptance-bench.json"), "JSON report path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	epu := *events / *users
	if epu < 1 {
		epu = 1
	}
	cfg := join.SampleConfig{
		Users:         *users,
		EventsPerUser: epu,
		ProfileRatio:  *ratio,
		Seed:          20261210,
		BaseTime:      time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
	}
	ds := join.NewSampleDataset(cfg)
	if len(ds.Events) != *events {
		cfg.EventsPerUser = (*events + *users - 1) / *users
		ds = join.NewSampleDataset(cfg)
	}

	fmt.Printf("== KaflowSQL local join stress ==\n")
	fmt.Printf("events=%d users=%d events/user=%d profileRatio=%.2f profiles=%d expectedMatches=%d\n",
		len(ds.Events), cfg.Users, cfg.EventsPerUser, cfg.ProfileRatio, len(ds.Profiles), ds.ExpectedResults)

	// ---- Latency measurement of the event-processing hot path -----------
	j := join.NewJoiner(ds.Plan)
	for i := range ds.Profiles {
		j.Apply(ds.Profiles[i])
	}
	runtime.GC()

	samples := make([]int64, len(ds.Events))
	measured := 0
	for i := range ds.Events {
		t0 := nowNanos()
		res, _ := j.Apply(ds.Events[i])
		samples[i] = nowNanos() - t0
		measured += len(res)
	}
	sorted := append([]int64(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pct := func(p float64) int64 {
		rank := int(math.Ceil(p / 100 * float64(len(sorted))))
		if rank < 1 {
			rank = 1
		}
		if rank > len(sorted) {
			rank = len(sorted)
		}
		return sorted[rank-1]
	}
	p50, p95, p99, p999, max := pct(50), pct(95), pct(99), pct(99.9), sorted[len(sorted)-1]
	toMS := func(ns int64) float64 { return float64(ns) / 1_000_000 }
	fmt.Printf("event processing latency (high-res monotonic clock, per-event Apply):\n")
	fmt.Printf("  p50=%.3fms p95=%.3fms p99=%.3fms p99.9=%.3fms max=%.3fms\n",
		toMS(p50), toMS(p95), toMS(p99), toMS(p999), toMS(max))
	latencyPass := toMS(p95) <= 2.0 && toMS(p99) <= 5.0
	fmt.Printf("  budget P95<=2ms / P99<=5ms: %s\n", verdict(latencyPass))

	// Release the latency workload before the memory comparison.
	j = nil
	ds = nil
	runtime.GC()
	runtime.GC()

	// ---- Memory overhead vs a naive baseline store ----------------------
	joinDelta, legacyDelta := measureMemoryDeltas(cfg)
	joinMB := float64(joinDelta) / 1024 / 1024
	legacyMB := float64(legacyDelta) / 1024 / 1024
	ratioMem := float64(joinDelta) / float64(legacyDelta)
	memPass := ratioMem <= 1.20
	fmt.Printf("resident heap delta after GC (same 50k+ workload):\n")
	fmt.Printf("  join runtime=%.1fMB  naive baseline=%.1fMB  ratio=%.3f (budget <=1.20): %s\n",
		joinMB, legacyMB, ratioMem, verdict(memPass))
	rss := residentBytes()
	fmt.Printf("  process RSS=%.1fMB\n", float64(rss)/1024/1024)

	// ---- End-to-end protocol throughput (WAL + outbox + sink) -----------
	walDir, err := os.MkdirTemp("", "kaflow-bench-wal-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(walDir)
	walPath := filepath.Join(walDir, "join.wal")
	sink := join.NewMemorySink()
	rt, err := join.NewRuntime(join.Config{Plan: join.SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		return err
	}
	ctx := context.Background()
	ds2 := join.NewSampleDataset(cfg)
	for _, b := range chunkEvents(ds2.Profiles, 500) {
		if _, err := rt.ProcessBatch(ctx, b); err != nil {
			return err
		}
	}
	tStart := nowNanos()
	const batch = 256
	for i := 0; i < len(ds2.Events); i += batch {
		end := minInt(i+batch, len(ds2.Events))
		if _, err := rt.ProcessBatch(ctx, ds2.Events[i:end]); err != nil {
			return err
		}
	}
	e2eNs := nowNanos() - tStart
	e2eWallMS := float64(e2eNs) / 1e6
	evPerS := float64(len(ds2.Events)) / (float64(e2eNs) / 1e9)
	_, _, commits := rt.Stats()
	if err := rt.Close(); err != nil {
		return err
	}
	fmt.Printf("full protocol (Apply+WAL fsync+idempotent sink+ack, batches=%d):\n", (len(ds2.Events)+batch-1)/batch)
	fmt.Printf("  wall=%.1fms throughput=%.0f events/s sink outputs=%d (want %d)\n",
		e2eWallMS, evPerS, sink.Count(), ds2.ExpectedResults)
	if sink.Count() != ds2.ExpectedResults {
		return fmt.Errorf("e2e outputs=%d want %d", sink.Count(), ds2.ExpectedResults)
	}

	overall := latencyPass && memPass && measured == cfgExpected(cfg)
	rep := benchReport{
		GeneratedAt:        time.Now().UTC(),
		Events:             events2(cfg),
		Users:              cfg.Users,
		EventsPerUser:      cfg.EventsPerUser,
		ProfileRatio:       cfg.ProfileRatio,
		ExpectedResults:    cfgExpected(cfg),
		MeasuredResults:    measured,
		HitRate:            float64(measured) / float64(*events),
		LatencySamples:     len(samples),
		P50Micros:          float64(p50) / 1000,
		P95Micros:          float64(p95) / 1000,
		P99Micros:          float64(p99) / 1000,
		P999Micros:         float64(p999) / 1000,
		MaxMicros:          float64(max) / 1000,
		BudgetP95MS:        2,
		BudgetP99MS:        5,
		LatencyPass:        latencyPass,
		EndToEndWallMS:     e2eWallMS,
		EndToEndEventsS:    evPerS,
		WALCommits:         commits,
		MemoryJoinHeapMB:   joinMB,
		MemoryLegacyHeapMB: legacyMB,
		MemoryRatio:        ratioMem,
		MemoryBudget:       1.20,
		MemoryPass:         memPass,
		RSSMB:              float64(rss) / 1024 / 1024,
		OverallPass:        overall,
		ClockNote:          "latency sampled with QueryPerformanceCounter on Windows / monotonic clock elsewhere",
	}
	if dir := filepath.Dir(*reportPath); dir != "." && dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	if data, err := json.MarshalIndent(rep, "", "  "); err == nil {
		if werr := os.WriteFile(*reportPath, data, 0o644); werr != nil {
			fmt.Printf("warning: cannot write report %s: %v\n", *reportPath, werr)
		} else {
			fmt.Printf("report written: %s\n", *reportPath)
		}
	}
	fmt.Printf("\nOVERALL: %s\n", verdict(overall))
	if !overall {
		return fmt.Errorf("bench thresholds not met (latency=%v memory=%v correctness=%v)",
			latencyPass, memPass, measured == cfgExpected(cfg))
	}
	return nil
}

func events2(cfg join.SampleConfig) int {
	ds := join.NewSampleDataset(cfg)
	return len(ds.Events)
}

func cfgExpected(cfg join.SampleConfig) int {
	ds := join.NewSampleDataset(cfg)
	return ds.ExpectedResults
}

func verdict(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// measureMemoryDeltas builds the join workload and the naive legacy store in
// turn and returns each one's live-heap delta over a preceding GC baseline.
// Each measurement keeps its workload reachable across the measuring GC via
// runtime.KeepAlive; the join path drops the generator's source maps first
// because the Joiner owns cloned payload maps (mirroring the Kafka decoder
// pool release in production).
func measureMemoryDeltas(cfg join.SampleConfig) (joinDelta, legacyDelta int64) {
	joinDelta = measureJoinHeap(cfg)
	runtime.GC()
	runtime.GC()
	legacyDelta = measureLegacyHeap(cfg)
	return
}

func measureJoinHeap(cfg join.SampleConfig) int64 {
	runtime.GC()
	var b runtime.MemStats
	runtime.ReadMemStats(&b)

	ds := join.NewSampleDataset(cfg)
	j := join.NewJoiner(ds.Plan)
	for i := range ds.Profiles {
		j.Apply(ds.Profiles[i])
	}
	for i := range ds.Events {
		j.Apply(ds.Events[i])
	}
	// The joiner's entries own cloned payload maps; release the generator's
	// original maps just as the streaming source releases its decoded maps.
	ds = nil
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	runtime.KeepAlive(j)
	return int64(m.HeapAlloc) - int64(b.HeapAlloc)
}

// legacyRow mirrors the pre-fix engine's Row struct.
type legacyRow struct {
	Table        uint8
	Data         map[string]any
	DedupeKey    string
	PresenceMask uint64
	Tombstone    bool
}

// legacyEdgeEntry mirrors the pre-fix engine's EdgeEntry (left/right row id
// slices guarded by a RWMutex).
type legacyEdgeEntry struct {
	mu       sync.RWMutex
	leftIDs  []uint64
	rightIDs []uint64
}

type legacyEdgeShard struct {
	mu    sync.RWMutex
	table map[uint64]*legacyEdgeEntry
}

// legacyStoreHandle keeps the faithful baseline structures reachable.
type legacyStoreHandle struct {
	rows map[uint64]*legacyRow
	edge [256]legacyEdgeShard
}

func measureLegacyHeap(cfg join.SampleConfig) int64 {
	runtime.GC()
	var b runtime.MemStats
	runtime.ReadMemStats(&b)

	h := buildLegacyStore(cfg)
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	runtime.KeepAlive(h)
	return int64(m.HeapAlloc) - int64(b.HeapAlloc)
}

// buildLegacyStore reproduces the original engine's resident footprint for
// the same workload: a rowID -> Row map plus 256 sharded join-key maps of
// EdgeEntry{leftIDs,rightIDs}. The row payload maps are the generator's own
// maps (the old engine stored decoded maps zero-copy).
func buildLegacyStore(cfg join.SampleConfig) *legacyStoreHandle {
	ds := join.NewSampleDataset(cfg)
	h := &legacyStoreHandle{
		rows: make(map[uint64]*legacyRow, len(ds.Events)+len(ds.Profiles)),
	}
	for i := range h.edge {
		h.edge[i].table = make(map[uint64]*legacyEdgeEntry)
	}
	var nextID uint64

	// addSide indexes a record on the given clause side; the join key is the
	// user id (the old hashJoinKey over the equality columns).
	addSide := func(topic string, part int, off int64, data map[string]any, isLeft bool) {
		id := nextID
		nextID++
		h.rows[id] = &legacyRow{
			Table:        0,
			Data:         data,
			DedupeKey:    fmt.Sprintf("dedupe:%s-%d-%d", topic, part, off),
			PresenceMask: 0,
		}
		jk := fnvHash(keyOf(data))
		sh := &h.edge[jk&0xff]
		sh.mu.Lock()
		e := sh.table[jk]
		if e == nil {
			e = &legacyEdgeEntry{}
			sh.table[jk] = e
		}
		e.mu.Lock()
		if isLeft {
			e.leftIDs = append(e.leftIDs, id)
		} else {
			e.rightIDs = append(e.rightIDs, id)
		}
		e.mu.Unlock()
		sh.mu.Unlock()
	}
	// SamplePlan: user_events is LEFT, user_profiles is RIGHT.
	for i := range ds.Profiles {
		p := ds.Profiles[i]
		addSide(p.Topic, p.Partition, p.Offset, p.Data, false)
	}
	for i := range ds.Events {
		e := ds.Events[i]
		addSide(e.Topic, e.Partition, e.Offset, e.Data, true)
	}
	return h
}

func fnvHash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

func keyOf(data map[string]any) string {
	if v, ok := data["user_id"]; ok {
		return fmt.Sprint(v)
	}
	return ""
}
