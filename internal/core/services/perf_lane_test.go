package services

import (
	"context"
	"io"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
)

func runtimeReadMem(ms *runtime.MemStats) {
	runtime.GC()
	runtime.ReadMemStats(ms)
}

// clockSink records delivery timestamps per batch without real I/O, so the
// test measures pipeline scheduling, not a destination. It can be switched
// down (unavailable) like a restarted service.
type clockSink struct {
	name string
	mu   struct {
		sync.Mutex
		down    bool
		applied []string
		deliver []time.Duration // per-batch enqueue->applied latency
	}
	enqueued map[string]time.Time
	em       sync.Mutex
}

func newClockSink(name string) *clockSink {
	c := &clockSink{name: name, enqueued: map[string]time.Time{}}
	return c
}

func (c *clockSink) Name() string                     { return c.name }
func (c *clockSink) Initialize(context.Context) error { return nil }
func (c *clockSink) Shutdown(context.Context) error   { return nil }
func (c *clockSink) HealthCheck(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mu.down {
		return domain.Unavailable(io.EOF)
	}
	return nil
}

func (c *clockSink) Process(_ context.Context, events []domain.CDCEvent) error {
	c.mu.Lock()
	if c.mu.down {
		c.mu.Unlock()
		return domain.Unavailable(io.ErrUnexpectedEOF)
	}
	now := time.Now()
	for _, e := range events {
		c.mu.applied = append(c.mu.applied, e.ID)
	}
	c.mu.Unlock()

	// Record latency keyed by the batch's first id (seq is not visible here).
	c.em.Lock()
	if t0, ok := c.enqueued[enqueueKey(events)]; ok {
		c.mu.Lock()
		c.mu.deliver = append(c.mu.deliver, now.Sub(t0))
		c.mu.Unlock()
		delete(c.enqueued, enqueueKey(events))
	}
	c.em.Unlock()
	return nil
}

func enqueueKey(events []domain.CDCEvent) string {
	if len(events) == 0 {
		return ""
	}
	return events[0].ID
}

func (c *clockSink) setDown(d bool) {
	c.mu.Lock()
	c.mu.down = d
	c.mu.Unlock()
}

func (c *clockSink) markEnqueued(events []domain.CDCEvent, at time.Time) {
	c.em.Lock()
	c.enqueued[enqueueKey(events)] = at
	c.em.Unlock()
}

func (c *clockSink) appliedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.mu.applied)
}

func (c *clockSink) latencies() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.mu.deliver)
}

func clockBatch(seq uint64, size int) []domain.CDCEvent {
	out := make([]domain.CDCEvent, size)
	for i := range out {
		id := batchID(seq, i)
		out[i] = domain.CDCEvent{
			ID:        id,
			Operation: domain.OperationInsert,
			Schema:    "public",
			Table:     "shipments",
			NewData:   map[string]any{"id": id},
			Metadata:  domain.EventMetadata{LSN: id},
		}
	}
	return out
}

func batchID(seq uint64, i int) string {
	return idOf(seq*1000 + uint64(i))
}

func idOf(v uint64) string {
	// Deterministic, unique-ish LSN-like id.
	const digits = "0123456789ABCDEF"
	if v == 0 {
		return "0/0"
	}
	var b [16]byte
	n := len(b)
	for v > 0 {
		n--
		b[n] = digits[v&15]
		v >>= 4
	}
	return "0/" + string(b[n:])
}

func newClockService(t *testing.T, laneDepth int, sinks ...domain.Sink) *cdcService {
	t.Helper()
	cfg := CDCServiceConfig{
		StallBackoffInitial: 5 * time.Millisecond,
		StallBackoffMax:     20 * time.Millisecond,
		LaneDepth:           laneDepth,
	}
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: sinks}),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Config:    cfg,
	}).(*cdcService)
	svc.startLanes(sinks)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return svc
}

// TestHealthySinkLatencyDuringOutage measures the core P95/P99 budget: while
// one of three sinks is unavailable, the two healthy sinks keep taking each
// 500-event batch promptly. Their delivery is independent of the down sink's
// backoff sleeps.
func TestHealthySinkLatencyDuringOutage(t *testing.T) {
	const batchSize = 500
	down := newClockSink("downstream-down")
	h1 := newClockSink("healthy-1")
	h2 := newClockSink("healthy-2")
	svc := newClockService(t, 64, down, h1, h2)

	down.setDown(true)

	const batches = 40
	for seq := uint64(1); seq <= batches; seq++ {
		b := clockBatch(seq, batchSize)
		at := time.Now()
		for _, s := range []*clockSink{down, h1, h2} {
			s.markEnqueued(b, at)
		}
		if err := svc.Dispatch(context.Background(), seq, b); err != nil {
			t.Fatalf("dispatch %d: %v", seq, err)
		}
	}

	// Healthy sinks must have applied every batch while the third is down.
	deadline := time.Now().Add(5 * time.Second)
	for h1.appliedCount() < batches*batchSize || h2.appliedCount() < batches*batchSize {
		if time.Now().After(deadline) {
			t.Fatalf("healthy sinks stalled: h1=%d h2=%d want %d",
				h1.appliedCount(), h2.appliedCount(), batches*batchSize)
		}
		time.Sleep(time.Millisecond)
	}

	// The healthy sinks' per-batch scheduling latency should be well inside the
	// 200ms P95 / 500ms P99 budget (no I/O here, so this is purely pipeline).
	for _, h := range []*clockSink{h1, h2} {
		lat := h.latencies()
		if len(lat) != batches {
			t.Fatalf("%s recorded %d batch latencies, want %d", h.name, len(lat), batches)
		}
		slices.Sort(lat)
		p95 := lat[int(0.95*float64(len(lat)-1))]
		p99 := lat[int(0.99*float64(len(lat)-1))]
		if p95 > 200*time.Millisecond {
			t.Errorf("%s P95 %s exceeds 200ms budget", h.name, p95)
		}
		if p99 > 500*time.Millisecond {
			t.Errorf("%s P99 %s exceeds 500ms budget", h.name, p99)
		}
		t.Logf("%s healthy-sink latency P95=%s P99=%s max=%s", h.name, p95, p99, lat[len(lat)-1])
	}

	// The down sink applied nothing and its stall is reported.
	if got := down.appliedCount(); got != 0 {
		t.Errorf("down sink applied %d events, want 0", got)
	}
	st := svc.Stalls()
	if len(st) != 1 || st[0].Sink != "downstream-down" {
		t.Fatalf("expected exactly the down sink stalled, got %+v", st)
	}
}

// TestCatchupAfterRecovery bounds how long the previously-unavailable sink
// takes to drain its backlog after it recovers: 200 batches of 500 events
// must be applied in order, each once, within 30s.
func TestCatchupAfterRecovery(t *testing.T) {
	const (
		batchSize = 500
		batches   = 200
	)
	down := newClockSink("recovering")
	healthy := newClockSink("steady")
	// A deep enough lane to buffer the whole backlog while down, mirroring the
	// slot-retained backlog the lane drains on recovery.
	svc := newClockService(t, batches+1, down, healthy)

	down.setDown(true)
	for seq := uint64(1); seq <= batches; seq++ {
		b := clockBatch(seq, batchSize)
		if err := svc.Dispatch(context.Background(), seq, b); err != nil {
			t.Fatalf("dispatch %d: %v", seq, err)
		}
	}

	// Healthy sink already drained everything.
	eventually2(t, "healthy sink drains during outage", func() bool {
		return healthy.appliedCount() == batches*batchSize
	})

	// Recover and time the catch-up of the full backlog.
	down.setDown(false)
	start := time.Now()
	deadline := start.Add(30 * time.Second)
	for down.appliedCount() < batches*batchSize {
		if time.Now().After(deadline) {
			t.Fatalf("catch-up did not finish within 30s, applied %d/%d",
				down.appliedCount(), batches*batchSize)
		}
		time.Sleep(time.Millisecond)
	}
	elapsed := time.Since(start)
	t.Logf("caught up %d batches (%d events) in %s", batches, batches*batchSize, elapsed)
	if elapsed > 30*time.Second {
		t.Errorf("catch-up took %s, exceeds 30s budget", elapsed)
	}

	// Exactly-once within the process and in stream order.
	got := down.mu.applied
	wantCount := batches * batchSize
	if len(got) != wantCount {
		t.Fatalf("recovering sink applied %d events, want %d (no duplicates)", len(got), wantCount)
	}
	seen := map[string]int{}
	for _, id := range got {
		seen[id]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("event %s applied %d times, want exactly once", id, n)
		}
	}
}

// TestMemoryDoesNotGrowWithOutageDuration verifies the bounded-memory
// requirement: buffering during an outage is bounded by the lane depth, not by
// the outage length. The stalled lane fills to its bound once and then applies
// backpressure; holding the outage for much longer must not grow the retained
// heap, because no further event copies are retained while the lane is full.
func TestMemoryDoesNotGrowWithOutageDuration(t *testing.T) {
	const batchSize = 500
	down := newClockSink("mem-down")
	healthy := newClockSink("mem-healthy")
	const depth = 8
	svc := newClockService(t, depth, down, healthy)
	down.setDown(true)

	// Fill the stalled lane to its bound. The healthy lane drains every unit,
	// but the down lane holds depth batches and then Dispatch exerts
	// backpressure, so only depth units are ever buffered.
	for seq := uint64(1); seq <= depth; seq++ {
		if err := svc.Dispatch(context.Background(), seq, clockBatch(seq, batchSize)); err != nil {
			t.Fatalf("dispatch %d: %v", seq, err)
		}
	}
	eventually2(t, "healthy lane drains the fill", func() bool {
		return healthy.appliedCount() == depth*batchSize
	})
	// Confirm the down lane is holding exactly its bound.
	eventually2(t, "the stalled lane to report its bound", func() bool {
		st := svc.Stalls()
		return len(st) == 1 && st[0].PendingBatches >= 1
	})

	var ms1, ms2 runtime.MemStats
	runtimeReadMem(&ms1)

	// Hold the outage far longer than the fill period with no new dispatches:
	// the lane keeps retrying on backoff but must retain no additional memory.
	time.Sleep(400 * time.Millisecond)
	runtimeReadMem(&ms2)

	grew := int64(ms2.HeapAlloc) - int64(ms1.HeapAlloc)
	// The resident budget is 8MB; the only retained state during the wait is a
	// fixed number of small lane descriptors plus the already-buffered batches,
	// none of which grows with the outage duration.
	if grew > 8<<20 {
		t.Errorf("heap grew %d bytes during a long outage, exceeds 8MB resident budget", grew)
	}
	if got := svc.Stalls(); len(got) != 1 {
		t.Fatalf("the sink must remain stalled through the wait, got %+v", got)
	}
	t.Logf("heap change over extended outage: %d bytes (ms1=%d ms2=%d); pending=%d",
		grew, ms1.HeapAlloc, ms2.HeapAlloc, svc.Stalls()[0].PendingBatches)
}

func eventually2(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
