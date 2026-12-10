package join

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// smallDataset builds a compact but multi-user workload for lifecycle tests.
func smallDataset(t *testing.T) *Dataset {
	t.Helper()
	ds := NewSampleDataset(SampleConfig{
		Users:         300,
		EventsPerUser: 4,
		ProfileRatio:  0.5,
		Seed:          42,
		BaseTime:      time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
	})
	if ds.ExpectedResults == 0 {
		t.Fatal("sample dataset produced no expected results")
	}
	return ds
}

// processInBatches drives rt.ProcessBatch over events in batches of size.
func processInBatches(t *testing.T, ctx context.Context, rt *Runtime, events []Event, size int) {
	t.Helper()
	for i := 0; i < len(events); i += size {
		end := i + size
		if end > len(events) {
			end = len(events)
		}
		if _, err := rt.ProcessBatch(ctx, events[i:end]); err != nil {
			t.Fatalf("ProcessBatch[%d:%d]: %v", i, end, err)
		}
	}
}

// TestCrashRestartCompletesExactlyOnce is the core acceptance scenario:
//
//	phase 1 processes part of both topics, then the process is hard-killed
//	(dropped Runtime, no Close — the WAL is the only durable state);
//	phase 2 opens a fresh Runtime over the same WAL directory, replays join
//	state/checkpoints/outbox, processes the tails and re-delivers some
//	committed coordinates.
//
// The shared MemorySink stands in for the downstream topic that survives the
// restart. Every expected pair must appear exactly once at the sink and the
// runtime must attempt exactly one publish per logical result.
func TestCrashRestartCompletesExactlyOnce(t *testing.T) {
	ds := smallDataset(t)
	walPath := filepath.Join(t.TempDir(), "state", "join.wal")
	sink := NewMemorySink() // shared downstream across the "restart"

	ctx := context.Background()

	// ---- Phase 1: half of profiles and half of events --------------------
	rt1, err := NewRuntime(Config{Plan: ds.Plan, WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatalf("rt1: %v", err)
	}
	rt1.MarkHealthy()

	pMid := len(ds.Profiles) / 2
	eMid := len(ds.Events) / 2
	processInBatches(t, ctx, rt1, ds.Profiles[:pMid], 32)
	processInBatches(t, ctx, rt1, ds.Events[:eMid], 64)

	phase1Outputs := sink.Count()
	t.Logf("phase1: profiles=%d events=%d outputs=%d checkpoint=%d",
		pMid, eMid, phase1Outputs, mustCheckpoint(t, rt1, SampleEventsTopic, 0))

	// Simulate SIGKILL: no Close, no drain; rt1 becomes garbage. The WAL
	// frames for every successful batch were fsynced.
	rt1 = nil

	// ---- Phase 2: reopen from the same durable directory ----------------
	rt2, err := NewRuntime(Config{Plan: ds.Plan, WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatalf("rt2 recovery: %v", err)
	}
	defer rt2.Close()
	if err := rt2.FlushPending(ctx); err != nil {
		t.Fatalf("recover pending: %v", err)
	}
	if pending := rt2.PendingCount(); pending != 0 {
		t.Fatalf("after replay+flush pending=%d want 0 (all phase1 batches acked)", pending)
	}

	// Checkpoint must resume at the last durable event offset.
	cp, ok := rt2.Checkpoint(SampleEventsTopic, 0)
	if !ok || cp != ds.Events[eMid-1].Offset {
		t.Fatalf("recovered event checkpoint ok=%v cp=%d want %d", ok, cp, ds.Events[eMid-1].Offset)
	}
	// Join state was rebuilt: all phase-1 coordinates are known.
	st := rt2.Joiner().Stats()
	if st.SeenCoords < eMid+pMid {
		t.Fatalf("rebuilt seen coords=%d want >= %d", st.SeenCoords, eMid+pMid)
	}

	// Re-deliver a slice of already-committed records (Kafka at-least-once /
	// rebalance replay) — duplicates must be absorbed by coordinate dedup.
	dupBefore := sink.Attempts()
	processInBatches(t, ctx, rt2, ds.Events[:minInt(200, eMid)], 50)
	processInBatches(t, ctx, rt2, ds.Profiles[:minInt(20, pMid)], 10)
	if got := sink.Attempts() - dupBefore; got != 0 {
		t.Fatalf("re-delivery of committed coords caused %d extra publish attempts", got)
	}

	// Process the tails. Pairs crossing the crash boundary (event in phase 1
	// + profile in phase 2, or profile in phase 1 + event in phase 2) must
	// complete from recovered state.
	processInBatches(t, ctx, rt2, ds.Profiles[pMid:], 32)
	processInBatches(t, ctx, rt2, ds.Events[eMid:], 64)

	// ---- Assertions -------------------------------------------------------
	if got := sink.Count(); got != ds.ExpectedResults {
		t.Fatalf("distinct outputs=%d want %d (hit rate dataset)", got, ds.ExpectedResults)
	}
	if got := sink.Attempts(); got != int64(ds.ExpectedResults) {
		t.Fatalf("total publish attempts=%d want %d (no duplicate wire delivery)", got, ds.ExpectedResults)
	}
	ids := sink.IDs()
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			t.Fatalf("sink recorded duplicate result id %s", id)
		}
		seen[id] = struct{}{}
	}

	// Every profiled user's all events must be present (spot-check via keys).
	byKey := map[string]int{}
	for _, r := range sink.Snapshot() {
		byKey[r.Key]++
	}
	for uid := range ds.ProfiledUsers {
		if byKey[uid] != ds.Config.EventsPerUser {
			t.Errorf("user %s produced %d outputs want %d", uid, byKey[uid], ds.Config.EventsPerUser)
		}
	}
	t.Logf("crash-restart OK: %d distinct results, %d attempts across 2 process lives",
		sink.Count(), sink.Attempts())
}

// TestRestartReproducesResultsForPersistedKeysWithin30s proves the recovery
// latency requirement at the unit level: after reopening, a new event for a
// key whose profile was persisted before the crash joins the recovered state
// immediately (well under the 30s budget).
func TestRestartReproducesResultsForPersistedKeysWithin30s(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "join.wal")
	sink := NewMemorySink()
	ctx := context.Background()

	rt1, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	// Persist a profile for u99999 before "crash".
	prof := Event{Topic: SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
		Data: map[string]any{"user_id": "u99999", "name": "Persisted", "plan": "pro"}}
	if _, err := rt1.ProcessBatch(ctx, []Event{prof}); err != nil {
		t.Fatal(err)
	}
	rt1 = nil

	start := time.Now()
	rt2, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()
	if err := rt2.FlushPending(ctx); err != nil {
		t.Fatal(err)
	}
	recoverSetup := time.Since(start)

	ev := Event{Topic: SampleEventsTopic, Partition: 0, Offset: 1, Time: time.Now(),
		Data: map[string]any{"user_id": "u99999", "event_type": "click"}}
	before := sink.Count()
	if _, err := rt2.ProcessBatch(ctx, []Event{ev}); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if sink.Count() != before+1 {
		t.Fatalf("persisted key did not re-produce after restart: sink %d -> %d", before, sink.Count())
	}
	if elapsed > 30*time.Second {
		t.Fatalf("recovery+reproduce took %v, exceeds 30s", elapsed)
	}
	t.Logf("recovered persisted key in %v (setup=%v)", elapsed, recoverSetup)
}

// TestWALTornTailTruncation verifies a partial final frame from a hard kill is
// ignored while all prior frames remain replayable.
func TestWALTornTailTruncation(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal", "join.wal")
	ctx := context.Background()
	rt, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: NewMemorySink()})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		ev := Event{Topic: SampleProfilesTopic, Partition: 0, Offset: int64(i), Time: time.Now(),
			Data: map[string]any{"user_id": fmt.Sprintf("u%05d", i), "name": "N", "plan": "pro"}}
		if _, err := rt.ProcessBatch(ctx, []Event{ev}); err != nil {
			t.Fatal(err)
		}
	}
	rt.Close()

	// Truncate the last 7 bytes to simulate a torn append.
	fi, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(walPath, fi.Size()-7); err != nil {
		t.Fatal(err)
	}
	rt2, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: NewMemorySink()})
	if err != nil {
		t.Fatalf("replay after torn tail: %v", err)
	}
	defer rt2.Close()
	if got := rt2.Joiner().Stats().SeenCoords; got < 19 {
		t.Fatalf("replayed seen coords=%d want >=19 (torn last frame may lose one batch)", got)
	}
}

// TestPublishFaultOutboxRetry verifies a failed downstream publish keeps the
// result in the durable pending ledger and is retried (in-process and across
// restart) without losing it.
func TestPublishFaultOutboxRetry(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "join.wal")
	sink := NewMemorySink()
	fault := fmt.Errorf("kafka broker unavailable")
	sink.SetFault("", fault) // all publishes fail initially

	ctx := context.Background()
	rt, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	events := []Event{
		{Topic: SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
			Data: map[string]any{"user_id": "u1", "name": "A", "plan": "pro"}},
		{Topic: SampleEventsTopic, Partition: 0, Offset: 1, Time: time.Now(),
			Data: map[string]any{"user_id": "u1", "event_type": "click"}},
	}
	// Process profile first (no result), then event -> one result whose publish fails.
	if _, err := rt.ProcessBatch(ctx, events[:1]); err != nil {
		t.Fatal(err)
	}
	_, err = rt.ProcessBatch(ctx, events[1:])
	if err == nil {
		t.Fatal("expected publish error")
	}
	if rt.PendingCount() != 1 {
		t.Fatalf("pending=%d want 1", rt.PendingCount())
	}
	rt.Close()

	// Restart with the same still-faulty sink: replay restores the pending output.
	rt2, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	if rt2.PendingCount() != 1 {
		t.Fatalf("after restart pending=%d want 1", rt2.PendingCount())
	}
	// Downstream recovers; drain delivers exactly the one logical result.
	sink.SetFault("", nil)
	if err := rt2.FlushPending(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}
	if sink.Count() != 1 {
		t.Fatalf("sink count=%d want 1", sink.Count())
	}
	if rt2.PendingCount() != 0 {
		t.Fatalf("pending after flush=%d want 0", rt2.PendingCount())
	}
	rt2.Close()
}

// TestHealthHandlerTransitionsAndShutdownBudget verifies the probe contract
// and the <=5s signal-to-stop budget using the real Runner + Broker path.
func TestHealthHandlerTransitionsAndShutdownBudget(t *testing.T) {
	broker := NewBroker()
	broker.CreateTopic(SampleProfilesTopic, 1)
	broker.CreateTopic(SampleEventsTopic, 1)
	walPath := filepath.Join(t.TempDir(), "join.wal")
	sink := NewMemorySink()
	rt, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(rt.HealthHandler())
	defer srv.Close()

	// Before MarkHealthy the probe is 503 (starting).
	if code := httpGetStatus(t, srv.URL+"/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("starting probe status=%d want 503", code)
	}
	rt.MarkHealthy()
	if code := httpGetStatus(t, srv.URL+"/healthz"); code != http.StatusOK {
		t.Fatalf("healthy probe status=%d want 200", code)
	}

	src := NewBrokerSource(broker, SampleEventsTopic, 0, 0)
	runner := NewRunner(rt, src, WithBatchSize(32), WithBatchWait(5*time.Millisecond))
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = runner.Run(runCtx) }()

	// Load profiles + events into the broker (the source only reads events;
	// profiles are fed directly through the runtime to model the second topic
	// consumer — in production each topic has its own Runner).
	prof := Event{Topic: SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
		Data: map[string]any{"user_id": "uhealth", "name": "H", "plan": "pro"}}
	if _, err := rt.ProcessBatch(context.Background(), []Event{prof}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		broker.ProducePartition(SampleEventsTopic, 0, "uhealth",
			map[string]any{"user_id": "uhealth", "event_type": "click", "i": i}, time.Now())
	}
	deadline := time.Now().Add(5 * time.Second)
	for sink.Count() < 200 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if sink.Count() != 200 {
		t.Fatalf("sink count=%d want 200", sink.Count())
	}

	// ---- Simulate termination signal handling -----------------------------
	signalAt := time.Now()
	rt.BeginDrain() // MUST be the first action: probes turn unhealthy now
	// Health must flip within milliseconds.
	probeDeadline := time.Now().Add(time.Second)
	for httpGetStatus(t, srv.URL+"/healthz") != http.StatusServiceUnavailable && time.Now().Before(probeDeadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if code := httpGetStatus(t, srv.URL+"/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("after signal probe status=%d want 503", code)
	}
	healthLatency := time.Since(signalAt)

	cancel() // stop receiving new events
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	if err := runner.Drain(stopCtx); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	exitLatency := time.Since(signalAt)

	if healthLatency > 250*time.Millisecond {
		t.Errorf("health turned unhealthy after %v (>250ms)", healthLatency)
	}
	if exitLatency > 5*time.Second {
		t.Errorf("signal->stop took %v, exceeds 5s budget", exitLatency)
	}
	t.Logf("shutdown sequence: health-unhealthy=%v, full stop=%v (budget 5s)", healthLatency, exitLatency)
}

// TestRunnerDuplicateDeliveryNoDuplicateOutput runs the Runner with a source
// that duplicates every batch in-stream and asserts exactly-once output.
func TestRunnerDuplicateDeliveryNoDuplicateOutput(t *testing.T) {
	ds := NewSampleDataset(SampleConfig{Users: 200, EventsPerUser: 4, ProfileRatio: 0.5, Seed: 7})
	broker := NewBroker()
	broker.CreateTopic(SampleEventsTopic, 1)
	// Load profiles directly into the runtime (other topic consumer).
	walPath := filepath.Join(t.TempDir(), "join.wal")
	sink := NewMemorySink()
	rt, err := NewRuntime(Config{Plan: ds.Plan, WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	processInBatches(t, context.Background(), rt, ds.Profiles, 50)

	for _, ev := range ds.Events {
		broker.ProducePartition(ev.Topic, ev.Partition, ev.Key, ev.Data, ev.Time)
	}
	inner := NewBrokerSource(broker, SampleEventsTopic, 0, 0)
	src := NewDuplicatingSource(inner)
	runner := NewRunner(rt, src, WithBatchSize(64), WithBatchWait(5*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = runner.Run(ctx) }()

	deadline := time.Now().Add(10 * time.Second)
	for sink.Count() < ds.ExpectedResults && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	stopCtx, c := context.WithTimeout(context.Background(), 3*time.Second)
	defer c()
	_ = runner.Drain(stopCtx)
	rt.Close()

	if sink.Count() != ds.ExpectedResults {
		t.Fatalf("distinct=%d want %d", sink.Count(), ds.ExpectedResults)
	}
	if sink.Attempts() != int64(ds.ExpectedResults) {
		t.Fatalf("attempts=%d want %d (duplicated in-batch delivery must not republish)", sink.Attempts(), ds.ExpectedResults)
	}
}

// TestConcurrentFlushPendingSingleDelivery verifies that multiple Runners
// sharing one Runtime and calling FlushPending at startup cannot publish the
// same pending output twice.
func TestConcurrentFlushPendingSingleDelivery(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "join.wal")
	sink := NewMemorySink()
	sink.SetFault("", fmt.Errorf("downstream down"))
	ctx := context.Background()

	rt, err := NewRuntime(Config{Plan: SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	events := []Event{
		{Topic: SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
			Data: map[string]any{"user_id": "u-cf", "name": "C", "plan": "pro"}},
		{Topic: SampleEventsTopic, Partition: 0, Offset: 1, Time: time.Now(),
			Data: map[string]any{"user_id": "u-cf", "event_type": "click"}},
	}
	if _, err := rt.ProcessBatch(ctx, events[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ProcessBatch(ctx, events[1:]); err == nil {
		t.Fatal("expected publish failure")
	}
	if rt.PendingCount() != 1 {
		t.Fatalf("pending=%d want 1", rt.PendingCount())
	}

	sink.SetFault("", nil)
	// The failed batch already accounted for one failed delivery attempt;
	// count only attempts made by the concurrent recovery drains.
	attemptsBefore := sink.Attempts()
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- rt.FlushPending(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent flush: %v", err)
		}
	}
	if sink.Count() != 1 {
		t.Fatalf("distinct delivered=%d want 1", sink.Count())
	}
	if got := sink.Attempts() - attemptsBefore; got != 1 {
		t.Fatalf("recovery publish attempts delta=%d want 1 (serialized drain)", got)
	}
	if rt.PendingCount() != 0 {
		t.Fatalf("pending=%d want 0", rt.PendingCount())
	}
	_ = rt.Close()
}

func mustCheckpoint(t *testing.T, rt *Runtime, topic string, part int) int64 {
	t.Helper()
	off, ok := rt.Checkpoint(topic, part)
	if !ok {
		return -1
	}
	return off
}

func httpGetStatus(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("http get %s: %v", url, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
