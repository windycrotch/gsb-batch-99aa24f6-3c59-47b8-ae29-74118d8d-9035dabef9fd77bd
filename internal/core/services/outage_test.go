package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/infrastructure/dlq"
	"github.com/emoss08/gtc/internal/infrastructure/resilience"
)

// outageSink stands in for a destination that can be restarted: while down,
// every request fails the way a refused connection does and its health check
// fails. It can also reject chosen events for their data. It records what it
// applied, in order.
type outageSink struct {
	name string

	mu       sync.Mutex
	down     bool
	rejects  map[string]bool
	applied  []string
	attempts int
}

func newOutageSink(name string) *outageSink {
	return &outageSink{name: name, rejects: make(map[string]bool)}
}

func (s *outageSink) Name() string                     { return s.name }
func (s *outageSink) Initialize(context.Context) error { return nil }
func (s *outageSink) Shutdown(context.Context) error   { return nil }

func refused() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
}

func (s *outageSink) HealthCheck(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return refused()
	}
	return nil
}

func (s *outageSink) Process(_ context.Context, events []domain.CDCEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	if s.down {
		return fmt.Errorf("%s add documents: %w", s.name, refused())
	}
	for _, e := range events {
		if s.rejects[e.ID] {
			return domain.Permanent(fmt.Errorf("document %s rejected: invalid_document_id", e.ID))
		}
	}
	for _, e := range events {
		s.applied = append(s.applied, e.ID)
	}
	return nil
}

func (s *outageSink) setDown(down bool) {
	s.mu.Lock()
	s.down = down
	s.mu.Unlock()
}

func (s *outageSink) setRejects(ids ...string) {
	s.mu.Lock()
	s.rejects = make(map[string]bool)
	for _, id := range ids {
		s.rejects[id] = true
	}
	s.mu.Unlock()
}

func (s *outageSink) appliedIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.applied)
}

func (s *outageSink) attemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

// pipeline is the production layering — dead letters over resilience over
// the sink — under a CDC service, with a dead-letter queue in an in-memory
// Redis and every delay shrunk to milliseconds.
type pipeline struct {
	svc    *cdcService
	store  dlq.Store
	search *outageSink
	cache  *outageSink
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()
	mr := miniredis.RunT(t)
	store, err := dlq.NewRedisStore("redis://"+mr.Addr(), "test", 100)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := dlq.NewManager(dlq.ManagerParams{
		Store:        store,
		Threshold:    3,
		RetryTimeout: time.Second,
		Logger:       logger,
	})
	resCfg := resilience.ResilienceConfig{
		AttemptTimeout:      time.Second,
		MaxRetries:          1,
		InitialBackoff:      time.Millisecond,
		MaxBackoff:          2 * time.Millisecond,
		CircuitOpenDuration: 10 * time.Millisecond,
		FailureThreshold:    5,
	}
	wrap := func(s domain.Sink) domain.Sink {
		return manager.WrapSink(resilience.NewResilientSink(s, resCfg))
	}

	search := newOutageSink("meilisearch")
	cache := newOutageSink("redis-json")
	wrapped := []domain.Sink{wrap(search), wrap(cache)}
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: wrapped}),
		Logger:    logger,
		Config: CDCServiceConfig{
			ParallelSinks:       true,
			StallBackoffInitial: time.Millisecond,
			StallBackoffMax:     5 * time.Millisecond,
			LaneDepth:           8,
		},
	}).(*cdcService)
	svc.startLanes(wrapped)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})

	return &pipeline{svc: svc, store: store, search: search, cache: cache}
}

// dispatch hands a numbered unit to the service the way the WAL reader does.
func (p *pipeline) dispatch(t *testing.T, seq uint64, b []domain.CDCEvent) {
	t.Helper()
	if err := p.svc.Dispatch(context.Background(), seq, b); err != nil {
		t.Fatalf("dispatch seq %d: %v", seq, err)
	}
}

// waitFrontier blocks until every lane applied through seq.
func (p *pipeline) waitFrontier(t *testing.T, seq uint64) {
	t.Helper()
	ch := p.svc.Frontier()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case f := <-ch:
			if f >= seq {
				return
			}
		case <-time.After(time.Until(deadline)):
			t.Fatalf("timed out waiting for frontier to reach %d", seq)
		}
	}
}

func batch(ids ...string) []domain.CDCEvent {
	out := make([]domain.CDCEvent, len(ids))
	for i, id := range ids {
		out[i] = domain.CDCEvent{
			ID:        id,
			Operation: domain.OperationUpdate,
			Schema:    "public",
			Table:     "shipments",
			NewData:   map[string]any{"id": id},
			Metadata:  domain.EventMetadata{LSN: id},
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (p *pipeline) parked(t *testing.T) int64 {
	t.Helper()
	n, err := p.store.Len(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestSearchOutageIsLocalAndLosesNothing is the central local-stall test:
// while one sink (meilisearch) is unavailable, the healthy sink (redis-json)
// keeps receiving every later batch in order, the stalled sink's lane holds
// the batches without dead-lettering, and after recovery the stalled sink
// applies every change exactly once and catches up in order.
func TestSearchOutageIsLocalAndLosesNothing(t *testing.T) {
	p := newPipeline(t)

	p.search.setDown(true)

	// Unit 1 dispatched while the search sink is down: its lane holds it and
	// reports a stall; the cache lane is free to apply it.
	p.dispatch(t, 1, batch("0/100"))
	eventually(t, "the search stall to appear", func() bool {
		return p.search.attemptCount() >= 1 && len(p.svc.Stalls()) == 1
	})

	// Outlast the old DLQ threshold and the circuit breaker threshold.
	eventually(t, "the outage to outlast the thresholds", func() bool {
		return p.search.attemptCount() >= 30
	})

	stalls := p.svc.Stalls()
	if len(stalls) != 1 || stalls[0].Sink != "meilisearch" || stalls[0].Since.IsZero() {
		t.Fatalf("the stalled sink must be reported, got %+v", stalls)
	}
	if stalls[0].WaitingFor <= 0 {
		t.Errorf("the stall must report how long it has waited, got %s", stalls[0].WaitingFor)
	}
	if n := p.parked(t); n != 0 {
		t.Fatalf("a down sink must never park a change, got %d dead letters", n)
	}

	// The healthy sink keeps advancing through later units while search is down.
	p.dispatch(t, 2, batch("0/101", "0/102"))
	p.dispatch(t, 3, batch("0/103"))
	eventually(t, "the healthy sink to apply every unit despite the outage", func() bool {
		return len(p.cache.appliedIDs()) == 4
	})
	cacheWant := []string{"0/100", "0/101", "0/102", "0/103"}
	if got := p.cache.appliedIDs(); !slices.Equal(got, cacheWant) {
		t.Errorf("healthy cache applied %v, want %v in order while search is down", got, cacheWant)
	}

	// The stalled lane now holds the blocked unit plus the units queued behind.
	if st := p.svc.Stalls(); len(st) != 1 || st[0].PendingBatches < 1 {
		t.Errorf("the stall must report its pending depth, got %+v", st)
	}

	// Recover: the search lane drains its queue in order, each change once.
	p.search.setDown(false)
	p.waitFrontier(t, 3)

	searchWant := []string{"0/100", "0/101", "0/102", "0/103"}
	if got := p.search.appliedIDs(); !slices.Equal(got, searchWant) {
		t.Errorf("search applied %v, want every change exactly once in order %v", got, searchWant)
	}
	// The healthy sink must never have been re-sent the units it already took.
	if got := p.cache.appliedIDs(); !slices.Equal(got, cacheWant) {
		t.Errorf("cache applied %v, want %v (no duplicates from retries)", got, cacheWant)
	}
	if n := p.parked(t); n != 0 {
		t.Errorf("the dead-letter queue must be empty, got %d", n)
	}
	eventually(t, "the stall to clear after recovery", func() bool { return len(p.svc.Stalls()) == 0 })
}

// TestTwoSinksDownBackOffIndependently verifies two unavailable sinks each
// stall their own lane and recover independently without blocking each other.
func TestTwoSinksDownBackOffIndependently(t *testing.T) {
	mr := miniredis.RunT(t)
	store, err := dlq.NewRedisStore("redis://"+mr.Addr(), "test", 100)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := dlq.NewManager(dlq.ManagerParams{Store: store, Threshold: 3, RetryTimeout: time.Second, Logger: logger})
	wrap := func(s domain.Sink) domain.Sink {
		return manager.WrapSink(resilience.NewResilientSink(s, resilience.ResilienceConfig{
			AttemptTimeout: time.Second, MaxRetries: 1,
			InitialBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond,
			CircuitOpenDuration: 10 * time.Millisecond, FailureThreshold: 5,
		}))
	}
	a := newOutageSink("sink-a")
	b := newOutageSink("sink-b")
	wrapped := []domain.Sink{wrap(a), wrap(b)}
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: wrapped}),
		Logger:    logger,
		Config: CDCServiceConfig{
			StallBackoffInitial: time.Millisecond, StallBackoffMax: 2 * time.Millisecond, LaneDepth: 4,
		},
	}).(*cdcService)
	svc.startLanes(wrapped)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})

	a.setDown(true)
	b.setDown(true)
	if err := svc.Dispatch(context.Background(), 1, batch("0/1")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both sinks to stall independently", func() bool {
		st := svc.Stalls()
		return len(st) == 2
	})

	// Recover only A: its lane drains while B stays stalled.
	a.setDown(false)
	eventually(t, "sink-a to recover while sink-b stays down", func() bool {
		got := a.appliedIDs()
		return len(got) == 1 && got[0] == "0/1"
	})
	// B stays down and never applies; its lane remains the only stalled one.
	eventually(t, "only sink-b to remain stalled", func() bool {
		st := svc.Stalls()
		return len(st) == 1 && st[0].Sink == "sink-b"
	})
	if got := b.appliedIDs(); len(got) != 0 {
		t.Errorf("sink-b must not have applied while down, got %v", got)
	}

	b.setDown(false)
	p := &pipeline{svc: svc}
	p.waitFrontier(t, 1)
	if got, want := b.appliedIDs(), []string{"0/1"}; !slices.Equal(got, want) {
		t.Errorf("sink-b applied %v after recovery, want %v", got, want)
	}
	eventually(t, "all stalls to clear", func() bool { return len(svc.Stalls()) == 0 })
}

func TestRejectedChangeIsParkedAndDoesNotBlockLaterChanges(t *testing.T) {
	p := newPipeline(t)
	ctx := context.Background()
	p.search.setRejects("0/201")

	p.dispatch(t, 1, batch("0/200", "0/201", "0/202"))
	p.dispatch(t, 2, batch("0/203"))
	p.waitFrontier(t, 2)

	if got, want := p.search.appliedIDs(), []string{"0/200", "0/202", "0/203"}; !slices.Equal(got, want) {
		t.Errorf("search applied %v, want %v", got, want)
	}
	if got, want := p.cache.appliedIDs(), []string{"0/200", "0/201", "0/202", "0/203"}; !slices.Equal(got, want) {
		t.Errorf("cache applied %v, want %v", got, want)
	}
	if _, err := p.store.Get(ctx, "meilisearch:0/201"); err != nil {
		t.Fatalf("the rejected change must be parked: %v", err)
	}
	if n := p.parked(t); n != 1 {
		t.Errorf("only the rejected change is parked, got %d", n)
	}
	if stalls := p.svc.Stalls(); len(stalls) != 0 {
		t.Errorf("a rejection is not a stall, got %+v", stalls)
	}
}

// TestStalledLaneStopsWithinBudget verifies the shutdown contract: a batch
// waiting on an unavailable sink ends its wait promptly (well under 5s),
// returns unconfirmed (its events were never fully applied), nothing is parked,
// and the stall list is emptied.
func TestStalledLaneStopsWithinBudget(t *testing.T) {
	p := newPipeline(t)
	p.search.setDown(true)

	p.dispatch(t, 1, batch("0/400"))
	eventually(t, "the stall", func() bool { return len(p.svc.Stalls()) == 1 })

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.svc.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed > 5*time.Second {
		t.Fatalf("a held batch must end its wait within 5s, took %s", elapsed)
	}
	t.Logf("held-batch shutdown completed in %s (budget 5s)", elapsed)
	// The design cancels in-flight delivery and the backoff wait immediately,
	// so expect a large margin; guard against an accidental blocking wait.
	if elapsed > time.Second {
		t.Errorf("shutdown of a held batch took %s, expected well under 1s", elapsed)
	}
	// The search sink never applied the held batch.
	if got := p.search.appliedIDs(); len(got) != 0 {
		t.Errorf("the unconfirmed batch must not be applied on shutdown, got %v", got)
	}
	if n := p.parked(t); n != 0 {
		t.Errorf("shutdown must not park anything, got %d", n)
	}
	if stalls := p.svc.Stalls(); len(stalls) != 0 {
		t.Errorf("stall entries must be cleared on shutdown, got %+v", stalls)
	}
}

// TestShutdownWinsOverRecovery: a lane parked in its backoff wait when the
// stop signal arrives must abandon its batch (never deliver it) rather than
// resume on the next retry. The sink stays down so the only way the batch
// could be applied would be for the lane to ignore shutdown.
func TestShutdownWinsOverRecovery(t *testing.T) {
	p := newPipeline(t)
	p.search.setDown(true)
	p.dispatch(t, 1, batch("0/500"))
	eventually(t, "the stall", func() bool { return len(p.svc.Stalls()) == 1 })

	// Stop while the sink is still down: the lane is either in a backoff wait
	// or an in-flight failed attempt; both must unwind without applying.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.svc.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if got := p.search.appliedIDs(); len(got) != 0 {
		t.Errorf("shutdown must win: nothing delivered after Stop, got %v", got)
	}
}

func TestLaneResumesAtTheFailedPiece(t *testing.T) {
	sink := &limitedSink{outageSink: newOutageSink("webhook"), failAt: 2}
	svc := newTestService(t, CDCServiceConfig{
		StallBackoffInitial: time.Millisecond,
		StallBackoffMax:     time.Millisecond,
	}, sink)

	if err := svc.Dispatch(context.Background(), 1, batch("0/1", "0/2", "0/3")); err != nil {
		t.Fatal(err)
	}
	waitFrontier(t, svc, 1)
	if got, want := sink.appliedIDs(), []string{"0/1", "0/2", "0/3"}; !slices.Equal(got, want) {
		t.Errorf("applied %v, want %v: pieces already delivered are not posted again", got, want)
	}
}

// limitedSink delivers one event per call and is unavailable for the first
// failAt calls that reach event 0/2.
type limitedSink struct {
	*outageSink
	failAt int
}

func (s *limitedSink) MaxBatchEvents() int { return 1 }

func (s *limitedSink) Process(ctx context.Context, events []domain.CDCEvent) error {
	if events[0].ID == "0/2" && s.failAt > 0 {
		s.failAt--
		return domain.Unavailable(errors.New("503 service unavailable"))
	}
	return s.outageSink.Process(ctx, events)
}
