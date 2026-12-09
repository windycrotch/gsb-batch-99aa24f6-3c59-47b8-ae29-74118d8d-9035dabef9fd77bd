package services

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/core/ports"
)

type fakeSink struct {
	name       string
	processErr error
	processed  int
}

func (s *fakeSink) Name() string                      { return s.name }
func (s *fakeSink) Initialize(context.Context) error  { return nil }
func (s *fakeSink) Shutdown(context.Context) error    { return nil }
func (s *fakeSink) HealthCheck(context.Context) error { return nil }
func (s *fakeSink) Process(_ context.Context, events []domain.CDCEvent) error {
	s.processed += len(events)
	return s.processErr
}

type fakeWALReader struct{}

func (fakeWALReader) Start(context.Context, ports.BatchDriver) error { return nil }
func (fakeWALReader) Stop(context.Context) error                     { return nil }
func (fakeWALReader) CurrentLSN() string                             { return "0/0" }

func newTestService(t *testing.T, cfg CDCServiceConfig, sinks ...domain.Sink) *cdcService {
	t.Helper()
	if cfg.StallBackoffInitial <= 0 {
		cfg.StallBackoffInitial = time.Millisecond
	}
	if cfg.StallBackoffMax <= 0 {
		cfg.StallBackoffMax = 5 * time.Millisecond
	}
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: sinks}),
		Logger:    slog.Default(),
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

// waitFrontier blocks until every lane has applied through seq.
func waitFrontier(t *testing.T, svc *cdcService, seq uint64) {
	t.Helper()
	ch := svc.Frontier()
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

func testEvent(schema, table string) domain.CDCEvent {
	return domain.CDCEvent{
		ID:        "0/1000",
		Operation: domain.OperationInsert,
		Schema:    schema,
		Table:     table,
	}
}

// TestDispatchSucceedsWhenAllSinksSucceed drives the streaming dispatcher: a
// dispatched unit is applied by every sink and the frontier advances.
func TestDispatchSucceedsWhenAllSinksSucceed(t *testing.T) {
	sink := &fakeSink{name: "good"}
	svc := newTestService(t, CDCServiceConfig{}, sink)

	if err := svc.Dispatch(context.Background(), 1, []domain.CDCEvent{testEvent("public", "users")}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	waitFrontier(t, svc, 1)
	if sink.processed != 1 {
		t.Errorf("expected 1 processed event, got %d", sink.processed)
	}
}

// flakySink is unavailable for its first failCount calls, then recovers.
type flakySink struct {
	name      string
	failCount int
	mu        sync.Mutex
	processed int
}

func (s *flakySink) Name() string                     { return s.name }
func (s *flakySink) Initialize(context.Context) error { return nil }
func (s *flakySink) Shutdown(context.Context) error   { return nil }
func (s *flakySink) HealthCheck(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failCount > 0 {
		return errors.New("health check failed")
	}
	return nil
}
func (s *flakySink) Process(_ context.Context, events []domain.CDCEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failCount > 0 {
		s.failCount--
		return domain.Unavailable(errors.New("503 unavailable"))
	}
	s.processed += len(events)
	return nil
}

// TestDispatchHealthySinkNotBlockedByFailingSink covers the core requirement:
// while one sink is unavailable, the healthy sink applies the unit and the
// frontier advances once the failing sink's lane recovers — neither blocks the
// other.
func TestDispatchHealthySinkNotBlockedByFailingSink(t *testing.T) {
	failing := &flakySink{name: "bad", failCount: 3}
	healthy := &fakeSink{name: "good"}
	svc := newTestService(t, CDCServiceConfig{}, failing, healthy)

	if err := svc.Dispatch(context.Background(), 1, []domain.CDCEvent{testEvent("public", "users")}); err != nil {
		t.Fatalf("dispatch must accept the unit even if a sink is briefly unavailable: %v", err)
	}
	waitFrontier(t, svc, 1)
	if healthy.processed != 1 {
		t.Errorf("healthy sink should have applied the batch independently, processed=%d", healthy.processed)
	}
	if failing.processed != 1 {
		t.Errorf("the flaky sink must apply the batch after recovering, processed=%d", failing.processed)
	}
}

func TestDispatchSkipsExcludedTables(t *testing.T) {
	sink := &fakeSink{name: "good"}
	svc := newTestService(t, CDCServiceConfig{
		ExcludedTables: map[string]struct{}{"public.migrations": {}, "audit_logs": {}},
	}, sink)

	for i, tc := range []struct{ schema, table string }{
		{"public", "migrations"}, // full-name match
		{"other", "audit_logs"},  // bare-name match
	} {
		seq := uint64(i + 1)
		if err := svc.Dispatch(context.Background(), seq, []domain.CDCEvent{testEvent(tc.schema, tc.table)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// Excluded units retire immediately and still advance the frontier.
		waitFrontier(t, svc, seq)
	}
	if sink.processed != 0 {
		t.Errorf("excluded tables must not reach sinks, processed=%d", sink.processed)
	}
}

func TestDispatchRejectsDuringShutdown(t *testing.T) {
	sink := &fakeSink{name: "good"}
	svc := newTestService(t, CDCServiceConfig{}, sink)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := svc.Stop(ctx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	err := svc.Dispatch(context.Background(), 1, []domain.CDCEvent{testEvent("public", "users")})
	if !errors.Is(err, domain.ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown so the unit is not confirmed, got %v", err)
	}
	if sink.processed != 0 {
		t.Errorf("no sink should run after shutdown, processed=%d", sink.processed)
	}
}

// TestDispatchWithNoSinksStillAdvancesFrontier ensures the reader can confirm
// positions even when no sinks are configured, rather than stalling forever.
func TestDispatchWithNoSinksStillAdvancesFrontier(t *testing.T) {
	svc := NewCDCService(CDCServiceParams{
		WALReader: fakeWALReader{},
		Registry:  NewSinkRegistryWithSinks(RegistryParams{Sinks: nil}),
		Logger:    slog.Default(),
		Config:    CDCServiceConfig{},
	}).(*cdcService)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	t.Cleanup(func() { _ = svc.Stop(ctx) })

	for seq := uint64(1); seq <= 3; seq++ {
		if err := svc.Dispatch(context.Background(), seq, []domain.CDCEvent{testEvent("public", "users")}); err != nil {
			t.Fatalf("dispatch %d: %v", seq, err)
		}
	}
	waitFrontier(t, svc, 3)
}

// TestProcessBatchReturnsPerSinkResults keeps the synchronous request/response
// API working for direct callers, with independent per-sink results.
func TestProcessBatchReturnsPerSinkResults(t *testing.T) {
	failing := &fakeSink{name: "bad", processErr: errors.New("boom")}
	healthy := &fakeSink{name: "good"}
	svc := newTestService(t, CDCServiceConfig{}, failing, healthy)

	results := svc.ProcessBatch(context.Background(), []domain.CDCEvent{testEvent("public", "users")})
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	byName := map[string]domain.SinkResult{}
	for _, r := range results {
		byName[r.SinkName] = r
	}
	if byName["good"].Success {
		// good should succeed
	} else {
		t.Errorf("good sink expected success, got %+v", byName["good"])
	}
	if byName["bad"].Success || byName["bad"].Error == nil {
		t.Errorf("bad sink expected failure, got %+v", byName["bad"])
	}
	if healthy.processed != 1 {
		t.Errorf("healthy sink should have been attempted, processed=%d", healthy.processed)
	}
}
