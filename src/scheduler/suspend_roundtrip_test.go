package scheduler

import (
	"sync"
	"testing"

	"renovate-operator/health"
)

// A3 at the registry level: fifty suspend (RemoveSchedule) / resume
// (AddScheduleReplaceExisting) rounds must leave exactly one internal entry and
// exactly one cron entry for the key after every resume, and zero after every
// remove. The cron manager is never Started, so no tick can fire and the
// assertion is fully deterministic.
func TestSchedulerSuspendResumeFiftyRounds_SingleEntry(t *testing.T) {
	h := health.NewHealthCheck()
	s := NewScheduler(testLogger, h).(*scheduler)

	fn := func() error { return nil }
	const rounds = 50
	for i := 0; i < rounds; i++ {
		s.RemoveSchedule("ns", "job")
		if len(s.entries) != 0 {
			t.Fatalf("round %d: internal entries after remove = %d, want 0", i, len(s.entries))
		}
		if got := len(s.cronManager.Entries()); got != 0 {
			t.Fatalf("round %d: cron entries after remove = %d, want 0", i, got)
		}

		if err := s.AddScheduleReplaceExisting("*/5 * * * *", "ns", "job", fn); err != nil {
			t.Fatalf("round %d: AddScheduleReplaceExisting: %v", i, err)
		}
		if len(s.entries) != 1 {
			t.Fatalf("round %d: internal entries = %d, want exactly 1 (duplicate registration)", i, len(s.entries))
		}
		if got := len(s.cronManager.Entries()); got != 1 {
			t.Fatalf("round %d: cron entries = %d, want exactly 1 (duplicate cron execution)", i, got)
		}
		if hc := h.GetHealth(); len(hc.Scheduler.Scheduler) != 1 {
			t.Fatalf("round %d: health scheduler entries = %d, want 1", i, len(hc.Scheduler.Scheduler))
		}
	}

	// Ten more resume reconciles with the same expression are idempotent no-ops.
	for i := 0; i < 10; i++ {
		if err := s.AddScheduleReplaceExisting("*/5 * * * *", "ns", "job", fn); err != nil {
			t.Fatalf("idempotent re-register %d: %v", i, err)
		}
	}
	if len(s.entries) != 1 || len(s.cronManager.Entries()) != 1 {
		t.Fatalf("repeated same-expression registration created duplicates: internal=%d cron=%d",
			len(s.entries), len(s.cronManager.Entries()))
	}
}

// The raw AddSchedule path is part of the interface and must also never stack
// a second cron entry for the same RenovateJob; a second registration with a
// different expression replaces the first cleanly.
func TestSchedulerAddScheduleReplacesSameKey(t *testing.T) {
	h := health.NewHealthCheck()
	s := NewScheduler(testLogger, h).(*scheduler)

	if err := s.AddSchedule("* * * * *", "ns", "job", func() error { return nil }); err != nil {
		t.Fatalf("first AddSchedule: %v", err)
	}
	if err := s.AddSchedule("*/2 * * * *", "ns", "job", func() error { return nil }); err != nil {
		t.Fatalf("second AddSchedule: %v", err)
	}

	if len(s.entries) != 1 {
		t.Fatalf("internal entries = %d, want 1", len(s.entries))
	}
	if got := len(s.cronManager.Entries()); got != 1 {
		t.Fatalf("cron entries = %d, want 1 (raw AddSchedule leaked a duplicate)", got)
	}
	entry, ok := s.entries["job-ns"]
	if !ok {
		t.Fatal("missing job-ns entry")
	}
	if entry.schedule != "*/2 * * * *" {
		t.Errorf("stored schedule = %q, want */2 * * * *", entry.schedule)
	}
}

// Concurrent register/remove/register on one key must be race-free and end in
// a consistent registry after quiescence. Run under -race by the probe.
func TestSchedulerConcurrentAddRemove(t *testing.T) {
	h := health.NewHealthCheck()
	s := NewScheduler(testLogger, h).(*scheduler)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if i%2 == 0 {
					_ = s.AddScheduleReplaceExisting("* * * * *", "ns", "job", func() error { return nil })
				} else {
					s.RemoveSchedule("ns", "job")
				}
			}
		}(g)
	}
	wg.Wait()

	s.RemoveSchedule("ns", "job")
	if len(s.entries) != 0 || len(s.cronManager.Entries()) != 0 {
		t.Fatalf("registry not empty after quiescent remove: internal=%d cron=%d",
			len(s.entries), len(s.cronManager.Entries()))
	}
}
