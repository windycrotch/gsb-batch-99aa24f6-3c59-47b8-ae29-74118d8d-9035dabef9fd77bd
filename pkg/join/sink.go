package join

import (
	"context"
	"errors"
	"sync"
)

// Sink delivers joined results to the downstream topic. Implementations must
// be safe for concurrent use. The Runtime treats Result.ID as an idempotency
// identity: delivering the same ID more than once must not create more than
// one logical downstream record.
type Sink interface {
	Publish(ctx context.Context, r Result) error
	Close() error
}

// MemorySink is an in-process, idempotent Sink used by local acceptance tests,
// benchmarks and the offline verification harness. It keeps the first record
// seen for each Result.ID and counts every delivery attempt so tests can
// distinguish "logical outputs" from "wire deliveries".
type MemorySink struct {
	mu       sync.Mutex
	records  []Result
	byID     map[string]Result
	attempts int64
	failIDs  map[string]error // fail a specific result ID (or "" for all)
	hook     func(Result) error
	closed   bool
}

// NewMemorySink creates an empty recording sink.
func NewMemorySink() *MemorySink {
	return &MemorySink{
		byID:    make(map[string]Result),
		failIDs: make(map[string]error),
	}
}

// SetFault injects a publish failure for the given Result.ID; an empty id
// matches every record.
func (s *MemorySink) SetFault(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failIDs == nil {
		s.failIDs = make(map[string]error)
	}
	s.failIDs[id] = err
}

// SetHook installs a callback invoked on every delivery attempt while no
// sink lock is held. Returning an error simulates a downstream failure.
func (s *MemorySink) SetHook(hook func(Result) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = hook
}

// Publish implements Sink with ID-based deduplication.
func (s *MemorySink) Publish(_ context.Context, r Result) error {
	s.mu.Lock()
	s.attempts++
	if s.closed {
		s.mu.Unlock()
		return ErrSinkClosed
	}
	if err, ok := s.failIDs[r.ID]; ok && err != nil {
		s.mu.Unlock()
		return err
	}
	if err, ok := s.failIDs[""]; ok && err != nil {
		s.mu.Unlock()
		return err
	}
	if _, exists := s.byID[r.ID]; exists {
		s.mu.Unlock()
		return nil // idempotent replay / duplicate delivery
	}
	hook := s.hook
	s.byID[r.ID] = r
	s.records = append(s.records, r)
	s.mu.Unlock()

	if hook != nil {
		return hook(r)
	}
	return nil
}

// Close marks the sink closed; further publishes return ErrSinkClosed.
func (s *MemorySink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

// Count returns the number of distinct logical records delivered.
func (s *MemorySink) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

// Attempts returns the total number of Publish calls (including idempotent
// replays and failed attempts).
func (s *MemorySink) Attempts() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

// Has reports whether the ID has been delivered.
func (s *MemorySink) Has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.byID[id]
	return ok
}

// Snapshot returns a copy of delivered records in first-delivery order.
func (s *MemorySink) Snapshot() []Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Result, len(s.records))
	copy(out, s.records)
	return out
}

// IDs returns delivered Result IDs in first-delivery order.
func (s *MemorySink) IDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, r.ID)
	}
	return out
}

// ErrSinkClosed is returned when publishing to a closed MemorySink.
var ErrSinkClosed = errors.New("join: sink is closed")

// ErrSinkUnavailable is returned by transport adapters when no concrete
// downstream producer is configured (e.g. unit tests with a zero producer).
var ErrSinkUnavailable = errors.New("join: output sink is unavailable")
