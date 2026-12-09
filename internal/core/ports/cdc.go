package ports

import (
	"context"

	"github.com/emoss08/gtc/internal/core/domain"
)

type CDCService interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	ProcessBatch(ctx context.Context, events []domain.CDCEvent) []domain.SinkResult
	StallReporter
}

// BatchDispatcher is the streaming surface the WAL reader drives once per
// ordered unit of work. Unlike a handler that returns only after every sink
// applied the batch, Dispatch hands the unit to every sink's independent,
// ordered delivery lane and returns once each lane has accepted it. A sink
// that is unavailable stalls only its own lane, so the other sinks' lanes keep
// applying later units while the reader keeps reading (and sending keepalives),
// applying backpressure only when a stalled lane's bounded queue is full.
//
// seq is a gap-free, process-local sequence number assigned in stream order
// (the first unit is 1) by the reader. The reader confirms a stream position
// only once the frontier — the smallest sequence every lane has applied —
// reaches the unit carrying it. Nothing before a confirmed unit can still be in
// flight, so delivery stays at-least-once.
type BatchDispatcher interface {
	// Dispatch offers one ordered unit to every sink lane. Admission (excluded
	// tables) happens here; a unit excluded entirely is retired immediately. It
	// blocks only when a lane's queue is full (a sink is stalled) or while
	// shutting down. A non-nil error means the unit was not accepted by every
	// lane (shutdown) and must stay unconfirmed.
	Dispatch(ctx context.Context, seq uint64, events []domain.CDCEvent) error
	// Frontier emits the highest sequence every sink lane has applied, once per
	// advance (coalesced; reading after a gap yields only the latest value).
	Frontier() <-chan uint64
}

// BatchDriver is the sink-side engine the WAL reader drives. It combines the
// dispatcher the reader pushes ordered units into with the lifecycle and
// observability surface the rest of the application uses.
type BatchDriver interface {
	BatchDispatcher
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// StallReporter lists the sinks the pipeline is currently waiting for, in
// sink order. Readiness is false while any is stalled.
type StallReporter interface {
	Stalls() []domain.SinkStall
}
