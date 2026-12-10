package join

import (
	"context"
	"log"
	"sync"
	"time"
)

// Source is a transport-agnostic input stream (Kafka consumer or the local
// in-memory broker). Implementations read ordered batches and commit the
// source offsets only after the Runtime has durably processed a batch.
type Source interface {
	// ReadBatch returns up to max events, waiting at most wait for the first
	// event. It returns nil, nil on timeout with no events. The returned
	// events must be in offset order within each topic-partition.
	ReadBatch(ctx context.Context, max int, wait time.Duration) ([]Event, error)
	// Commit acknowledges the offsets of the given events to the source
	// (Kafka CommitOffsets / broker committed-offset update). It is called
	// only after Runtime.ProcessBatch succeeded.
	Commit(ctx context.Context, events []Event) error
	Close() error
}

// Runner drives one Runtime from one Source until ctx is canceled. It owns
// the loop and the WaitGroup used by graceful shutdown.
type Runner struct {
	rt        *Runtime
	src       Source
	maxBatch  int
	batchWait time.Duration

	wg sync.WaitGroup

	// OnBatch, when set, is called after each successful batch commit (used by
	// tests/harnesses for synchronization and metrics).
	OnBatch func(events []Event, results []Result)
}

// RunnerOption configures a Runner.
type RunnerOption func(*Runner)

// WithBatchSize sets the maximum events per ProcessBatch (default 100).
func WithBatchSize(n int) RunnerOption {
	return func(r *Runner) {
		if n > 0 {
			r.maxBatch = n
		}
	}
}

// WithBatchWait sets the maximum time to wait for a full batch (default 20ms).
func WithBatchWait(d time.Duration) RunnerOption {
	return func(r *Runner) {
		if d > 0 {
			r.batchWait = d
		}
	}
}

// NewRunner creates a Runner.
func NewRunner(rt *Runtime, src Source, opts ...RunnerOption) *Runner {
	r := &Runner{rt: rt, src: src, maxBatch: 100, batchWait: 20 * time.Millisecond}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Runtime returns the coordinated runtime.
func (r *Runner) Runtime() *Runtime { return r.rt }

// Run consumes until ctx is canceled or the source returns a fatal error.
// A publish/commit failure is logged and retried on the next read cycle; the
// source offset is not committed for a failed batch, so the events are
// replayed (the Joiner's coordinate dedup makes replay idempotent).
func (r *Runner) Run(ctx context.Context) error {
	r.rt.MarkHealthy()
	r.wg.Add(1)
	defer r.wg.Done()

	// Re-publish any outputs left pending by a previous process life.
	if err := r.rt.FlushPending(ctx); err != nil {
		log.Printf("[join] startup pending flush: %v", err)
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		events, err := r.src.ReadBatch(ctx, r.maxBatch, r.batchWait)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("[join] source read error: %v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		if len(events) == 0 {
			continue
		}

		results, err := r.rt.ProcessBatch(ctx, events)
		if err != nil {
			log.Printf("[join] batch process failed (%d events): %v", len(events), err)
			// Give the sink a moment before retrying; the batch is not
			// committed, so its coordinates will be re-delivered.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		if err := r.src.Commit(ctx, events); err != nil {
			// Durable state is ahead of the source commit. On restart the
			// runtime checkpoint seeks past the batch; even if the source
			// redelivers, coordinate dedup suppresses duplicate effects.
			log.Printf("[join] source commit failed: %v", err)
		}
		if r.OnBatch != nil {
			r.OnBatch(events, results)
		}
	}
}

// Wait blocks until the Run loop has exited (called during shutdown).
func (r *Runner) Wait() { r.wg.Wait() }

// Drain performs the bounded shutdown sequence after the signal path has
// already flipped the health probe to unhealthy: stop the source, wait for the
// run loop to finish its in-flight batch, flush pending outputs and close the
// source. The caller supplies a deadline derived from the 5s exit budget.
func (r *Runner) Drain(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		log.Printf("[join] drain: run loop did not stop before deadline: %v", ctx.Err())
	}

	flushCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if err := r.rt.FlushPending(flushCtx); err != nil {
		log.Printf("[join] drain pending flush: %v", err)
	}
	if err := r.src.Close(); err != nil {
		log.Printf("[join] source close: %v", err)
	}
	return nil
}
