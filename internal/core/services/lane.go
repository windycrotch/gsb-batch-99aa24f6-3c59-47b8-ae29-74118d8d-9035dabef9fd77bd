package services

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
)

// laneUnit is one ordered batch handed to one sink's lane. All lanes for the
// same batch share the single read-only events slice owned by the reader, so a
// stalled lane holds no extra copy of the events — only this small descriptor.
type laneUnit struct {
	seq    uint64
	events []domain.CDCEvent
}

// lane is one sink's ordered, single-worker delivery pipeline. Units are
// applied strictly in sequence order by one goroutine, so a sink always sees
// changes in stream order. A sink that becomes unavailable blocks only this
// lane's worker: the unit is retried with the lane's own backoff while later
// units wait in a bounded queue, and every other lane keeps advancing.
//
// The queue is the only place backpressure originates. When it is full,
// Dispatch blocks, which blocks the reader only after its own small buffer
// fills — the reader keeps sending PostgreSQL keepalives meanwhile, so the
// replication connection never times out and resident memory stays bounded by
// the queue depth rather than the outage duration.
type lane struct {
	sink    domain.Sink
	name    string
	config  CDCServiceConfig
	logger  *slog.Logger
	stalls  *stalls
	ch      chan laneUnit
	stop    <-chan struct{}
	ctx     context.Context  // canceled on shutdown, bounds an in-flight Process
	onApply func(seq uint64) // called in order after each unit is fully applied

	wg      sync.WaitGroup
	closeMu sync.Mutex
	closed  bool
}

func newLane(
	sink domain.Sink,
	depth int,
	config CDCServiceConfig,
	logger *slog.Logger,
	stalls *stalls,
	stop <-chan struct{},
	ctx context.Context,
	onApply func(seq uint64),
) *lane {
	if depth < 1 {
		depth = 1
	}
	return &lane{
		sink:    sink,
		name:    sink.Name(),
		config:  config,
		logger:  logger.With(slog.String("sink", sink.Name())),
		stalls:  stalls,
		ch:      make(chan laneUnit, depth),
		stop:    stop,
		ctx:     ctx,
		onApply: onApply,
	}
}

func (l *lane) start() {
	l.wg.Add(1)
	go l.run()
}

// pending reports how many units the lane holds (the one being applied plus
// those queued). Used only for the stall report.
func (l *lane) pending() int { return len(l.ch) }

// run applies units in order until the queue is closed (shutdown). A unit that
// cannot finish because the service stops is simply abandoned: it was never
// confirmed, so the replication slot replays it on the next start. Sinks are
// idempotent, and within this process a unit is never applied twice because
// deliver() resumes at the first not-yet-applied event after a partial apply.
func (l *lane) run() {
	defer l.wg.Done()
	for unit := range l.ch {
		if l.stopped() {
			// Drain without delivering: shutdown wins over a recovery that
			// arrived at the same time.
			continue
		}
		l.apply(unit)
	}
}

func (l *lane) stopped() bool {
	select {
	case <-l.stop:
		return true
	default:
		return false
	}
}

// apply delivers one unit to the sink, holding it through an outage with
// backoff, then reports the sequence as applied. The onApply callback runs on
// this single worker, in sequence order.
func (l *lane) apply(unit laneUnit) {
	start := time.Now()
	err := l.deliverWithHold(unit)
	duration := time.Since(start)

	metrics.SinkBatchDuration.WithLabelValues(l.name).Observe(duration.Seconds())
	if err != nil {
		// Shutdown: the unit is abandoned unconfirmed, not counted as a
		// delivered failure against the sink.
		if l.stopped() {
			return
		}
		metrics.EventsProcessed.WithLabelValues(l.name, "failure").Add(float64(len(unit.events)))
		metrics.SinkErrors.WithLabelValues(l.name, classifyError(err)).Inc()
		l.logger.Error("sink processing failed",
			slog.String("error", err.Error()),
			slog.Int("events", len(unit.events)),
			slog.String("first_event_id", unit.events[0].ID),
			slog.Duration("duration", duration),
		)
	} else {
		metrics.EventsProcessed.WithLabelValues(l.name, "success").Add(float64(len(unit.events)))
	}

	l.onApply(unit.seq)
}

// deliverWithHold drives one unit to sink completion. The sink stack resolves
// data errors itself: the DLQ layer parks a poison event (returning nil once
// the batch is otherwise applied) or, while the destination is unavailable,
// returns an unavailable error. So any non-nil error that reaches here means
// the unit is not fully applied and must be retried — confirming it now would
// lose changes and skip the replays the DLQ counts toward its threshold.
//
// Unavailable errors mark the lane's stall (observable, with independent
// backoff per sink); other errors are retried with the same backoff but do not
// report a stall. Each attempt resumes at the first not-yet-applied event, so
// partial progress is never re-sent. The loop ends only on success (nil) or
// shutdown (the unit stays unconfirmed and replays from the slot).
func (l *lane) deliverWithHold(unit laneUnit) error {
	events := unit.events
	backoff := l.config.StallBackoffInitial
	first := true

	for {
		done, err := deliver(l.ctx, l.sink, events)
		if err == nil {
			l.stalls.clear(l.name)
			return nil
		}

		if l.stopped() {
			return err // shutdown: abandon unconfirmed, do not advance the frontier
		}

		if domain.IsUnavailable(err) {
			events = events[done:]
			l.stalls.record(l.name, l.pending(), err)
		} else {
			// A non-availability error: keep the not-applied remainder and
			// retry. No stall is recorded (the sink itself is reachable); the
			// DLQ layer parks the offending event once its threshold is met.
			events = events[done:]
		}
		metrics.SinkErrors.WithLabelValues(l.name, classifyError(err)).Inc()
		l.logger.Debug("sink delivery attempt failed; lane will retry",
			slog.String("error", err.Error()),
			slog.Int("remaining_events", len(events)),
		)

		if !first {
			backoff = min(backoff*2, l.config.StallBackoffMax)
		}
		first = false
		if !l.wait(backoff) {
			return err // shutdown
		}
	}
}

// wait sleeps for the backoff but returns immediately on shutdown (the 5s
// stop budget), and also reflects a lane context cancellation. It reports
// false when the wait was interrupted by shutdown.
func (l *lane) wait(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-l.stop:
		return false
	case <-timer.C:
		return true
	}
}

// offer enqueues a unit, applying backpressure when the lane's bounded queue
// is full. It returns false without enqueuing when the service is stopping, so
// a unit arriving at the same instant as shutdown is never delivered. While the
// lane is stalled, each newly queued unit refreshes the reported pending depth
// so the management page reflects batches that keep arriving during the outage.
func (l *lane) offer(ctx context.Context, unit laneUnit) bool {
	for {
		select {
		case <-l.stop:
			return false
		case <-ctx.Done():
			return false
		case l.ch <- unit:
			l.stalls.setPending(l.name, l.pending())
			return true
		}
	}
}

// close signals the worker to drain and stops accepting work. It is idempotent
// and waits for the worker to leave its in-flight delivery (bounded by the
// canceled sink context and the stop select) so Stop can honor its deadline.
func (l *lane) close() {
	l.closeMu.Lock()
	if l.closed {
		l.closeMu.Unlock()
		l.wg.Wait()
		return
	}
	l.closed = true
	close(l.ch)
	l.closeMu.Unlock()
	l.wg.Wait()
}
