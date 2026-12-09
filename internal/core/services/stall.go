package services

import (
	"log/slog"
	"sync"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
)

// stallLogInterval is how often a sink that stays unavailable is reported
// again after the first warning.
const stallLogInterval = time.Minute

// stalls tracks the sinks a delivery lane is waiting for, for readiness, the
// cdc_sink_stalled gauge and the log: one warning when a sink stalls, one a
// minute while it stays down, and one line when it is back. Each stall is
// local to one sink's lane; stalls for different sinks are independent.
type stalls struct {
	logger *slog.Logger

	mu     sync.Mutex
	bySink map[string]*stall
}

type stall struct {
	since    time.Time
	attempts int
	err      string
	loggedAt time.Time
	// pending is how many batches the lane still holds (the blocked one plus
	// those queued behind it while the sink is unavailable).
	pending int
}

func newStalls(logger *slog.Logger) *stalls {
	return &stalls{logger: logger, bySink: make(map[string]*stall)}
}

// record notes a failed delivery to an unavailable sink and the depth of the
// lane that is waiting. The first failure of an outage starts the stall.
func (t *stalls) record(sink string, pending int, err error) {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.bySink[sink]
	if !ok {
		st = &stall{since: now, loggedAt: now, pending: pending}
		t.bySink[sink] = st
		metrics.SinkStalled.WithLabelValues(sink).Set(1)
		t.logger.Warn("sink unavailable: its delivery lane holds position until it recovers; other sinks keep advancing; nothing is dead-lettered",
			slog.String("sink", sink),
			slog.String("error", err.Error()),
		)
	} else {
		metrics.SinkStallRetries.WithLabelValues(sink).Inc()
	}
	st.attempts++
	st.pending = pending
	st.err = err.Error()
	metrics.SinkStallPending.WithLabelValues(sink).Set(float64(pending))

	if now.Sub(st.loggedAt) >= stallLogInterval {
		st.loggedAt = now
		t.logger.Warn("sink still unavailable; lane held",
			slog.String("sink", sink),
			slog.Duration("stalled_for", now.Sub(st.since).Round(time.Second)),
			slog.Int("attempts", st.attempts),
			slog.Int("pending_batches", st.pending),
			slog.String("error", st.err),
		)
	}
}

// setPending updates how many batches a stalled lane is holding, so the
// reported depth reflects batches that arrived (and were delivered elsewhere)
// while the sink is down.
func (t *stalls) setPending(sink string, pending int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.bySink[sink]; ok {
		st.pending = pending
		metrics.SinkStallPending.WithLabelValues(sink).Set(float64(pending))
	}
}

// clear ends a sink's stall: it took a batch, answered with a failure that is
// about the data rather than its availability, or the service stopped.
func (t *stalls) clear(sink string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.bySink[sink]
	if !ok {
		return
	}
	delete(t.bySink, sink)
	metrics.SinkStalled.WithLabelValues(sink).Set(0)
	metrics.SinkStallPending.WithLabelValues(sink).Set(0)
	t.logger.Info("sink available again; lane resumed",
		slog.String("sink", sink),
		slog.Duration("stalled_for", time.Since(st.since).Round(time.Millisecond)),
		slog.Int("attempts", st.attempts),
	)
}

// clearAll ends every stall. Used on shutdown: the management interface must
// not report a sink as waiting once the process is no longer delivering.
func (t *stalls) clearAll() {
	t.mu.Lock()
	defer t.mu.Unlock()

	for sink := range t.bySink {
		metrics.SinkStalled.WithLabelValues(sink).Set(0)
		metrics.SinkStallPending.WithLabelValues(sink).Set(0)
	}
	clear(t.bySink)
}

func (t *stalls) list(order []string) []domain.SinkStall {
	t.mu.Lock()
	defer t.mu.Unlock()

	if len(t.bySink) == 0 {
		return nil
	}
	now := time.Now()
	out := make([]domain.SinkStall, 0, len(t.bySink))
	for _, name := range order {
		if st, ok := t.bySink[name]; ok {
			out = append(out, domain.SinkStall{
				Sink:           name,
				Since:          st.since,
				WaitingFor:     now.Sub(st.since),
				Attempts:       st.attempts,
				PendingBatches: st.pending,
				Error:          st.err,
			})
		}
	}
	return out
}
