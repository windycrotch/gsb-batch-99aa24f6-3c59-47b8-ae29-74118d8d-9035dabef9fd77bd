package join

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Health states exposed by Runtime.HealthHandler. The numeric order matters:
// anything below HealthHealthy is reported as not-200.
const (
	HealthStarting int32 = iota
	HealthHealthy
	HealthDraining
	HealthStopped
)

// ErrDraining is returned by callers that attempt to start new work after
// BeginDrain. The streaming Runner stops reading before this state is set by
// the signal path; the guard mainly protects direct API users.
var ErrDraining = errors.New("join: runtime is draining")

// Config configures a Runtime.
type Config struct {
	Plan    Plan
	WALPath string
	// Sink receives results. When nil, an idempotent MemorySink is created
	// and is available via Runtime.MemorySink for tests/harnesses.
	Sink Sink
	// PublishTimeout bounds each batch's downstream publish during normal
	// operation. Zero defaults to 10s. Shutdown callers pass their own
	// deadline through the context.
	PublishTimeout time.Duration
}

// Runtime is the consistency coordinator: it owns the Joiner, the WAL and the
// output sink and implements the commit/ack protocol.
type Runtime struct {
	plan   Plan
	joiner *Joiner
	wal    *WAL
	sink   Sink
	mem    *MemorySink // non-nil when Config.Sink was nil

	pubTimeout time.Duration

	health atomic.Int32

	cpMu        sync.RWMutex
	checkpoints map[string]int64 // coordKey -> last durable offset

	pendMu  sync.Mutex
	pending map[string]Result // outputs committed but not yet acknowledged

	// flushMu serializes outbox drains: several topic Runners may share one
	// Runtime and all call FlushPending at startup/shutdown; without this two
	// callers could snapshot the same pending outputs and publish twice.
	flushMu sync.Mutex

	closeOnce sync.Once
	closed    atomic.Bool

	// metrics
	eventsProcessed atomic.Int64
	resultsEmitted  atomic.Int64
	commits         atomic.Int64
}

// NewRuntime opens the WAL, replays committed state and returns a ready
// runtime. Call RecoverPending after wiring sources to republish any outputs
// whose acknowledgement was not durable (crash between publish and ack).
func NewRuntime(cfg Config) (*Runtime, error) {
	if cfg.Plan.OutputTopic == "" {
		return nil, errors.New("join: plan output topic is required")
	}
	wal, err := OpenWAL(cfg.WALPath)
	if err != nil {
		return nil, err
	}
	sink := cfg.Sink
	var mem *MemorySink
	if sink == nil {
		mem = NewMemorySink()
		sink = mem
	}
	rt := &Runtime{
		plan:        cfg.Plan,
		joiner:      NewJoiner(cfg.Plan),
		wal:         wal,
		sink:        sink,
		mem:         mem,
		pubTimeout:  cfg.PublishTimeout,
		checkpoints: make(map[string]int64),
		pending:     make(map[string]Result),
	}
	rt.health.Store(HealthStarting)

	var maxSeq uint64
	err = wal.Replay(func(f Frame) {
		if f.Seq > maxSeq {
			maxSeq = f.Seq
		}
		switch f.Type {
		case "commit":
			for k, off := range f.Checkpoints {
				if off > rt.checkpoints[k] {
					rt.checkpoints[k] = off
				}
			}
			for i := range f.Entries {
				rt.joiner.Restore(f.Entries[i])
			}
			for _, r := range f.Outputs {
				rt.pending[r.ID] = r
			}
		case "ack":
			for _, id := range f.AckIDs {
				delete(rt.pending, id)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	_ = maxSeq // WAL sequence is informational; frame order is the log order.

	return rt, nil
}

// Joiner exposes the underlying state machine (benchmarks and direct probes).
func (rt *Runtime) Joiner() *Joiner { return rt.joiner }

// Sink returns the configured output sink.
func (rt *Runtime) Sink() Sink { return rt.sink }

// MemorySink returns the bundled memory sink when no external sink was set.
func (rt *Runtime) MemorySink() *MemorySink { return rt.mem }

// Plan returns the active plan.
func (rt *Runtime) Plan() Plan { return rt.plan }

// WALPath returns the durable log path.
func (rt *Runtime) WALPath() string { return rt.wal.Path() }

// Checkpoint returns the last durably processed offset for a topic-partition.
func (rt *Runtime) Checkpoint(topic string, partition int) (int64, bool) {
	rt.cpMu.RLock()
	defer rt.cpMu.RUnlock()
	off, ok := rt.checkpoints[tpKey(topic, partition)]
	return off, ok
}

// NextOffset returns the offset a consumer should seek to after recovery:
// last durable offset + 1.
func (rt *Runtime) NextOffset(topic string, partition int) (int64, bool) {
	off, ok := rt.Checkpoint(topic, partition)
	if !ok {
		return 0, false
	}
	return off + 1, true
}

// Stats returns processing counters.
func (rt *Runtime) Stats() (events, results, commits int64) {
	return rt.eventsProcessed.Load(), rt.resultsEmitted.Load(), rt.commits.Load()
}

// Health returns the current lifecycle state.
func (rt *Runtime) Health() int32 { return rt.health.Load() }

// Healthy reports whether the runtime is in the serving state.
func (rt *Runtime) Healthy() bool { return rt.health.Load() == HealthHealthy }

// HealthStatus returns a stable string for logs/metrics.
func (rt *Runtime) HealthStatus() string {
	switch rt.health.Load() {
	case HealthHealthy:
		return "healthy"
	case HealthDraining:
		return "draining"
	case HealthStopped:
		return "stopped"
	default:
		return "starting"
	}
}

// MarkHealthy transitions starting -> healthy.
func (rt *Runtime) MarkHealthy() { rt.health.CompareAndSwap(HealthStarting, HealthHealthy) }

// BeginDrain flips the health probe to unhealthy immediately and marks the
// runtime draining. It is the first action of the shutdown sequence and is
// idempotent.
func (rt *Runtime) BeginDrain() {
	rt.health.Store(HealthDraining)
}

// HealthHandler returns an HTTP handler that answers 200 only while healthy
// and 503 as soon as draining/stopping begins.
func (rt *Runtime) HealthHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if rt.health.Load() == HealthHealthy {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"healthy"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": rt.HealthStatus()})
	}
}

// ProcessBatch applies an ordered batch of events, atomically commits state +
// checkpoint + output ledger to the WAL, publishes the results and records
// acknowledgements. The batch is the unit at which the source offset may be
// committed by the caller: only a nil error means everything up to the batch
// is durable and delivered (or safely queued for retry).
//
// Events within a batch must belong to one topic-partition and be in offset
// order for the streaming path; the API tolerates mixed batches for tests.
func (rt *Runtime) ProcessBatch(ctx context.Context, events []Event) ([]Result, error) {
	if len(events) == 0 {
		return nil, nil
	}
	if rt.closed.Load() {
		return nil, ErrSinkClosed
	}

	var allResults []Result
	var allEntries []Entry
	cps := make(map[string]int64)

	for i := range events {
		ev := events[i]
		res, entries := rt.joiner.Apply(ev)
		allResults = append(allResults, res...)
		allEntries = append(allEntries, entries...)
		cps[tpKey(ev.Topic, ev.Partition)] = ev.Offset
		rt.eventsProcessed.Add(1)
	}

	frame := Frame{
		Type:        "commit",
		Checkpoints: cps,
		Entries:     allEntries,
		Outputs:     allResults,
	}
	if _, err := rt.wal.Append(frame); err != nil {
		return nil, fmt.Errorf("join: durable commit failed: %w", err)
	}
	rt.commits.Add(1)

	rt.cpMu.Lock()
	for k, off := range cps {
		if off > rt.checkpoints[k] {
			rt.checkpoints[k] = off
		}
	}
	rt.cpMu.Unlock()

	// Register outputs as pending before delivery so a crash at any point is
	// reconciled by WAL replay + FlushPending.
	rt.pendMu.Lock()
	for _, r := range allResults {
		rt.pending[r.ID] = r
	}
	rt.pendMu.Unlock()

	delivered, failed := rt.publishResults(ctx, allResults)
	rt.resultsEmitted.Add(int64(len(allResults)))

	if len(failed) > 0 {
		// Ack the subset that reached the sink; keep the rest pending.
		if len(delivered) > 0 {
			_ = rt.appendAck(delivered)
		}
		return allResults, fmt.Errorf("join: publish failed for %d/%d results", len(failed), len(allResults))
	}
	if len(allResults) > 0 {
		if err := rt.appendAck(idsOf(allResults)); err != nil {
			// Ack durability failure: outputs stay pending in RAM and the WAL
			// commit already records them; recovery will republish safely.
			log.Printf("[join] warning: ack frame failed: %v", err)
		}
	}
	return allResults, nil
}

// publishResults delivers results sequentially. On error it stops at the first
// failure and returns the IDs successfully delivered before it.
func (rt *Runtime) publishResults(ctx context.Context, results []Result) (delivered []string, failed []Result) {
	pubCtx := ctx
	if rt.pubTimeout > 0 {
		var cancel context.CancelFunc
		pubCtx, cancel = context.WithTimeout(ctx, rt.pubTimeout)
		defer cancel()
	}
	for _, r := range results {
		if err := rt.sink.Publish(pubCtx, r); err != nil {
			return delivered, append(failed, r)
		}
		delivered = append(delivered, r.ID)
		rt.pendMu.Lock()
		delete(rt.pending, r.ID)
		rt.pendMu.Unlock()
	}
	return delivered, nil
}

func (rt *Runtime) appendAck(ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := rt.wal.Append(Frame{Type: "ack", AckIDs: ids})
	return err
}

// FlushPending republishes all outputs whose acknowledgement is not durable
// (notably after restart). It is safe to call repeatedly and is invoked by
// the Runner at startup and during shutdown draining.
func (rt *Runtime) FlushPending(ctx context.Context) error {
	// Serialize concurrent drains from the multiple topic Runners that share
	// one Runtime. The second caller then sees an empty pending map.
	rt.flushMu.Lock()
	defer rt.flushMu.Unlock()

	rt.pendMu.Lock()
	pending := make([]Result, 0, len(rt.pending))
	for _, r := range rt.pending {
		pending = append(pending, r)
	}
	rt.pendMu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].ID < pending[j].ID })

	var acked []string
	var lastErr error
	for _, r := range pending {
		if err := rt.sink.Publish(ctx, r); err != nil {
			lastErr = err
			continue
		}
		acked = append(acked, r.ID)
		rt.pendMu.Lock()
		delete(rt.pending, r.ID)
		rt.pendMu.Unlock()
	}
	if len(acked) > 0 {
		if err := rt.appendAck(acked); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

// PendingCount returns the number of outputs awaiting acknowledgement.
func (rt *Runtime) PendingCount() int {
	rt.pendMu.Lock()
	defer rt.pendMu.Unlock()
	return len(rt.pending)
}

// Close transitions to stopped and closes a sink owned by the runtime. The WAL
// uses per-frame file handles and needs no close. It is idempotent.
func (rt *Runtime) Close() error {
	var err error
	rt.closeOnce.Do(func() {
		rt.health.Store(HealthStopped)
		rt.closed.Store(true)
		if rt.mem != nil {
			err = rt.mem.Close()
		}
	})
	return err
}

func idsOf(rs []Result) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}
