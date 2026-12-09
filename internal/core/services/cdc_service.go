package services

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/core/ports"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
)

type CDCServiceConfig struct {
	ParallelSinks  bool
	ExcludedTables map[string]struct{}
	// StallBackoffInitial and StallBackoffMax pace the retries of a batch
	// held in a sink lane for an unavailable sink (defaults 1s and 30s).
	StallBackoffInitial time.Duration
	StallBackoffMax     time.Duration
	// LaneDepth bounds how many batches one sink lane may buffer (the batch it
	// is applying plus waiting ones). It caps resident memory during an outage
	// and is the point at which a stalled sink applies backpressure to reading.
	LaneDepth int
}

// defaultLaneDepth keeps a stalled lane's buffered units small and bounded:
// even a long outage grows no queue beyond this, so memory stays flat while
// healthy lanes continue.
const defaultLaneDepth = 8

type cdcService struct {
	config    CDCServiceConfig
	walReader ports.WALReader
	registry  ports.SinkRegistry
	logger    *slog.Logger
	stalls    *stalls
	shutdown  chan struct{}
	stopOnce  sync.Once

	laneCtx    context.Context
	laneCancel context.CancelFunc
	lanes      []*lane

	// Frontier (min applied sequence across lanes) bookkeeping.
	frontMu    sync.Mutex
	frontier   uint64
	applied    []uint64 // per-lane highest applied sequence
	frontierCh chan uint64
	// batchSizes maps sequence -> event count for units still in flight, so
	// the in-flight gauge is decremented as the frontier passes each unit.
	batchSizes map[uint64]int
}

type CDCServiceParams struct {
	WALReader ports.WALReader
	Registry  ports.SinkRegistry
	Logger    *slog.Logger
	Config    CDCServiceConfig
}

func NewCDCService(params CDCServiceParams) ports.CDCService {
	cfg := params.Config
	if cfg.StallBackoffInitial <= 0 {
		cfg.StallBackoffInitial = time.Second
	}
	if cfg.StallBackoffMax < cfg.StallBackoffInitial {
		cfg.StallBackoffMax = max(30*time.Second, cfg.StallBackoffInitial)
	}
	if cfg.LaneDepth < 1 {
		cfg.LaneDepth = defaultLaneDepth
	}
	laneCtx, laneCancel := context.WithCancel(context.Background())
	logger := params.Logger.With(slog.String("component", "cdc_service"))
	return &cdcService{
		config:     cfg,
		walReader:  params.WALReader,
		registry:   params.Registry,
		logger:     logger,
		stalls:     newStalls(logger),
		shutdown:   make(chan struct{}),
		laneCtx:    laneCtx,
		laneCancel: laneCancel,
		frontierCh: make(chan uint64, 1),
		batchSizes: make(map[uint64]int),
	}
}

// Stalls lists the sinks whose lanes the pipeline is waiting for.
func (s *cdcService) Stalls() []domain.SinkStall {
	sinks := s.registry.All()
	order := make([]string, len(sinks))
	for i, sink := range sinks {
		order[i] = sink.Name()
	}
	return s.stalls.list(order)
}

func (s *cdcService) Start(ctx context.Context) error {
	sinks := s.registry.All()
	sinkNames := make([]string, len(sinks))
	for i, sink := range sinks {
		sinkNames[i] = sink.Name()
	}

	excludedTables := make([]string, 0, len(s.config.ExcludedTables))
	for table := range s.config.ExcludedTables {
		excludedTables = append(excludedTables, table)
	}

	s.logger.Info("starting CDC service",
		slog.Bool("parallel_sinks", s.config.ParallelSinks),
		slog.Int("sink_count", len(sinks)),
		slog.Any("sinks", sinkNames),
		slog.Int("lane_depth", s.config.LaneDepth),
		slog.Int("excluded_table_count", len(excludedTables)),
		slog.Any("excluded_tables", excludedTables),
	)

	s.logger.Debug("initializing sinks")
	if err := s.registry.InitializeAll(ctx); err != nil {
		s.logger.Error("failed to initialize sinks", slog.String("error", err.Error()))
		return err
	}
	s.logger.Info("all sinks initialized", slog.Int("count", len(sinks)))
	metrics.ActiveSinks.Set(float64(len(sinks)))

	s.startLanes(sinks)

	return s.walReader.Start(ctx, s)
}

// startLanes builds one ordered delivery lane per sink. Each lane reports its
// applied sequence through noteApplied, which recomputes the shared frontier.
func (s *cdcService) startLanes(sinks []domain.Sink) {
	s.applied = make([]uint64, len(sinks))
	s.lanes = make([]*lane, len(sinks))
	for i, sink := range sinks {
		idx := i
		l := newLane(sink, s.config.LaneDepth, s.config, s.logger, s.stalls, s.shutdown, s.laneCtx,
			func(seq uint64) { s.noteApplied(idx, seq) })
		s.lanes[i] = l
		l.start()
	}
}

// noteApplied records that lane idx applied through seq and, when the minimum
// across all lanes advances, publishes the new frontier. Lane workers call it
// in their own sequence order; taking the min keeps the global frontier
// gap-free. The channel is capacity 1 and is drained before send, so a slow
// reader never blocks delivery.
func (s *cdcService) noteApplied(idx int, seq uint64) {
	var advanced bool
	var frontier uint64
	var settled []uint64

	s.frontMu.Lock()
	if seq > s.applied[idx] {
		s.applied[idx] = seq
	}
	frontier = s.applied[0]
	for _, v := range s.applied[1:] {
		if v < frontier {
			frontier = v
		}
	}
	if frontier > s.frontier {
		// Every unit up to frontier is now applied by every lane: retire their
		// in-flight accounting.
		for n := s.frontier + 1; n <= frontier; n++ {
			if size, ok := s.batchSizes[n]; ok {
				settled = append(settled, n)
				metrics.InFlightEvents.Sub(float64(size))
			}
		}
		for _, n := range settled {
			delete(s.batchSizes, n)
		}
		s.frontier = frontier
		advanced = true
	}
	s.frontMu.Unlock()

	if advanced {
		s.publishFrontier(frontier)
	}
}

// publishFrontier signals a frontier advance, coalescing with an unread value.
func (s *cdcService) publishFrontier(frontier uint64) {
	select {
	case <-s.frontierCh:
	default:
	}
	s.frontierCh <- frontier
}

// Frontier exposes the highest sequence every lane has applied.
func (s *cdcService) Frontier() <-chan uint64 { return s.frontierCh }

// Dispatch admits one ordered unit (dropping excluded tables), accounts its
// in-flight size and fans it out to every sink lane. The events slice is
// shared read-only across lanes (no per-sink copy). It returns once every lane
// has accepted the unit into its bounded queue, or an error when shutdown
// intervenes; a healthy lane keeps draining even while another lane is
// stalled. A unit admitted away entirely (excluded tables, or no sinks) is
// retired at once so the reader's frontier and position confirmation keep
// moving.
func (s *cdcService) Dispatch(ctx context.Context, seq uint64, raw []domain.CDCEvent) error {
	events := s.admit(raw)

	select {
	case <-s.shutdown:
		return domain.ErrShuttingDown
	default:
	}

	if len(events) > 0 {
		metrics.BatchSize.Observe(float64(len(events)))
		metrics.InFlightEvents.Add(float64(len(events)))
		s.frontMu.Lock()
		s.batchSizes[seq] = len(events)
		s.frontMu.Unlock()
	}

	if len(s.lanes) == 0 {
		if len(events) > 0 {
			s.logger.Warn("no sinks registered, events will not be persisted",
				slog.Int("events", len(events)))
		}
		s.retireUnit(seq, len(events))
		return nil
	}

	if len(events) == 0 {
		// Every event was excluded: nothing reaches the lanes, settle at once.
		s.retireUnit(seq, 0)
		return nil
	}

	unit := laneUnit{seq: seq, events: events}
	for _, lane := range s.lanes {
		if !lane.offer(ctx, unit) {
			s.forgetUnit(seq, len(events))
			return domain.ErrShuttingDown
		}
	}
	return nil
}

// forgetUnit drops in-flight/bookkeeping for a unit the lanes never accepted.
func (s *cdcService) forgetUnit(seq uint64, size int) {
	s.frontMu.Lock()
	if _, ok := s.batchSizes[seq]; ok {
		delete(s.batchSizes, seq)
		metrics.InFlightEvents.Sub(float64(size))
	}
	s.frontMu.Unlock()
}

// retireUnit advances accounting for a unit with no sink work (no sinks, or
// fully excluded), keeping the frontier and in-flight gauge consistent.
func (s *cdcService) retireUnit(seq uint64, size int) {
	var advanced bool
	var frontier uint64
	s.frontMu.Lock()
	if _, ok := s.batchSizes[seq]; ok {
		delete(s.batchSizes, seq)
		if size > 0 {
			metrics.InFlightEvents.Sub(float64(size))
		}
	}
	if seq > s.frontier {
		s.frontier = seq
		frontier = seq
		advanced = true
	}
	s.frontMu.Unlock()
	if advanced {
		s.publishFrontier(frontier)
	}
}

func (s *cdcService) Stop(ctx context.Context) error {
	s.logger.Info("stopping CDC service")
	s.stopOnce.Do(func() { close(s.shutdown) })

	// Cancel any in-flight sink Process and stop lane backoff waits so a held
	// batch ends within the stop budget instead of sleeping out a backoff.
	s.laneCancel()

	done := make(chan struct{})
	go func() {
		for _, lane := range s.lanes {
			lane.close()
		}
		close(done)
	}()

	select {
	case <-done:
		s.logger.Debug("all in-flight deliveries completed or abandoned")
	case <-ctx.Done():
		s.logger.Warn("shutdown timeout exceeded, some deliveries may still be finishing")
	}

	// No sink may be reported as waiting once delivery has stopped.
	s.stalls.clearAll()

	if err := s.walReader.Stop(ctx); err != nil {
		s.logger.Error("failed to stop WAL reader", slog.String("error", err.Error()))
	}

	s.logger.Debug("shutting down sinks")
	if err := s.registry.ShutdownAll(ctx); err != nil {
		s.logger.Error("failed to shutdown sinks", slog.String("error", err.Error()))
		return err
	}

	s.logger.Info("CDC service stopped")
	return nil
}

type tableOp struct {
	schema, table, op string
}

// admit counts the batch per table and operation and drops events of
// excluded tables, copying only when something is dropped.
func (s *cdcService) admit(events []domain.CDCEvent) []domain.CDCEvent {
	received := make(map[tableOp]int, 4)
	excluded := make(map[tableOp]int)
	kept := events
	copied := false

	for i := range events {
		e := &events[i]
		key := tableOp{e.Schema, e.Table, e.Operation.String()}
		received[key]++

		if s.isTableExcluded(e.Schema, e.Table) {
			excluded[tableOp{schema: e.Schema, table: e.Table}]++
			if !copied {
				kept = append(make([]domain.CDCEvent, 0, len(events)), events[:i]...)
				copied = true
			}
			continue
		}
		if copied {
			kept = append(kept, *e)
		}
	}

	for k, n := range received {
		metrics.EventsReceived.WithLabelValues(k.schema, k.table, k.op).Add(float64(n))
	}
	for k, n := range excluded {
		metrics.EventsExcluded.WithLabelValues(k.schema, k.table).Add(float64(n))
	}
	return kept
}

// ProcessBatch delivers one batch synchronously to every sink and returns
// each sink's result. It is the request/response form for direct callers; the
// streaming path uses per-sink lanes (Dispatch) so an unavailable sink cannot
// block the others. Each sink is attempted independently, so an outage in one
// never delays the others.
func (s *cdcService) ProcessBatch(ctx context.Context, events []domain.CDCEvent) []domain.SinkResult {
	sinks := s.registry.All()
	results := make([]domain.SinkResult, len(sinks))

	if len(sinks) == 0 {
		s.logger.Warn("no sinks registered, events will not be persisted",
			slog.Int("events", len(events)),
		)
		return results
	}

	var wg sync.WaitGroup
	for i, sink := range sinks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = s.processSinkSync(ctx, sink, events)
		}()
	}
	wg.Wait()

	return results
}

// processSinkSync delivers a batch to one sink, holding it through an
// unavailable period exactly as a lane would (resuming after a partial apply),
// but bounded by the passed context rather than a lane's lifecycle.
func (s *cdcService) processSinkSync(
	ctx context.Context,
	sink domain.Sink,
	events []domain.CDCEvent,
) domain.SinkResult {
	start := time.Now()
	done, err := deliver(ctx, sink, events)
	if domain.IsUnavailable(err) {
		err = s.holdSync(ctx, sink, events[done:], err)
	} else if err == nil {
		s.stalls.clear(sink.Name())
	}
	duration := time.Since(start)

	metrics.SinkBatchDuration.WithLabelValues(sink.Name()).Observe(duration.Seconds())
	if err != nil {
		metrics.EventsProcessed.WithLabelValues(sink.Name(), "failure").Add(float64(len(events)))
		metrics.SinkErrors.WithLabelValues(sink.Name(), classifyError(err)).Inc()
	} else {
		metrics.EventsProcessed.WithLabelValues(sink.Name(), "success").Add(float64(len(events)))
	}

	return domain.SinkResult{
		SinkName: sink.Name(),
		Success:  err == nil,
		Error:    err,
		Duration: duration,
	}
}

// holdSync keeps delivering to an unavailable sink with exponential backoff
// until it takes the remainder, fails for a non-availability reason, or the
// context ends. Pieces already delivered are not re-sent.
func (s *cdcService) holdSync(
	ctx context.Context,
	sink domain.Sink,
	events []domain.CDCEvent,
	err error,
) error {
	name := sink.Name()
	backoff := s.config.StallBackoffInitial
	for {
		s.stalls.record(name, 1, err)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-s.shutdown:
			timer.Stop()
			return err
		case <-timer.C:
		}
		backoff = min(backoff*2, s.config.StallBackoffMax)

		var done int
		done, err = deliver(ctx, sink, events)
		if !domain.IsUnavailable(err) {
			if err == nil {
				s.stalls.clear(name)
			}
			return err
		}
		events = events[done:]
	}
}

// deliver hands the batch over in pieces no larger than the sink's own
// delivery unit, in order, stopping at the first failure. It reports how
// many events were delivered before the failure.
func deliver(ctx context.Context, sink domain.Sink, events []domain.CDCEvent) (int, error) {
	limit := domain.MaxBatchEvents(sink)
	if limit <= 0 || len(events) <= limit {
		if err := sink.Process(ctx, events); err != nil {
			return 0, err
		}
		return len(events), nil
	}
	for start := 0; start < len(events); start += limit {
		if err := sink.Process(ctx, events[start:min(start+limit, len(events))]); err != nil {
			return start, err
		}
	}
	return len(events), nil
}

func classifyError(err error) string {
	switch {
	case errors.Is(err, domain.ErrCircuitOpen):
		return "circuit_open"
	case domain.IsPermanent(err):
		return "permanent"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case domain.IsUnavailable(err):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other"
	}
}

func (s *cdcService) isTableExcluded(schema, table string) bool {
	if len(s.config.ExcludedTables) == 0 {
		return false
	}

	if _, ok := s.config.ExcludedTables[table]; ok {
		return true
	}
	_, ok := s.config.ExcludedTables[schema+"."+table]
	return ok
}

// Compile-time assertion that the service satisfies the streaming dispatcher.
var _ ports.BatchDispatcher = (*cdcService)(nil)
