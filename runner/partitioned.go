package runner

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/hugolhafner/go-streams/errorhandler"
	"github.com/hugolhafner/go-streams/kafka"
	"github.com/hugolhafner/go-streams/logger"
	streamsotel "github.com/hugolhafner/go-streams/otel"
	"github.com/hugolhafner/go-streams/task"
	"github.com/hugolhafner/go-streams/topology"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
)

var _ Runner = (*PartitionedRunner)(nil)
var _ kafka.RebalanceCallback = (*PartitionedRunner)(nil)

// PartitionedRunner processes records in parallel, with one goroutine per partition
type PartitionedRunner struct {
	consumer    kafka.Consumer
	producer    kafka.Producer
	taskManager task.Manager
	topology    *topology.Topology

	errorHandler errorhandler.Handler
	config       PartitionedConfig

	// workers holds the current worker per assigned partition. A worker is
	// immutable for one assignment generation and is removed on revocation.
	workers map[kafka.TopicPartition]*partitionWorker
	mu      sync.RWMutex

	// bpMu guards the backpressure lifecycle state. Each assigned partition has
	// exactly one *backpressureState for its current assignment generation.
	// Pointer identity fences a poll iteration that raced a rebalance: an old
	// generation's dispatch can no longer re-create pause state or call Pause
	// after the partition was revoked/reassigned.
	bpMu         sync.Mutex
	backpressure map[kafka.TopicPartition]*backpressureState

	// capacityCh is signaled by backpressured workers when their queue drains
	// to resumeDepth, waking drainLoop without waiting for the next poll
	capacityCh chan struct{}

	errCh chan error

	runCtx    context.Context
	runCancel context.CancelFunc

	logger    logger.Logger
	telemetry *streamsotel.Telemetry

	observableRegs []metric.Registration
}

// backpressureState is the pause -> stage -> drain -> resume state machine for
// one partition assignment. A fresh instance is created on every assignment
// and deleted on revocation, so state never leaks across rebalance generations.
type backpressureState struct {
	tp     kafka.TopicPartition
	worker *partitionWorker

	// pending is the FIFO staging buffer of records that were pulled from the
	// consumer but could not be accepted into the worker channel yet.
	pending []kafka.ConsumerRecord

	// paused is true while partition fetching is paused and the state is
	// draining. Each false->true transition issues exactly one consumer Pause
	// and each true->false transition exactly one Resume.
	paused bool
}

// NewPartitionedRunner creates a factory function for PartitionedRunner
func NewPartitionedRunner(opts ...PartitionedOption) Factory {
	config := defaultPartitionedConfig()
	for _, opt := range opts {
		opt.applyPartitioned(&config)
	}

	return func(
		t *topology.Topology,
		f task.Factory,
		consumer kafka.Consumer,
		producer kafka.Producer,
		telemetry *streamsotel.Telemetry,
	) (Runner, error) {
		l := config.Logger.With("component", "runner", "runner", "partitioned")

		return &PartitionedRunner{
			consumer:    consumer,
			producer:    producer,
			taskManager: task.NewManager(f, producer, config.Logger),
			topology:    t,
			errorHandler: errorhandler.NewPhaseRouter(
				config.ErrorHandler, config.SerdeErrorHandler,
				config.ProcessingErrorHandler, config.ProductionErrorHandler,
			),
			config:       config,
			workers:      make(map[kafka.TopicPartition]*partitionWorker),
			backpressure: make(map[kafka.TopicPartition]*backpressureState),
			capacityCh:   make(chan struct{}, 1),
			errCh:        make(chan error, 1),
			logger:       l,
			telemetry:    telemetry,
		}, nil
	}
}

func (r *PartitionedRunner) registerObservables() error {
	if err := r.registerDepthGauge(r.telemetry.PartitionedQueueDepth, r.WorkerQueueDepths); err != nil {
		return err
	}

	return r.registerDepthGauge(r.telemetry.PartitionedPausedDepth, r.PendingDepths)
}

func (r *PartitionedRunner) registerDepthGauge(
	gauge metric.Int64ObservableGauge, depths func() map[kafka.TopicPartition]int,
) error {
	reg, err := r.telemetry.RegisterCallback(
		func(_ context.Context, observer metric.Observer) error {
			for tp, depth := range depths() {
				observer.ObserveInt64(
					gauge, int64(depth), metric.WithAttributes(
						semconv.MessagingDestinationName(tp.Topic),
						semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(tp.Partition), 10)),
					),
				)
			}

			return nil
		}, gauge,
	)
	if err != nil {
		return err
	}

	r.observableRegs = append(r.observableRegs, reg)

	return nil
}

// Run starts the partitioned runner and blocks until the context is cancelled
// or a fatal error occurs.
func (r *PartitionedRunner) Run(ctx context.Context) error {
	defer r.shutdown()

	var cancel context.CancelFunc
	r.runCtx, cancel = context.WithCancel(ctx)
	r.runCancel = cancel
	defer cancel()

	if err := r.registerObservables(); err != nil {
		return fmt.Errorf("failed to register telemetry observables: %w", err)
	}

	topics := r.topology.SourceTopics()
	if err := r.consumer.Subscribe(topics, r); err != nil {
		return fmt.Errorf("failed to subscribe to topics: %w", err)
	}

	go r.drainLoop(r.runCtx)

	r.logger.Info("Partitioned runner started", "topics", topics)

	return runPollLoop(ctx, r.logger, r.errCh, r.config.PollErrorBackoff, r.doPoll)
}

func (r *PartitionedRunner) doPoll(ctx context.Context) error {
	// process pending before new Poll
	r.dispatchPending(ctx)

	tel := r.telemetry
	pollStart := time.Now()

	var receiveSpan trace.Span
	ctx, receiveSpan = tel.Tracer.Start(
		ctx, "receive",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingOperationTypeReceive,
		),
	)
	records, err := r.consumer.Poll(ctx)

	if err != nil {
		receiveSpan.RecordError(err)
		receiveSpan.End()

		tel.PollDuration.Record(
			ctx, time.Since(pollStart).Seconds(), metric.WithAttributes(
				streamsotel.AttrPollStatus.String(streamsotel.StatusError),
			),
		)
		return fmt.Errorf("%w: %w", ErrPoll, err)
	}

	tel.PollDuration.Record(
		ctx, time.Since(pollStart).Seconds(), metric.WithAttributes(
			streamsotel.AttrPollStatus.String(streamsotel.StatusSuccess),
		),
	)
	tel.PollRecords.Record(ctx, int64(len(records)))

	receiveSpan.SetAttributes(semconv.MessagingBatchMessageCount(len(records)))
	receiveSpan.End()

	if len(records) == 0 {
		r.logger.Debug("No records received from poll")
		return nil
	}

	r.logger.Debug("Polled records", "count", len(records))

	for _, record := range records {
		tel.MessagesConsumed.Add(
			ctx, 1, metric.WithAttributes(
				semconv.MessagingDestinationName(record.Topic),
				semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(record.Partition), 10)),
			),
		)
		r.dispatchRecord(ctx, record)
	}

	return nil
}

// dispatchRecord routes one polled record through its partition's backpressure
// state machine. Holding bpMu across the submit-and-transition decision makes
// the pause decision atomic with revocation's state deletion: a poll
// iteration that loses the race with a rebalance either sees the current
// generation or no state at all, and can never re-create pause state for a
// revoked generation.
func (r *PartitionedRunner) dispatchRecord(ctx context.Context, record kafka.ConsumerRecord) {
	tp := record.TopicPartition()

	r.bpMu.Lock()
	state := r.backpressure[tp]
	if state == nil {
		r.bpMu.Unlock()
		r.logger.Warn(
			"No backpressure state for partition, may have been rebalanced",
			"topic", tp.Topic,
			"partition", tp.Partition,
		)
		return
	}
	worker := state.worker

	// While paused, every record of this generation is staged FIFO; the
	// consumer fetch is already paused so this buffer only receives the
	// remainder of the in-flight poll batch.
	if state.paused {
		state.pending = append(state.pending, record)
		r.bpMu.Unlock()
		return
	}

	// TrySubmit is non-blocking; calling it under bpMu keeps the
	// "queue full -> enter paused" transition serialized against revoke.
	if worker.TrySubmit(ctx, record) {
		r.bpMu.Unlock()
		return
	}

	// Queue is full: enter the paused phase for this generation exactly once
	// per episode and stage the triggering record.
	state.paused = true
	state.pending = append(state.pending, record)
	worker.setBackpressured(true)
	r.consumer.PausePartitions(tp)
	r.bpMu.Unlock()

	// Re-check capacity in case the worker drained to the watermark before the
	// backpressured flag was set (it won't signal again until its next dequeue).
	worker.notifyCapacity()

	r.recordBackpressureEvent(ctx, tp, streamsotel.BackpressureEventPaused)
	r.logger.Warn(
		"Paused partition due to backpressure",
		"topic", tp.Topic,
		"partition", tp.Partition,
	)
}

// dispatchPending flushes staged records for paused partitions and resumes
// those whose staging buffer is fully drained and whose worker queue is at or
// below the resume watermark.
func (r *PartitionedRunner) dispatchPending(ctx context.Context) {
	for _, tp := range r.flushPending(ctx) {
		r.recordBackpressureEvent(ctx, tp, streamsotel.BackpressureEventResumed)
		r.logger.Info(
			"Resumed partition after backpressure drain",
			"topic", tp.Topic,
			"partition", tp.Partition,
		)
	}
}

// flushPending advances every paused generation: staged records are moved
// FIFO into the worker queue as slots allow; a partition resumes only once
// all staged records are accepted AND the worker queue depth is at or below
// the resume watermark (hysteresis). It returns the partitions resumed.
func (r *PartitionedRunner) flushPending(ctx context.Context) []kafka.TopicPartition {
	r.bpMu.Lock()
	defer r.bpMu.Unlock()

	var resumed []kafka.TopicPartition

	for tp, state := range r.backpressure {
		if !state.paused {
			continue
		}

		for len(state.pending) > 0 {
			if !state.worker.TrySubmit(ctx, state.pending[0]) {
				break
			}
			state.pending = state.pending[1:]
		}

		// Staging not fully flushed yet, or the worker queue is still above the
		// watermark: stay paused so no new records are fetched.
		if len(state.pending) > 0 || !state.worker.atResumeWatermark() {
			continue
		}

		// Single authoritative resume transition for this episode.
		state.paused = false
		state.worker.setBackpressured(false)
		r.consumer.ResumePartitions(tp)
		resumed = append(resumed, tp)
	}

	return resumed
}

// drainLoop dispatches pendingRecords records when a backpressured worker
// signals capacity, decoupling from the poll loop to allow for delay free
// catching up
func (r *PartitionedRunner) drainLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.capacityCh:
			r.dispatchPending(ctx)
		}
	}
}

func (r *PartitionedRunner) recordBackpressureEvent(ctx context.Context, tp kafka.TopicPartition, event string) {
	r.telemetry.BackpressureEvents.Add(
		ctx, 1, metric.WithAttributes(
			semconv.MessagingDestinationName(tp.Topic),
			semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(tp.Partition), 10)),
			streamsotel.AttrBackpressureEvent.String(event),
		),
	)
}

func (r *PartitionedRunner) getWorker(tp kafka.TopicPartition) (*partitionWorker, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	worker, ok := r.workers[tp]
	return worker, ok
}

func (r *PartitionedRunner) OnAssigned(ctx context.Context, partitions []kafka.TopicPartition) {
	r.logger.Info("Partitions assigned", "partitions", partitions)

	r.telemetry.RebalanceCount.Add(
		ctx, 1, metric.WithAttributes(
			streamsotel.AttrRebalanceType.String(streamsotel.RebalanceTypeAssigned),
		),
	)

	if err := r.taskManager.CreateTasks(partitions); err != nil {
		r.logger.Error("Failed to create tasks for assigned partitions", "error", err)
		emitError(r.errCh, r.logger, fmt.Errorf("failed to create tasks: %w", err))
		return
	}

	r.telemetry.TasksActive.Add(
		ctx, int64(len(partitions)), metric.WithAttributes(
			streamsotel.AttrRunnerType.String(streamsotel.RunnerTypePartitioned),
		),
	)

	r.mu.Lock()
	defer r.mu.Unlock()

	for _, tp := range partitions {
		if _, exists := r.workers[tp]; exists {
			r.logger.Warn("Worker already exists for partition", "partition", tp)
			continue
		}

		t, ok := r.taskManager.TaskFor(tp)
		if !ok {
			r.logger.Error("No task found for partition after creation", "partition", tp)
			continue
		}

		worker := newPartitionWorker(
			tp,
			t,
			r.consumer,
			r.producer,
			r.errorHandler,
			r.config.ChannelBufferSize,
			int(r.config.ResumeThreshold*float64(r.config.ChannelBufferSize)),
			r.capacityCh,
			r.config.WorkerShutdownTimeout,
			r.errCh,
			r.logger,
			r.telemetry,
		)

		r.workers[tp] = worker

		// Fresh backpressure generation: empty staging buffer and not paused.
		// Any state left by a previous assignment is replaced here, so a
		// re-assigned partition starts with a clean pause/drain lifecycle.
		r.bpMu.Lock()
		r.backpressure[tp] = &backpressureState{tp: tp, worker: worker}
		r.bpMu.Unlock()

		// Make sure partition fetching is resumed in case a previous generation
		// left the consumer paused (or the pause raced the revocation). This is
		// a no-op when the partition was not paused.
		r.consumer.ResumePartitions(tp)

		worker.Start(r.runCtx)

		r.logger.Debug("Started worker for partition", "partition", tp)
	}
}

func (r *PartitionedRunner) OnRevoked(ctx context.Context, partitions []kafka.TopicPartition) {
	r.logger.Info("Partitions revoked", "partitions", partitions)

	// Fence this ownership generation FIRST: delete the backpressure state
	// (staged records + paused marker). Any poll iteration still dispatching
	// for the old generation then finds no state and cannot re-create paused
	// state or issue a stale Pause after revocation.
	r.bpMu.Lock()
	for _, tp := range partitions {
		delete(r.backpressure, tp)
	}
	r.bpMu.Unlock()

	// Clear the consumer-side pause marker too, so that if the partition is
	// re-assigned to this runner (or the client reuses its pause set) fetching
	// starts immediately instead of waiting for a resume that never comes.
	r.consumer.ResumePartitions(partitions...)

	r.mu.Lock()
	workersToStop := make([]*partitionWorker, 0, len(partitions))
	for _, tp := range partitions {
		if worker, exists := r.workers[tp]; exists {
			worker.Stop()
			workersToStop = append(workersToStop, worker)
		}
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	for _, worker := range workersToStop {
		wg.Add(1)
		go func(w *partitionWorker) {
			defer wg.Done()
			if err := w.WaitForStop(r.config.WorkerShutdownTimeout); err != nil {
				r.logger.Warn(
					"Timeout waiting for worker to stop",
					"partition", w.Partition(),
					"error", err,
				)
			}
		}(worker)
	}
	wg.Wait()

	commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := r.consumer.Commit(commitCtx); err != nil {
		r.logger.Error("Failed to commit offsets on revoke", "error", err)
	}

	if err := r.taskManager.CloseTasks(partitions); err != nil {
		r.logger.Error("Failed to close tasks for revoked partitions", "error", err)
	}

	if err := r.taskManager.DeleteTasks(partitions); err != nil {
		r.logger.Error("Failed to delete tasks for revoked partitions", "error", err)
	}

	r.telemetry.TasksActive.Add(
		ctx, -int64(len(partitions)), metric.WithAttributes(
			streamsotel.AttrRunnerType.String(streamsotel.RunnerTypePartitioned),
		),
	)
	r.telemetry.RebalanceCount.Add(
		ctx, 1, metric.WithAttributes(
			streamsotel.AttrRebalanceType.String(streamsotel.RebalanceTypeRevoked),
		),
	)

	r.mu.Lock()
	for _, tp := range partitions {
		delete(r.workers, tp)
	}
	r.mu.Unlock()

	r.logger.Debug("Completed handling partition revocation")
}

// shutdown gracefully stops all workers and commits final offsets
func (r *PartitionedRunner) shutdown() {
	r.logger.Info("Shutting down partitioned runner")

	// Ensure the worker context is cancelled so every worker enters its bounded
	// drain path. The Run context cancel is normally already invoked by its
	// deferred cancel; this is idempotent and makes shutdown self-contained.
	if r.runCancel != nil {
		r.runCancel()
	}

	// Drop staged (never submitted/processed) records. Their offsets were never
	// marked, so the final commit only covers records the workers actually
	// processed and marked while draining their channels.
	r.bpMu.Lock()
	r.backpressure = make(map[kafka.TopicPartition]*backpressureState)
	r.bpMu.Unlock()

	r.mu.RLock()
	allWorkers := make([]*partitionWorker, 0, len(r.workers))
	for _, worker := range r.workers {
		allWorkers = append(allWorkers, worker)
	}
	r.mu.RUnlock()

	// wait for workers to drain and exit
	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for _, worker := range allWorkers {
			wg.Add(1)
			go func(w *partitionWorker) {
				defer wg.Done()
				_ = w.WaitForStop(r.config.WorkerShutdownTimeout)
			}(worker)
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		r.logger.Debug("All workers stopped")
	case <-time.After(r.config.DrainTimeout):
		r.logger.Warn("Timeout waiting for workers to stop during shutdown")
	}

	commitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := r.consumer.Commit(commitCtx); err != nil {
		r.logger.Error("Failed to commit offsets during shutdown", "error", err)
	}

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer flushCancel()

	if err := r.producer.Flush(flushCtx); err != nil {
		r.logger.Error("Failed to flush producer during shutdown", "error", err)
	}

	if err := r.taskManager.Close(); err != nil {
		r.logger.Error("Failed to close task manager", "error", err)
	}

	for _, reg := range r.observableRegs {
		if err := reg.Unregister(); err != nil {
			r.logger.Error("Failed to unregister telemetry observable", "error", err)
		}
	}

	r.logger.Info("Partitioned runner shutdown complete")
}

// WorkerCount returns the number of active partition workers
func (r *PartitionedRunner) WorkerCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.workers)
}

// WorkerQueueDepths returns the queue depth for each partition worker
func (r *PartitionedRunner) WorkerQueueDepths() map[kafka.TopicPartition]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	depths := make(map[kafka.TopicPartition]int, len(r.workers))
	for tp, worker := range r.workers {
		depths[tp] = worker.QueueDepth()
	}
	return depths
}

// PendingDepths returns the number of staged (not yet queued) records per
// partition. Partitions with an empty staging buffer are omitted.
func (r *PartitionedRunner) PendingDepths() map[kafka.TopicPartition]int {
	r.bpMu.Lock()
	defer r.bpMu.Unlock()

	depths := make(map[kafka.TopicPartition]int)
	for tp, state := range r.backpressure {
		if n := len(state.pending); n > 0 {
			depths[tp] = n
		}
	}
	return depths
}

// PausedPartitions returns the set of partitions currently paused due to backpressure
func (r *PartitionedRunner) PausedPartitions() []kafka.TopicPartition {
	r.bpMu.Lock()
	defer r.bpMu.Unlock()

	result := make([]kafka.TopicPartition, 0)
	for tp, state := range r.backpressure {
		if state.paused {
			result = append(result, tp)
		}
	}
	return result
}
