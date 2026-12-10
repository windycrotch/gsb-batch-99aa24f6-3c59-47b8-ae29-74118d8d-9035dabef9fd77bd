package tango

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Sentinel errors returned by the lifecycle methods.
var (
	// ErrNoProducer is returned by Start when no producer channel was set.
	ErrNoProducer = errors.New("producer channel is nil: cannot start stages without a producer")
	// ErrNoStages is returned by Start when no stages were configured.
	ErrNoStages = errors.New("no stages found: cannot start without stages")
	// ErrAlreadyRunning is returned by Start while a previous run has not
	// finished yet.
	ErrAlreadyRunning = errors.New("tango is already running")
	// ErrStopped is reported through the accomplished callback for messages
	// that had entered the pipeline but could not be handed to the first
	// stage because Stop was requested. They are explicit failures rather
	// than silently dropped messages.
	ErrStopped = errors.New("pipeline stopped before the message could be processed")
)

// StageError wraps the error returned by a single stage so the callback can
// observe which stage failed, on which message, and why. Use errors.As to
// extract it from the error handed to the accomplished callback.
type StageError struct {
	stage   int
	message interface{}
	err     error
}

func (e *StageError) Error() string {
	return fmt.Sprintf("stage %d failed: %v", e.stage, e.err)
}

func (e *StageError) Unwrap() error { return e.err }

// Stage returns the 1-based index of the stage that failed.
func (e *StageError) Stage() int { return e.stage }

// Message returns the input message that the failing stage rejected.
func (e *StageError) Message() interface{} { return e.message }

// Tango is a multi-stage processing pipeline with real backpressure,
// per-message error isolation and a graceful, programmatic shutdown.
//
// Lifecycle:
//
//	t := NewTango()
//	t.SetStages(stages)
//	t.SetProducerChannel(in)
//	t.OnProcessed(cb)
//	go func() { t.Stop() }()  // request shutdown at any time
//	err := t.Start()          // blocks until every accepted message has a
//	                          // terminal callback and all workers exited
//
// Start is synchronous: it returns only after the producer channel is closed
// or Stop was requested, all messages already accepted have been processed to
// completion (or reported as failed), and every internal goroutine has
// stopped. The same instance can then be Start-ed again; nothing has to be
// rebuilt. Stop is idempotent and safe to call concurrently with anything.
type Tango struct {
	stages          []Stage
	producerChannel chan interface{}
	onAccomplished  AccomplishedCallback

	// Lifecycle state. state plus stateMu make Start/Stop/restart
	// deterministic; stopCh is closed at most once per run through stopOnce,
	// so concurrent or repeated Stop calls can never double-close.
	stateMu  sync.Mutex
	state    atomic.Int32
	stopCh   chan struct{}
	stopOnce sync.Once

	// Per-run coordination, all (re)allocated in Start:
	// doneChans[i] is closed once no new input can ever reach stage i;
	// stageWg[i] tracks stage i's worker goroutines; producerDone is closed
	// by the producer pump when it exits. The watcher cascade waits on
	// stageWg (actual worker exit), never on doneChans alone, so no stage is
	// told to drain while an upstream worker can still send to it.
	doneChans    []chan struct{}
	stageWg      []sync.WaitGroup
	producerDone chan struct{}

	// inflight counts messages accepted from the producer channel that do
	// not yet have a terminal callback. Start waits on it, which guarantees
	// every accepted message gets an outcome before Start returns.
	inflight sync.WaitGroup
	// workers tracks every goroutine of one run (pump, watchers, workers).
	workers sync.WaitGroup

	// accepted counts messages actually taken from the producer channel
	// during the latest (or current) run. Every accepted message receives
	// exactly one terminal callback, so accepted == success+failure.
	accepted atomic.Int64
}

// Accepted returns the number of messages taken from the producer channel
// during the current or most recent run.
func (t *Tango) Accepted() int64 { return t.accepted.Load() }

const (
	stateIdle    int32 = 0 // never started, or fully stopped and reusable
	stateRunning int32 = 1 // a run is active
)

// NewTango creates an empty pipeline. Configure it with SetStages,
// SetProducerChannel and OnProcessed, then call Start.
func NewTango() *Tango {
	return &Tango{}
}

// SetProducerChannel configures the channel Tango consumes messages from.
// The caller owns the channel and is responsible for closing it when no more
// messages will be produced; Tango never closes it.
func (t *Tango) SetProducerChannel(producerChannel chan interface{}) {
	t.producerChannel = producerChannel
}

// SetStages configures the processing stages in order.
func (t *Tango) SetStages(stages []Stage) {
	if len(stages) == 0 {
		panic("cannot set empty stages")
	}
	t.stages = stages
}

// AppendStage adds a stage after the currently configured ones.
func (t *Tango) AppendStage(stage Stage) {
	t.stages = append(t.stages, stage)
}

// OnProcessed registers the callback invoked once, with success or failure,
// for every message that enters the pipeline.
func (t *Tango) OnProcessed(callback AccomplishedCallback) {
	t.onAccomplished = callback
}

// Start runs the pipeline and blocks until it has fully drained.
//
// It returns nil when the run completed: either the producer channel was
// closed and every message was processed, or Stop was requested and every
// message already in the pipeline got a terminal callback. It returns
// ErrAlreadyRunning if a run is active, or ErrNoProducer / ErrNoStages when
// mandatory configuration is missing. After Start returns the instance is
// idle and may be started again.
func (t *Tango) Start() error {
	if t.producerChannel == nil {
		return ErrNoProducer
	}
	if len(t.stages) == 0 {
		return ErrNoStages
	}

	t.stateMu.Lock()
	if t.state.Load() == stateRunning {
		t.stateMu.Unlock()
		return ErrAlreadyRunning
	}

	// Fresh per-run coordination primitives. Nothing is closed twice:
	// stopCh closes exactly once via stopOnce, the internal done/producer
	// channels are brand new per run, and caller-supplied stage channels are
	// never closed by Tango at all.
	stageCount := len(t.stages)
	t.stopCh = make(chan struct{})
	t.stopOnce = sync.Once{}
	t.producerDone = make(chan struct{})
	t.doneChans = make([]chan struct{}, stageCount)
	t.stageWg = make([]sync.WaitGroup, stageCount)
	t.inflight = sync.WaitGroup{}
	t.workers = sync.WaitGroup{}
	t.accepted.Store(0)

	stageChans := make([]chan interface{}, stageCount)
	for i := range t.stages {
		t.doneChans[i] = make(chan struct{})
		if t.stages[i].Channel != nil {
			stageChans[i] = t.stages[i].Channel
		} else {
			stageChans[i] = make(chan interface{})
		}
	}

	t.state.Store(stateRunning)
	t.stateMu.Unlock()

	// Stage workers: one per stage by default.
	for i := range t.stages {
		workerCount := t.stages[i].Workers
		if workerCount < 1 {
			workerCount = 1
		}
		t.stageWg[i].Add(workerCount)
		t.workers.Add(workerCount)
		for w := 0; w < workerCount; w++ {
			go t.runStage(i, stageChans)
		}
	}

	// One watcher per stage propagates the "no more input can arrive"
	// signal only after the upstream side has fully exited.
	t.workers.Add(stageCount)
	for i := range t.stages {
		go t.watchStage(i)
	}

	// Producer pump.
	t.workers.Add(1)
	go t.runProducer(stageChans[0])

	// Drain: no goroutine may still be running, and every accepted message
	// must have its single terminal callback fired.
	t.workers.Wait()
	t.inflight.Wait()

	t.stateMu.Lock()
	t.state.Store(stateIdle)
	t.stateMu.Unlock()
	return nil
}

// Stop requests a graceful shutdown. It never blocks and is idempotent:
// repeated calls, calls before Start and calls after a run finished are all
// safe no-ops. After Stop, no new messages are accepted; messages already
// taken from the producer channel are processed to completion or reported
// with ErrStopped, and Start returns once that drain is finished (bounded
// only by work already in flight).
func (t *Tango) Stop() {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	if t.state.Load() != stateRunning {
		return
	}
	t.stopOnce.Do(func() {
		close(t.stopCh)
	})
}

// runProducer pumps messages from the caller-owned producer channel into the
// first stage. Backpressure is structural: the handoff is a plain channel
// send, so when the first stage is saturated this goroutine blocks on the
// send and simply stops reading from the producer channel — no timers, no
// retries, no unbounded intermediate buffer.
func (t *Tango) runProducer(firstStage chan interface{}) {
	defer t.workers.Done()
	defer close(t.producerDone)

	for {
		select {
		case <-t.stopCh:
			// Shutdown requested: stop accepting anything new. Messages
			// already tracked in inflight keep draining through the stages.
			return
		case msg, ok := <-t.producerChannel:
			if !ok {
				// Producer closed its channel: natural end of input. The
				// watcher cascade lets every stage drain on its own.
				return
			}

			// The message is now Tango's responsibility and must receive
			// exactly one terminal callback.
			t.inflight.Add(1)
			t.accepted.Add(1)

			// Race-aware handoff: stop and "first stage ready" may fire at
			// the same moment. We never force a send after stopping; if the
			// stop wins (including a select tie), the message gets an
			// explicit ErrStopped outcome instead of being stranded.
			select {
			case firstStage <- msg:
			case <-t.stopCh:
				// One last deterministic, non-blocking attempt in case a
				// worker is already parked on this exact handoff. There is
				// no timed wait and no forced re-send: if it cannot be
				// accepted immediately, honor the stop.
				select {
				case firstStage <- msg:
				default:
					t.finish(nil, ErrStopped)
				}
			}
		}
	}
}

// watchStage closes stage index's done channel once its upstream can no
// longer send anything: the producer pump for stage 0, or all of the
// previous stage's workers for later stages.
func (t *Tango) watchStage(index int) {
	defer t.workers.Done()

	if index == 0 {
		<-t.producerDone
	} else {
		t.stageWg[index-1].Wait()
	}
	close(t.doneChans[index])
}

// runStage is the body of one stage worker goroutine.
func (t *Tango) runStage(index int, stageChans []chan interface{}) {
	defer t.workers.Done()
	defer t.stageWg[index].Done()

	in := stageChans[index]
	done := t.doneChans[index]
	stage := t.stages[index]
	last := index == len(t.stages)-1

	for {
		select {
		case <-done:
			// Upstream has fully exited, so no new sends can happen. Drain
			// anything already buffered (including messages handed over
			// concurrently with the done signal) before exiting, so no
			// accepted message is ever stranded.
			if !t.drainStage(index, stage, in, stageChans, last) {
				return
			}
		case msg, ok := <-in:
			if !ok {
				// Caller closed a stage channel they own; nothing more can
				// arrive on it.
				return
			}
			t.processOne(index, stage, msg, stageChans, last)
		}
	}
}

// drainStage non-blockingly processes messages already buffered in a stage's
// input channel after its upstream exited. It returns false when the channel
// is empty and the worker should terminate, true when another loop is needed.
func (t *Tango) drainStage(index int, stage Stage, in chan interface{}, stageChans []chan interface{}, last bool) bool {
	select {
	case msg, ok := <-in:
		if !ok {
			return false
		}
		t.processOne(index, stage, msg, stageChans, last)
		return true
	default:
		return false
	}
}

// processOne applies the stage function to one message and routes the
// outcome: success goes to the next stage (or to the callback on the last
// stage); a function error or panic finishes the message as a failure. Every
// path terminates in exactly one t.finish call, either here or in a
// downstream stage, so each message gets exactly one callback.
func (t *Tango) processOne(index int, stage Stage, msg interface{}, stageChans []chan interface{}, last bool) {
	result, err := t.safeCall(stage.Function, msg)
	if err != nil {
		// Error isolation: this message fails, the worker keeps running and
		// subsequent messages are unaffected. The process is never
		// terminated.
		t.finish(nil, &StageError{stage: index + 1, message: msg, err: err})
		return
	}

	if last {
		t.finish(result, nil)
		return
	}

	// Plain blocking handoff. It cannot deadlock on shutdown: this stage's
	// watcher only fires after the current worker (and its peers) exit, and
	// the next stage's workers only exit after draining everything buffered,
	// so a receiver is guaranteed to exist until every in-flight send lands.
	stageChans[index+1] <- result
}

// safeCall invokes a stage function, converting a nil function into identity
// passthrough and a panic into a regular error so that a faulty stage can
// never crash the hosting process.
func (t *Tango) safeCall(fn func(interface{}) (interface{}, error), msg interface{}) (result interface{}, err error) {
	if fn == nil {
		return msg, nil
	}
	defer func() {
		if r := recover(); r != nil {
			result = nil
			err = fmt.Errorf("stage function panicked: %v", r)
		}
	}()
	return fn(msg)
}

// finish is the single terminal path for every accepted message: it fires the
// accomplished callback (if registered) and releases the inflight slot,
// guaranteeing at-most-once callback invocation per message.
func (t *Tango) finish(result interface{}, err error) {
	if t.onAccomplished != nil {
		t.onAccomplished(result, err)
	}
	t.inflight.Done()
}
