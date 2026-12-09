package pipeline

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/mysql_source"
	"github.com/vnvo/prensio/pipeline/transform"
)

// Status is the lifecycle state of a CDCPipeline.
type Status int32

const (
	// StatusRunning means the source and processor goroutines are active.
	StatusRunning Status = iota
	// StatusStopped means the pipeline was stopped by an external shutdown
	// (signal, manager stop, test Close).
	StatusStopped
	// StatusFailed means the pipeline exhausted its retry/error budget and
	// stopped itself because it could not make safe progress.
	StatusFailed
)

func (s Status) String() string {
	switch s {
	case StatusRunning:
		return "running"
	case StatusStopped:
		return "stopped"
	case StatusFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// shutdownWait is the upper bound for waiting on the processor goroutine
// during teardown. All blocking operations are context/deadline bounded, so
// this is a safety net rather than the normal path.
const shutdownWait = 20 * time.Second

// Dependency seams. Production wires the concrete MySQL/Kafka/state
// implementations; tests inject fakes to exercise the delivery lifecycle
// deterministically without Docker.

type eventSource interface {
	Init(lastGtid string) error
	Run(ctx context.Context) error
	Close()
	Query(query string) (*mysql.Result, error)
}

type eventSink interface {
	Write(msgs []cdc_event.CDCEvent, ctx context.Context) error
	Close() error
}

type stateStore interface {
	Save(ctx context.Context, gtid string) error
	Gtid() string
	Close() error
}

// CDCPipeline wires one MySQL source -> transform -> Kafka sink -> Kafka
// state topic. All event processing for a pipeline happens on a single
// processor goroutine, which is what guarantees ordering and makes retry
// semantics straightforward.
type CDCPipeline struct {
	name   string
	config *config.CDCConfig

	state  stateStore
	source eventSource
	transf *transform.Transform
	sink   eventSink

	rawEventCh chan cdc_event.CDCEvent

	// Lifecycle context owns the pipeline's shutdown signal. It is created in
	// the constructor so Close() is safe even if Run has not started yet.
	ctx    context.Context
	cancel context.CancelFunc

	wg       *sync.WaitGroup
	runDone  chan struct{} // closed once Run has fully returned
	procDone chan struct{} // closed when the processor goroutine exits

	status     int32 // accessed atomically via atomic.LoadInt32/StoreInt32
	runStarted int32 // set to 1 once Run enters
	errMu      *sync.Mutex
	termErr    error

	initErr error
}

// NewCDCPipeline creates a pipeline for the given configuration. The optional
// WaitGroup argument is accepted for compatibility with the original
// constructor signature but is no longer used for internal accounting: each
// pipeline owns its goroutine WaitGroup and the manager tracks the Run
// goroutine separately.
//
// The constructor never panics on infrastructure setup failures; such errors
// are returned by Init so the manager can isolate the pipeline. Configuration
// errors in user-supplied transform scripts still surface from
// transform.NewTransform at construction time as before.
func NewCDCPipeline(name string, conf *config.CDCConfig, _ ...*sync.WaitGroup) CDCPipeline {
	rawEventCh := make(chan cdc_event.CDCEvent)

	p := newCDCPipeline(name, conf, rawEventCh)

	st, err := NewStateTracker(name, conf)
	if err != nil {
		log.Errorf("[%s] state tracker initialization failed: %v", name, err)
		p.initErr = fmt.Errorf("state tracker: %w", err)
	} else {
		p.state = st
	}

	mys, err := mysql_source.NewMySQLBinlogSource(conf, rawEventCh)
	if err != nil {
		log.Errorf("[%s] mysql source initialization failed: %v", name, err)
		p.initErr = combineInitErr(p.initErr, fmt.Errorf("mysql source: %w", err))
	}
	src := mys
	p.source = &src

	trn, err := transform.NewTransform(conf)
	if err != nil {
		log.Errorf("[%s] transform initialization failed: %v", name, err)
		p.initErr = combineInitErr(p.initErr, fmt.Errorf("transform: %w", err))
	}
	p.transf = trn

	p.sink = NewCDCKafkaSink(&conf.KafkaSink)

	return *p
}

// newCDCPipeline builds the pipeline skeleton with its lifecycle channels.
// Tests in package pipeline use it to inject fakes.
func newCDCPipeline(name string, conf *config.CDCConfig, ch chan cdc_event.CDCEvent) *CDCPipeline {
	ctx, cancel := context.WithCancel(context.Background())
	return &CDCPipeline{
		name:       name,
		config:     conf,
		rawEventCh: ch,
		ctx:        ctx,
		cancel:     cancel,
		wg:         &sync.WaitGroup{},
		runDone:    make(chan struct{}),
		procDone:   make(chan struct{}),
		errMu:      &sync.Mutex{},
		status:     int32(StatusRunning),
	}
}

func combineInitErr(a, b error) error {
	if a == nil {
		return b
	}
	return fmt.Errorf("%w; %v", a, b)
}

// Init restores the persisted GTID and prepares the source.
func (cdc *CDCPipeline) Init() error {
	if cdc.initErr != nil {
		return cdc.initErr
	}
	gtid := ""
	if cdc.state != nil {
		gtid = cdc.state.Gtid()
	}
	if err := cdc.source.Init(gtid); err != nil {
		return fmt.Errorf("source init: %w", err)
	}
	return nil
}

// Status returns the pipeline's current lifecycle status.
func (cdc *CDCPipeline) Status() Status {
	return Status(atomic.LoadInt32(&cdc.status))
}

// Err returns the terminal error that caused a StatusFailed stop, if any.
func (cdc *CDCPipeline) Err() error {
	cdc.errMu.Lock()
	defer cdc.errMu.Unlock()
	return cdc.termErr
}

// Run starts the source and the single event processor and blocks until the
// pipeline has fully stopped and all its goroutines and connections are
// released. It returns the terminal failure error when the pipeline stopped
// because its retry budget was exhausted.
//
// parentCtx is typically the manager's root context (canceled on process
// shutdown); the pipeline also has its own cancellable context used by
// Close and by self-termination.
func (cdc *CDCPipeline) Run(parentCtx context.Context) error {
	atomic.StoreInt32(&cdc.runStarted, 1)
	defer close(cdc.runDone)

	// Link external cancellation to the pipeline lifecycle context. The
	// linker goroutine exits when Run returns, so it cannot leak.
	linkDone := make(chan struct{})
	go func() {
		select {
		case <-parentCtx.Done():
			cdc.cancel()
		case <-linkDone:
		}
	}()
	defer close(linkDone)

	cdc.wg.Add(1)
	go func() {
		defer cdc.wg.Done()
		if err := cdc.source.Run(cdc.ctx); err != nil {
			if cdc.ctx.Err() == nil {
				log.Errorf("[%s] mysql source exited with error: %v", cdc.name, err)
				cdc.terminate(fmt.Errorf("mysql source: %w", err))
			} else {
				log.Infof("[%s] mysql source stopped: %v", cdc.name, err)
			}
		}
	}()

	cdc.wg.Add(1)
	go func() {
		defer cdc.wg.Done()
		cdc.processEvents()
	}()

	// Lifecycle supervisor: wait for a stop request (external Close / parent
	// cancel / self-termination from the processor or source), then perform
	// ordered teardown exactly once.
	<-cdc.ctx.Done()
	cdc.teardown()

	cdc.wg.Wait()
	return cdc.Err()
}

// teardown quiesces the processor, closes the source (which unblocks canal's
// event loop and any handler send), then closes the Kafka sink and state
// connections once no goroutine is using them.
func (cdc *CDCPipeline) teardown() {
	// The processor observes cdc.ctx and aborts in-flight ctx-aware calls.
	// Wait for it to leave processOne before closing the clients it uses.
	select {
	case <-cdc.procDone:
	case <-time.After(shutdownWait):
		log.Errorf("[%s] processor did not exit within %s; proceeding with connection close",
			cdc.name, shutdownWait)
	}
	cdc.closeResources()
}

// closeResources releases the pipeline's external MySQL and Kafka connections.
// The concrete implementations are idempotent (sync.Once / nil checks).
func (cdc *CDCPipeline) closeResources() {
	if cdc.source != nil {
		cdc.source.Close()
	}
	if cdc.sink != nil {
		if err := cdc.sink.Close(); err != nil {
			log.Warnf("[%s] sink close: %v", cdc.name, err)
		}
	}
	if cdc.state != nil {
		if err := cdc.state.Close(); err != nil {
			log.Warnf("[%s] state close: %v", cdc.name, err)
		}
	}
}

// Close requests a graceful stop and waits until Run has released all
// resources. It is safe to call from tests, signal handlers, or the manager.
// If Run was never started (e.g. Init failed), it releases any resources the
// constructor acquired directly.
func (cdc *CDCPipeline) Close() {
	if cdc == nil {
		return
	}
	// A self-terminated pipeline keeps StatusFailed; only an external stop
	// transitions Running -> Stopped.
	atomic.CompareAndSwapInt32(&cdc.status, int32(StatusRunning), int32(StatusStopped))
	cdc.cancel()

	if atomic.LoadInt32(&cdc.runStarted) == 0 {
		// Run was never started (e.g. Init failed in the manager): the Run
		// supervisor's teardown will not run, so release any connections the
		// constructor/Init acquired here.
		cdc.closeResources()
		return
	}

	select {
	case <-cdc.runDone:
	case <-time.After(shutdownWait + 5*time.Second):
		log.Errorf("[%s] Close timed out waiting for pipeline Run to finish", cdc.name)
	}
}

// terminate records a terminal failure and cancels the lifecycle context;
// the Run supervisor then runs teardown and the manager observes the failure
// via Run's return value / Status.
func (cdc *CDCPipeline) terminate(cause error) {
	cdc.errMu.Lock()
	if cdc.termErr == nil {
		cdc.termErr = cause
	}
	cdc.errMu.Unlock()
	atomic.StoreInt32(&cdc.status, int32(StatusFailed))
	log.Errorf("[%s] pipeline entering terminal stopped state: %v", cdc.name, cause)
	cdc.cancel()
}

// processEvents is the single sequential worker for the pipeline.
func (cdc *CDCPipeline) processEvents() {
	defer close(cdc.procDone)

	for {
		select {
		case <-cdc.ctx.Done():
			log.Infof("[%s] processor stopping: context canceled", cdc.name)
			return
		case event, ok := <-cdc.rawEventCh:
			if !ok {
				log.Infof("[%s] event channel closed; processor stopping", cdc.name)
				return
			}
			cdc.processOne(event)
			if cdc.ctx.Err() != nil {
				return
			}
		}
	}
}

// processOne handles exactly one event end-to-end. Ordering is guaranteed
// because this method is invoked only from the single processor loop and all
// retries happen inline before the next event is received.
func (cdc *CDCPipeline) processOne(e cdc_event.CDCEvent) {
	tStart := time.Now()

	verdict, err := cdc.transf.Apply(&e)
	log.Debugf("[%s] transform duration(us)=%d", cdc.name, time.Since(tStart).Microseconds())
	if err != nil {
		log.Errorf("[%s] transform failed for %s.%s: %v", cdc.name, e.Schema, e.Table, err)
		cdc.terminate(fmt.Errorf("transform %s.%s: %w", e.Schema, e.Table, err))
		return
	}

	gtid := e.GetGTID()
	if gtid == "" {
		// Without a GTID the pipeline cannot maintain its checkpoint
		// contract (resume would skip or replay blindly). Fail this pipeline
		// cleanly instead of panicking; the manager keeps siblings running.
		err := fmt.Errorf(
			"event %s.%s carries no GTID; enable gtid_mode=ON and enforce_gtid_consistency=ON on the MySQL source",
			e.Schema, e.Table)
		log.Errorf("[%s] %v", cdc.name, err)
		cdc.terminate(err)
		return
	}

	if verdict == transform.ACTION_DROP {
		// The transform explicitly discarded the event, so nothing is written
		// downstream. The GTID still marks consumed binlog position; persist
		// it so restarts do not replay the discarded transaction.
		if err := cdc.state.Save(cdc.ctx, gtid); err != nil {
			if cdc.ctx.Err() != nil {
				return
			}
			log.Errorf("[%s] checkpoint save for dropped event gtid=%s failed: %v", cdc.name, gtid, err)
			cdc.terminate(fmt.Errorf("state checkpoint after drop gtid=%s: %w", gtid, err))
		}
		return
	}

	// 1) Deliver downstream. The sink performs the bounded retry budget; a
	//    returned error here means the event was not confirmed.
	wStart := time.Now()
	if err := cdc.sink.Write([]cdc_event.CDCEvent{e}, cdc.ctx); err != nil {
		if cdc.ctx.Err() != nil {
			// Shutdown interrupted the retry sequence; not a budget failure.
			return
		}
		log.Errorf("[%s] sink write failed after the retry budget for %s.%s gtid=%s: %v",
			cdc.name, e.Schema, e.Table, gtid, err)
		cdc.terminate(fmt.Errorf("kafka write %s.%s gtid=%s: %w", e.Schema, e.Table, gtid, err))
		return
	}
	log.Debugf("[%s] read-to-write duration(us)=%d topic=%s",
		cdc.name, time.Since(wStart).Microseconds(), e.Kafka.Topic)

	// 2) Downstream has acknowledged the event. Only now persist the GTID.
	//    If the state write fails after its own budget, the checkpoint stays
	//    at the previous durable GTID and the pipeline stops; restart replays
	//    from that GTID without skipping the uncheckpointed event.
	if err := cdc.state.Save(cdc.ctx, gtid); err != nil {
		if cdc.ctx.Err() != nil {
			return
		}
		log.Errorf("[%s] state checkpoint write failed after confirmed delivery gtid=%s: %v",
			cdc.name, gtid, err)
		cdc.terminate(fmt.Errorf("state checkpoint gtid=%s: %w", gtid, err))
		return
	}
}

// Query runs an ad-hoc query against the pipeline's MySQL source (used by
// tests and diagnostics).
func (cdc *CDCPipeline) Query(query string) (*mysql.Result, error) {
	return cdc.source.Query(query)
}
