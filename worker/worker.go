package worker

import (
	"errors"
	"fmt"
	"sync"

	"github.com/asticode/go-astibob"
	"github.com/asticode/go-astibob/delivery"
	"github.com/asticode/go-astikit"
	"github.com/asticode/go-astiws"
)

type Options struct {
	Index    astibob.ServerOptions `toml:"index"`
	Server   astibob.ServerOptions `toml:"server"`
	Delivery delivery.Policy       `toml:"delivery"`
}

type Worker struct {
	cw   *astiws.Client
	d    *astibob.Dispatcher
	dd   *delivery.Dedup   // Receiver-side idempotency cache for retried deliveries
	dm   *delivery.Manager // Reliable cross-worker delivery manager
	ds   map[int]OnDone    // On done callbacks indexed by message id
	id   int
	l    astikit.SeverityLogger
	ls   map[string]map[string]map[string]bool // Worker's listenables indexed by worker --> runnable --> message
	md   *sync.Mutex                           // Locks ds
	mi   *sync.Mutex                           // Locks id
	ml   *sync.Mutex                           // Locks ls
	mo   *sync.Mutex                           // Locks ols
	mr   *sync.Mutex                           // Locks rs
	mu   *sync.Mutex                           // Locks us
	mw   *sync.Mutex                           // Locks ws
	name string
	o    Options
	ols  map[string]map[string]map[string]bool // Other workers listenables indexed by runnable --> worker --> message
	rs   map[string]astibob.Runnable
	us   map[string]bool // UI messages names indexed by message
	w    *astikit.Worker
	ws   map[string]*worker
}

// New creates a new worker
func New(name string, o Options, l astikit.StdLogger) (w *Worker) {
	// Create worker
	w = &Worker{
		cw:   astiws.NewClient(astiws.ClientConfiguration{}, l),
		dd:   delivery.NewDedup(0, 0),
		ds:   make(map[int]OnDone),
		l:    astikit.AdaptStdLogger(l),
		ls:   make(map[string]map[string]map[string]bool),
		md:   &sync.Mutex{},
		mi:   &sync.Mutex{},
		ml:   &sync.Mutex{},
		mo:   &sync.Mutex{},
		mr:   &sync.Mutex{},
		mu:   &sync.Mutex{},
		mw:   &sync.Mutex{},
		name: name,
		o:    o,
		ols:  make(map[string]map[string]map[string]bool),
		rs:   make(map[string]astibob.Runnable),
		us:   make(map[string]bool),
		w:    astikit.NewWorker(astikit.WorkerOptions{Logger: l}),
		ws:   make(map[string]*worker),
	}

	// Create reliable delivery manager
	w.dm = delivery.NewManager(delivery.Options{
		Policy: o.Delivery,
		Logger: l,
	})

	// Create dispatcher
	w.d = astibob.NewDispatcher(w.w.Context(), w.w.NewTask, w.l)

	// Add websocket message handler
	w.cw.SetMessageHandler(w.handleIndexMessage)

	// Add dispatcher handlers
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.ListenablesRegisterMessage)}, w.registerListenables)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.RunnableDoneMessage)}, w.doneMessage)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.RunnableStartMessage)}, w.startRunnableFromMessage)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.RunnableStopMessage)}, w.stopRunnableFromMessage)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.UIMessageNamesAddMessage)}, w.addUIMessageNames)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.UIMessageNamesDeleteMessage)}, w.deleteUIMessageNames)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerRegisteredMessage)}, w.registerWorker)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerDisconnectedMessage)}, w.unregisterWorker)
	w.d.On(astibob.DispatchConditions{Name: astikit.StrPtr(astibob.WorkerWelcomeMessage)}, w.finishRegistration)
	w.d.On(astibob.DispatchConditions{To: &astibob.Identifier{Type: astibob.IndexIdentifierType}}, w.sendMessageToIndex)
	w.d.On(astibob.DispatchConditions{To: &astibob.Identifier{Type: astibob.UIIdentifierType}}, w.sendMessageToUI)
	w.d.On(astibob.DispatchConditions{To: &astibob.Identifier{Types: map[string]bool{
		astibob.RunnableIdentifierType: true, // Example: Cmds
		astibob.WorkerIdentifierType:   true, // Example: Events
	}}}, w.sendMessageToWorker)
	return
}

// HandleSignals handles signals
func (w *Worker) HandleSignals() {
	w.w.HandleSignals()
}

// Wait waits for the index to be stopped
func (w *Worker) Wait() {
	w.w.Wait()
}

// On makes sure to handle messages with specific conditions
func (w *Worker) On(c astibob.DispatchConditions, h astibob.MessageHandler) {
	w.d.On(c, h)
}

// Close closes the worker properly
func (w *Worker) Close() error {
	var errs []error

	// Close cancels retries waiting in backoff and aborts in-flight HTTP
	// requests, then waits for every active Send to unwind. After this no
	// delivery goroutine writes to the network.
	if w.dm != nil {
		if err := w.dm.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	// Cancel the root context so reconnect loops and background tasks stop
	// before the websocket client is closed. Stop is idempotent, so this is
	// safe after signal handling stopped the worker.
	w.w.Stop()

	// Close dispatcher
	w.d.Close()

	// Close client
	if w.cw != nil {
		if err := w.cw.Close(); err != nil {
			errs = append(errs, fmt.Errorf("worker: closing client failed: %w", err))
		}
	}

	return errors.Join(errs...)
}

// Delivery exposes the reliable delivery manager (mainly for tests and
// integrations that drive liveness or send directly).
func (w *Worker) Delivery() *delivery.Manager { return w.dm }

func (w *Worker) workerIdentifier() *astibob.Identifier {
	return astibob.NewWorkerIdentifier(w.name)
}

func (w *Worker) runnableIdentifier(name string) *astibob.Identifier {
	return astibob.NewRunnableIdentifier(name, w.name)
}

type worker struct {
	addr string
	mr   *sync.Mutex // Locks rs
	name string
	rs   map[string]astibob.RunnableMessage
}

func newWorker(i astibob.Worker) (w *worker) {
	// Create
	w = &worker{
		addr: i.Addr,
		mr:   &sync.Mutex{},
		name: i.Name,
		rs:   make(map[string]astibob.RunnableMessage),
	}

	// Loop through runnables
	for _, r := range i.Runnables {
		w.rs[r.Name] = r
	}
	return
}

func (w *Worker) sendMessageToWorker(m *astibob.Message) (err error) {
	// Get from worker
	fw := m.From.WorkerName()

	// Only send message from the current worker
	if fw != w.name {
		return
	}

	// Invalid to
	if m.To == nil {
		// A malformed message is a caller bug, not an offline target.
		w.notifyDoneFailure(m.ID)
		err = fmt.Errorf("worker: no to")
		return
	}

	// Resolve targets under the registry lock. The snapshot (name + address)
	// is handed to the delivery manager which re-checks liveness atomically
	// before every attempt, so a concurrent unregister can never route a
	// request to a removed worker.
	var targets []delivery.Target

	// Explicit target
	tw := m.To.WorkerName()
	if tw != "" {
		// Only send message to other workers
		if tw == w.name {
			return
		}

		// Get worker
		w.mw.Lock()
		mw, ok := w.ws[tw]
		w.mw.Unlock()

		// No worker
		if !ok {
			// The registry no longer knows this target (unregistered after a
			// disconnect). Treat it as offline: no network request is made.
			if m.ID > 0 {
				w.notifyDoneFailure(m.ID)
			}
			err = fmt.Errorf("worker: worker %s doesn't exist: %w", tw, delivery.ErrTargetOffline)
			return
		}

		// Append
		targets = append(targets, delivery.Target{Name: mw.name, Addr: mw.addr})
	} else {
		// Broadcast: loop through every known other worker.
		w.mw.Lock()
		for _, mw := range w.ws {
			if mw.name == w.name {
				continue
			}
			targets = append(targets, delivery.Target{Name: mw.name, Addr: mw.addr})
		}
		w.mw.Unlock()
	}

	// Deliver to each target with confirmed, bounded-retry semantics.
	var errs []error
	for _, t := range targets {
		// Log
		w.l.Debugf("worker: sending message %s to worker %s", m.Name, t.Name)

		// The delivery manager owns retry/backoff, cancellation and liveness.
		sendErr := w.dm.Send(w.w.Context(), t.Name, m)
		if sendErr != nil {
			sendErr = fmt.Errorf("worker: reliable delivery to worker %s failed: %w", t.Name, sendErr)
			w.l.Error(sendErr)
			errs = append(errs, sendErr)

			// If the caller registered an OnDone callback (SendMessage with
			// OnDone), the transport failure is the definitive result: surface
			// it as a failed done callback instead of leaving the caller
			// waiting for a RunnableDone that will never come.
			w.notifyDoneFailure(m.ID)
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return
}

// notifyDoneFailure invokes and removes the OnDone callback registered for a
// message id when reliable transport fails terminally. It is a no-op for
// messages without an id or without a callback.
func (w *Worker) notifyDoneFailure(id int) {
	if id <= 0 {
		return
	}

	// Get and remove callback under the callback lock
	w.md.Lock()
	c, ok := w.ds[id]
	if ok {
		delete(w.ds, id)
	}
	w.md.Unlock()

	// No callback
	if !ok || c == nil {
		return
	}

	// Report failure to the caller
	if err := c(false); err != nil {
		w.l.Error(fmt.Errorf("worker: on done (transport failure) failed: %w", err))
	}
}
