package index

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/asticode/go-astibob"
	"github.com/asticode/go-astiws"
	"github.com/gorilla/websocket"
	"github.com/julienschmidt/httprouter"
)

type worker struct {
	addr string
	// dead is atomically set to 1 once either the liveness prober or the
	// websocket disconnect listener declared this generation dead, so the two
	// detectors never emit duplicate disconnect broadcasts.
	dead int32
	mr   *sync.Mutex // Locks rs
	name string
	rs   map[string]astibob.RunnableMessage
	ws   *astiws.Client
}

func newWorker(i astibob.Worker, ws *astiws.Client) (w *worker) {
	// Create
	w = &worker{
		addr: i.Addr,
		mr:   &sync.Mutex{},
		name: i.Name,
		rs:   make(map[string]astibob.RunnableMessage),
		ws:   ws,
	}

	// Loop through runnables
	for _, r := range i.Runnables {
		w.rs[r.Name] = r
	}
	return
}

func (w *worker) toMessage() (o astibob.Worker) {
	// Lock
	w.mr.Lock()
	defer w.mr.Unlock()

	// Create worker
	o = astibob.Worker{
		Addr: w.addr,
		Name: w.name,
	}

	// Get keys
	var ks []string
	for n := range w.rs {
		ks = append(ks, n)
	}

	// Sort keys
	sort.Strings(ks)

	// Loop through keys
	for _, k := range ks {
		// Append
		o.Runnables = append(o.Runnables, w.rs[k])
	}
	return
}

func (i *Index) handleWorkerWebsocket(rw http.ResponseWriter, r *http.Request, p httprouter.Params) {
	if err := i.ww.ServeHTTP(rw, r, func(c *astiws.Client) error {
		c.SetMessageHandler(i.handleWorkerMessage(c))
		return nil
	}); err != nil {
		var e *websocket.CloseError
		if ok := errors.As(err, &e); !ok || e.Code != websocket.CloseNormalClosure {
			i.l.Error(fmt.Errorf("index: handling worker websocket failed: %w", err))
		}
		return
	}
}

func (i *Index) handleWorkerMessage(c *astiws.Client) astiws.MessageHandler {
	return func(p []byte) (err error) {
		// Log
		i.l.Debugf("index: handling worker message %s", p)

		// Unmarshal
		m := astibob.NewMessage()
		if err = json.Unmarshal(p, m); err != nil {
			err = fmt.Errorf("index: unmarshaling failed: %w", err)
			return
		}

		// When the worker registers, we need to register the client
		if m.Name == astibob.WorkerRegisterMessage && m.From.Name != nil {
			i.ww.RegisterClient(*m.From.Name, c)
		}

		// Dispatch
		i.d.Dispatch(m)
		return
	}
}

func (i *Index) sendMessageToWorker(m *astibob.Message) (err error) {
	// Only send messages coming from uis or index as it would create an endless loop if we'd send messages coming
	// from workers
	if m.From.Type == astibob.RunnableIdentifierType || m.From.Type == astibob.WorkerIdentifierType {
		return
	}

	// Invalid to
	if m.To == nil {
		err = errors.New("index: invalid to")
		return
	}

	// Get names
	var names []string
	if worker := m.To.WorkerName(); worker != "" {
		names = append(names, worker)
	}

	// Send message
	if err = sendMessage(i.l, m, "worker", i.ww, names...); err != nil {
		err = fmt.Errorf("index: sending message failed: %w", err)
		return
	}
	return
}

func (i *Index) addWorker(m *astibob.Message) (err error) {
	// Parse payload
	var mw astibob.Worker
	if mw, err = astibob.ParseWorkerRegisterPayload(m); err != nil {
		err = fmt.Errorf("index: parsing payload failed: %w", err)
		return
	}

	// Retrieve client
	c, ok := i.ww.Client(mw.Name)
	if !ok {
		err = fmt.Errorf("index: client %s doesn't exist", mw.Name)
		return
	}

	// Create worker
	w := newWorker(mw, c)

	// Update pool and remembered registration payload. A re-registration
	// always wins over a stale generation.
	i.mw.Lock()
	if prev, ok := i.ws[w.name]; ok {
		atomic.StoreInt32(&prev.dead, 1)
	}
	i.ws[w.name] = w
	i.reg[w.name] = mw
	i.mw.Unlock()

	// Start (or reset) active liveness probing for this worker endpoint.
	i.lm.add(w.name, w.addr)

	// Handle disconnect. The listener and the fast liveness prober converge on
	// the generation-aware teardown below so a worker failure is broadcast
	// exactly once and a stale connection from a previous registration cannot
	// tear down a newer re-registration.
	c.SetListener(astiws.EventNameDisconnect, func(cl *astiws.Client, _ string, _ json.RawMessage) (err error) {
		i.handleWorkerClientDisconnect(w, cl)
		return
	})

	// Log
	i.l.Infof("index: worker %s has registered", w.name)

	// Create welcome message
	if m, err = astibob.NewWorkerWelcomeMessage(
		*astibob.NewIndexIdentifier(),
		astibob.NewWorkerIdentifier(w.name),
		astibob.WelcomeWorker{
			UIMessageNames: i.uiMessageNames(),
			Workers:        i.workers(),
		},
	); err != nil {
		err = fmt.Errorf("index: creating welcome message failed: %w", err)
		return
	}

	// Dispatch
	i.d.Dispatch(m)

	// Create registered message
	if m, err = astibob.NewWorkerRegisteredMessage(
		*astibob.NewIndexIdentifier(),
		&astibob.Identifier{Types: map[string]bool{
			astibob.UIIdentifierType:     true,
			astibob.WorkerIdentifierType: true,
		}},
		mw,
	); err != nil {
		err = fmt.Errorf("index: creating registered message failed: %w", err)
		return
	}

	// Dispatch
	i.d.Dispatch(m)
	return
}

func (i *Index) delWorker(m *astibob.Message) (err error) {
	// Parse payload
	var name string
	if name, err = astibob.ParseWorkerDisconnectedPayload(m); err != nil {
		err = fmt.Errorf("index: parsing message payload failed: %w", err)
		return
	}

	// Update pool, but never delete a newer registration that replaced the
	// dead generation while the disconnect message was queued. The liveness
	// monitor keeps probing the endpoint so a recovery is noticed even if the
	// websocket reconnect is slow.
	i.mw.Lock()
	cur, ok := i.ws[name]
	if ok && atomic.LoadInt32(&cur.dead) == 0 {
		i.mw.Unlock()
		return
	}
	delete(i.ws, name)
	i.mw.Unlock()

	// The websocket client is intentionally left registered here. The genuine
	// websocket-disconnect path (handleWorkerClientDisconnect with its client)
	// already unregistered it, while a liveness-only failure must keep the
	// surviving connection so the endpoint recovery can restore this worker
	// without waiting for a full websocket reconnect.

	// Log
	i.l.Infof("index: worker %s has disconnected", name)
	return
}

// markWorkerDead transitions the specific worker generation to dead and
// removes it from the pool. It returns true only if w is still the current
// registration for its name and wins the dead CAS, ensuring the two detectors
// and stale connection callbacks produce a single teardown.
func (i *Index) markWorkerDead(w *worker) bool {
	i.mw.Lock()
	cur, ok := i.ws[w.name]
	if !ok || cur != w {
		i.mw.Unlock()
		return false
	}
	if !atomic.CompareAndSwapInt32(&w.dead, 0, 1) {
		i.mw.Unlock()
		return false
	}
	delete(i.ws, w.name)
	i.mw.Unlock()
	return true
}

// handleWorkerClientDisconnect is the shared teardown for a websocket
// disconnect (with its concrete client) and for the liveness prober death
// callback (which passes the current registration's client).
func (i *Index) handleWorkerClientDisconnect(w *worker, cl *astiws.Client) {
	// Drop the websocket client from the manager whenever this exact client is
	// the one currently registered, even if the generation was already
	// declared dead by the liveness prober. Otherwise a connection that dies
	// after an HTTP-only failure would stay registered and a later endpoint
	// recovery could wrongly resurrect a genuinely disconnected worker.
	if cl != nil {
		if cur, ok := i.ww.Client(w.name); ok && cur == cl {
			i.ww.UnregisterClient(w.name)
		}
	}

	if !i.markWorkerDead(w) {
		return
	}

	// Keep the endpoint registered in the liveness monitor but mark it dead
	// there: probes continue so a recovery is detected even if the websocket
	// reconnect is slow. A re-registration calls lm.add, which resets state.
	i.lm.markDead(w.name, w.addr)

	i.l.Infof("index: worker %s is considered offline", w.name)

	// Broadcast the disconnected event to the console UIs and all remaining
	// workers. The existing dispatcher handlers fan this out over websockets;
	// UIs remove the worker panel within the timing bound and workers remove
	// the target from their delivery registries.
	i.dispatchWorkerDisconnected(w.name)
}

// onLivenessDead is the liveness monitor callback for a failed worker.
func (i *Index) onLivenessDead(name string) {
	i.mw.Lock()
	w, ok := i.ws[name]
	i.mw.Unlock()
	if !ok {
		return
	}
	// Pass a nil client: the websocket may still be alive (for instance a
	// transient network blip), and dropping a live client would prevent the
	// endpoint recovery path from restoring this worker. A real websocket
	// disconnect is handled by its own listener.
	i.handleWorkerClientDisconnect(w, nil)
}

// onLivenessAlive is the liveness monitor callback when a dead endpoint
// answers probes again. If the websocket survived the blip the worker never
// re-registers on its own, so the remembered registration is republished to
// the console and the other workers here. If the websocket did drop, the
// worker's reconnect loop re-registers and this is a no-op.
func (i *Index) onLivenessAlive(name string) {
	i.mw.Lock()
	_, ok := i.ws[name]
	payload, remembered := i.reg[name]
	i.mw.Unlock()
	if ok || !remembered {
		return
	}

	// Only recover workers whose websocket survived the blip. A genuine
	// disconnect unregisters the client, and then recovery is driven by the
	// worker's own re-registration so the capability list always comes from
	// the live worker rather than a remembered copy.
	cur, ok := i.ww.Client(name)
	if !ok {
		i.l.Infof("index: worker %s endpoint is reachable again, waiting for re-registration", name)
		return
	}

	// Rebuild the pool entry for the surviving generation.
	w := newWorker(payload, cur)
	i.mw.Lock()
	i.ws[name] = w
	i.mw.Unlock()
	i.lm.add(name, payload.Addr)

	// Re-attach the disconnect listener to the resurrected generation, so a
	// later websocket drop tears down this entry rather than the stale pointer
	// from the previous generation.
	cur.SetListener(astiws.EventNameDisconnect, func(cl *astiws.Client, _ string, _ json.RawMessage) (err error) {
		i.handleWorkerClientDisconnect(w, cl)
		return
	})

	// Republish the capability list to the console and the other workers.
	i.l.Infof("index: worker %s endpoint is reachable again", name)
	i.dispatchWorkerRegistered(payload)

	// Resynchronize the worker itself as well.
	i.sendWorkerWelcome(w, cur)
}

// dispatchWorkerRegistered broadcasts a worker.registered message carrying the
// full capability list to UIs and workers.
func (i *Index) dispatchWorkerRegistered(w astibob.Worker) {
	m, err := astibob.NewWorkerRegisteredMessage(
		*astibob.NewIndexIdentifier(),
		&astibob.Identifier{Types: map[string]bool{
			astibob.UIIdentifierType:     true,
			astibob.WorkerIdentifierType: true,
		}},
		w,
	)
	if err != nil {
		i.l.Error(fmt.Errorf("index: creating registered message failed: %w", err))
		return
	}
	i.d.Dispatch(m)
}

// sendWorkerWelcome sends the welcome message to a specific worker over its
// websocket, which resynchronizes its worker/capability view.
func (i *Index) sendWorkerWelcome(w *worker, c *astiws.Client) {
	m, err := astibob.NewWorkerWelcomeMessage(
		*astibob.NewIndexIdentifier(),
		astibob.NewWorkerIdentifier(w.name),
		astibob.WelcomeWorker{
			UIMessageNames: i.uiMessageNames(),
			Workers:        i.workers(),
		},
	)
	if err != nil {
		i.l.Error(fmt.Errorf("index: creating welcome message failed: %w", err))
		return
	}
	if err := c.WriteJSON(m); err != nil {
		i.l.Error(fmt.Errorf("index: writing welcome message to worker %s failed: %w", w.name, err))
	}
}

// dispatchWorkerDisconnected creates and dispatches a worker.disconnected
// message targeted at UIs and workers.
func (i *Index) dispatchWorkerDisconnected(name string) {
	m, err := astibob.NewWorkerDisconnectedMessage(
		*astibob.NewIndexIdentifier(),
		&astibob.Identifier{Types: map[string]bool{
			astibob.UIIdentifierType:     true,
			astibob.WorkerIdentifierType: true,
		}},
		name,
	)
	if err != nil {
		i.l.Error(fmt.Errorf("index: creating disconnected message failed: %w", err))
		return
	}
	i.d.Dispatch(m)
}
