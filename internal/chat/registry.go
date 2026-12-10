package chat

import (
	"context"
	"errors"
	"sync"
	"time"

	"mullsmith/internal/id"
)

// ErrGenerating enforces "one in-flight Generation per conversation"
// (spec §6.2): the second POST returns 409.
var ErrGenerating = errors.New("Generation already running for this conversation")

// Capacity refusals from the atomic reservation in Start (§9.11).
var (
	ErrUserStreams   = errors.New("per-user concurrent Generation limit reached")
	ErrGlobalStreams = errors.New("server Generation capacity reached")
	ErrShuttingDown  = errors.New("server is shutting down")
)

type Generation struct {
	ID     string
	ConvID string
	UserID string
	cancel context.CancelFunc

	// approvals tracks outstanding awaiting_approval requests (§6.1 step 5):
	// approval id → decision channel the tool loop waits on.
	approvals map[string]chan ApprovalDecision
	// callApprovals maps the model's tool-call id to its live approval id,
	// so a reconnected stream can re-announce the SAME approval prompt with
	// the id the parked decision channel still answers.
	callApprovals map[string]string

	// replay fans every emitted event out to reconnected SSE streams. A
	// generation owns the map for its whole lifetime; AttachReplay creates it
	// lazily so the common no-reconnect path allocates nothing. Each channel
	// is buffered: a slow or dead replay reader can never stall the primary
	// stream, and a full channel drops that subscriber instead of blocking
	// the write (the client simply reconnects again).
	//
	// seq is the generation's monotonically increasing event clock. Every
	// emitted event (including the ones only a primary stream observes when
	// no replay subscriber exists) advances it, so the durable snapshot a
	// replay rebuilds from can fence off events the rows already cover: the
	// replay tail starts AFTER the fence and can never duplicate a frame the
	// snapshot just rendered.
	replayMu sync.Mutex
	replays  map[uint64]replaySub
	replayID uint64
	seq      uint64
}

// replaySub is one reconnected stream: its event channel plus the sequence
// number at which it attached. Events at or below that fence belong to the
// durable snapshot the HTTP handler reads next, not to the live tail.
type replaySub struct {
	ch    chan Event
	fence uint64
}

// replayBuffer bounds one replay subscriber's backlog. It only has to absorb
// events produced between two reads of the same goroutine; a client that
// cannot keep up is disconnected by its own write deadline and retries the
// GET, re-snapshotting from durable rows.
const replayBuffer = 256

// AttachReplay registers a reconnected stream's event channel for the
// remainder of this generation's life. Returns false when the generation is
// gone (the handler then answers 404 and the client falls back to history).
// The returned fence is the current event sequence: events at or below it
// must be covered by the durable snapshot the caller reads immediately
// after, and are therefore suppressed on this channel to avoid duplicates.
// The returned id unsubscribes via DropReplay.
func (r *Registry) AttachReplay(genID, userID string) (id uint64, events <-chan Event, fence uint64, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, exists := r.byID[genID]
	if !exists || g.UserID != userID {
		return 0, nil, 0, false
	}
	g.replayMu.Lock()
	defer g.replayMu.Unlock()
	if g.replays == nil {
		g.replays = map[uint64]replaySub{}
	}
	g.replayID++
	id = g.replayID
	ch := make(chan Event, replayBuffer)
	g.replays[id] = replaySub{ch: ch, fence: g.seq}
	return id, ch, g.seq, true
}

// DropReplay unsubscribes one reconnected stream.
func (r *Registry) DropReplay(genID string, id uint64) {
	r.mu.Lock()
	g, ok := r.byID[genID]
	r.mu.Unlock()
	if !ok {
		return
	}
	g.replayMu.Lock()
	delete(g.replays, id)
	g.replayMu.Unlock()
}

// BroadcastReplay fans one event out to every attached replay stream,
// assigning it the next sequence number. Events at or below a subscriber's
// attach fence are skipped: the durable snapshot already rendered them, so
// emitting them again would duplicate cards. A full subscriber is dropped
// then and there — its reader is already too slow, and blocking here would
// make a dead browser slow the generation it is observing. The primary
// stream never participates — it owns the emit.
func (r *Registry) BroadcastReplay(genID string, ev Event) {
	r.mu.Lock()
	g, ok := r.byID[genID]
	r.mu.Unlock()
	if !ok {
		return
	}
	g.replayMu.Lock()
	defer g.replayMu.Unlock()
	g.seq++
	seq := g.seq
	for id, sub := range g.replays {
		if seq <= sub.fence {
			continue // covered by the snapshot this subscriber is rebuilding from
		}
		select {
		case sub.ch <- ev:
		default:
			delete(g.replays, id) // backpressure: let the client re-snapshot
		}
	}
}

// ApprovalForCall looks up the live approval id registered for one tool call
// of a generation the caller owns. Empty string means nothing is pending for
// that call (it timed out, was answered, or the generation is gone).
func (r *Registry) ApprovalForCall(genID, userID, callID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.byID[genID]
	if !ok || g.UserID != userID {
		return ""
	}
	return g.callApprovals[callID]
}

// LiveGeneration reports whether a generation still exists and is owned by
// userID. Replay uses it to distinguish "still running — reconnect" from
// "finished or foreign — read history / 404".
func (r *Registry) LiveGeneration(genID, userID string) (convID string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, exists := r.byID[genID]
	if !exists || g.UserID != userID {
		return "", false
	}
	return g.ConvID, true
}

// ApprovalDecision is the user's answer to one tool approval; Remember
// lets "always allow in this conversation" persist for the rest of the
// conversation (§6.1 step 5, §9.9 layer 6 — code_run).
type ApprovalDecision struct {
	Approve  bool
	Remember bool
}

// AddApproval registers a pending approval for a live Generation, binding it
// to the model's tool-call id so a reconnecting stream can re-announce the
// identical prompt.
func (r *Registry) AddApproval(genID, callID string) (string, <-chan ApprovalDecision, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.byID[genID]
	if !ok {
		return "", nil, false
	}
	if g.approvals == nil {
		g.approvals = map[string]chan ApprovalDecision{}
		g.callApprovals = map[string]string{}
	}
	id := id.New()
	ch := make(chan ApprovalDecision, 1)
	g.approvals[id] = ch
	g.callApprovals[callID] = id
	return id, ch, true
}

// ResolveApproval delivers a user decision; the caller must own the
// Generation. Unknown ids (already answered, timed out, gone) → false.
func (r *Registry) ResolveApproval(genID, approvalID, userID string, approve, remember bool) bool {
	r.mu.Lock()
	g, ok := r.byID[genID]
	if !ok || g.UserID != userID {
		r.mu.Unlock()
		return false
	}
	ch, open := g.approvals[approvalID]
	if open {
		delete(g.approvals, approvalID)
		for callID, apID := range g.callApprovals {
			if apID == approvalID {
				delete(g.callApprovals, callID)
			}
		}
	}
	r.mu.Unlock()
	if !open {
		return false
	}
	ch <- ApprovalDecision{Approve: approve, Remember: remember} // buffered: never blocks
	return true
}

// RemoveApproval drops an unresolved approval when the loop gives up
// (timeout or abort) so late POSTs cannot fill a dead channel.
func (r *Registry) RemoveApproval(genID, approvalID, callID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.byID[genID]; ok {
		delete(g.approvals, approvalID)
		if callID != "" {
			delete(g.callApprovals, callID)
		}
	}
}

// Registry tracks live generations. It doubles as the concurrency
// counter for app_limits.concurrent_streams_per_user.
type Registry struct {
	mu     sync.Mutex
	closed bool
	byConv map[string]*Generation
	byID   map[string]*Generation
}

func NewRegistry() *Registry {
	return &Registry{byConv: map[string]*Generation{}, byID: map[string]*Generation{}}
}

func (r *Registry) Start(convID, userID string, maxUser, maxGlobal int, cancel context.CancelFunc) (*Generation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrShuttingDown
	}
	if _, busy := r.byConv[convID]; busy {
		return nil, ErrGenerating
	}
	// The per-user and global caps are evaluated and reserved in THIS lock
	// acquisition (audit finding 3): the previous check-then-Start split let
	// parallel requests for different conversations sail past the user cap.
	if maxGlobal > 0 && len(r.byID) >= maxGlobal {
		return nil, ErrGlobalStreams
	}
	if maxUser > 0 {
		running := 0
		for _, g := range r.byID {
			if g.UserID == userID {
				running++
			}
		}
		if running >= maxUser {
			return nil, ErrUserStreams
		}
	}
	g := &Generation{ID: id.New(), ConvID: convID, UserID: userID, cancel: cancel}
	r.byConv[convID] = g
	r.byID[g.ID] = g
	return g, nil
}

// Finish removes the Generation (idempotent, only if it is still the same
// one for the conversation). Every replay subscriber is closed so a
// reconnected stream's range loop ends exactly when the generation does.
func (r *Registry) Finish(g *Generation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.byConv[g.ConvID]; ok && cur == g {
		delete(r.byConv, g.ConvID)
	}
	delete(r.byID, g.ID)

	g.replayMu.Lock()
	for id, sub := range g.replays {
		close(sub.ch)
		delete(g.replays, id)
	}
	g.replayMu.Unlock()
}

// Abort cancels the Generation when id matches and the caller owns it.
func (r *Registry) Abort(genID, userID string) bool {
	r.mu.Lock()
	g, ok := r.byID[genID]
	r.mu.Unlock()
	if !ok || g.UserID != userID {
		return false
	}
	g.cancel()
	return true
}

// AbortConv cancels the live Generation of one conversation whose rows are
// being deleted (C6) — but ONLY for the conversation's owner (review3
// issue 1): the delete handler authorizes before it gets here, and the
// registry refuses to be a second way to touch another account's work.
// The cancel is issued with the registry lock released and nothing is
// awaited: the Generation notices at its next context check and its final
// writes then land as ErrRowGone/ErrConversationNotFound — which the
// orchestrator reads as cancellation, not storage failure.
func (r *Registry) AbortConv(convID, userID string) bool {
	r.mu.Lock()
	g, ok := r.byConv[convID]
	if ok && g.UserID != userID {
		r.mu.Unlock()
		return false // a foreign conversation: the registry stays untouched
	}
	r.mu.Unlock()
	if ok {
		g.cancel()
	}
	return ok
}

// AbortUser cancels every live Generation of one account — the
// deletion counterpart of AbortConv (C6): after the owner's rows are gone
// there is no work worth continuing, and no slot held while anyone waits.
func (r *Registry) AbortUser(userID string) {
	r.mu.Lock()
	var running []*Generation
	for _, g := range r.byID {
		if g.UserID == userID {
			running = append(running, g)
		}
	}
	r.mu.Unlock()
	for _, g := range running {
		g.cancel()
	}
}

func (r *Registry) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byID)
}

// CountUser reports the running generations of one account (the account-
// delete sweep's idle check, C6).
func (r *Registry) CountUser(userID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, g := range r.byID {
		if g.UserID == userID {
			n++
		}
	}
	return n
}

// Shutdown atomically closes admission and cancels every reserved generation.
func (r *Registry) Shutdown() int {
	r.mu.Lock()
	r.closed = true
	gens := make([]*Generation, 0, len(r.byID))
	for _, g := range r.byID {
		gens = append(gens, g)
	}
	r.mu.Unlock()
	for _, g := range gens {
		g.cancel()
	}
	return len(gens)
}

// WaitIdle blocks until no generations are running or ctx expires — used at
// shutdown so streams can persist their final state before the DB closes.
func (r *Registry) WaitIdle(ctx context.Context) {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for r.Count() > 0 {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
