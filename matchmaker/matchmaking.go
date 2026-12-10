package matchmaking

import (
	"container/list"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/catalinfl/adler"
	"github.com/google/uuid"
)

const (
	sessionKeyQueueStatus = "__matchmaking_queue_status"
	sessionKeyRoomID      = "__matchmaking_room_id"

	queueStatusLeft    = "left"
	queueStatusQueued  = "queued"
	queueStatusWaiting = "waiting"
	queueStatusPlaying = "playing"

	// cleanupInterval bounds how long a disconnected session can keep a queue
	// slot when no command reaches the worker. Every tick the worker removes
	// closed sessions and runs queue transitions, so queue state converges
	// within this interval plus one worker pass after the connection ends.
	cleanupInterval = 25 * time.Millisecond
)

var (
	// ErrSessionNil is returned when a queue operation receives a nil session.
	//
	// The matchmaker cannot enqueue or remove a nil session because the worker
	// needs a stable pointer to track the session in its internal maps.
	ErrSessionNil = errors.New("session is nil")
	// ErrMatchmakerBusy means AddToQueue or RemoveFromQueue could not enqueue
	// a command because the shared command buffer is full. The command was not
	// accepted through the fast path.
	//
	// For AddToQueue the session was not queued and the caller may retry.
	// For RemoveFromQueue the cleanup is still recorded in a compensation
	// backlog that the worker drains, so the session cannot remain queued
	// forever because of a single rejected removal.
	ErrMatchmakerBusy = errors.New("matchmaker busy")
	// ErrMatchmakerClosed is returned by queue operations after Close stopped
	// the matchmaker worker.
	ErrMatchmakerClosed = errors.New("matchmaker is closed")
)

type matchmakingCommandKind int8

const (
	matchmakingCommandAdd matchmakingCommandKind = iota
	matchmakingCommandRemove
)

type queueItem struct {
	session    *adler.Session
	enqueuedAt time.Time
}

type matchmakingCommand struct {
	kind    matchmakingCommandKind
	session *adler.Session
}

// Stats is a non-blocking snapshot of matchmaker queue sizes and lifetime
// counters. Queue sizes are maintained atomically by the worker while it
// mutates the lists, so values may lag a command that was accepted but not yet
// processed; the counters are intended for observability and convergence
// checks.
type Stats struct {
	// Queued is the number of sessions currently tracked in the main queue.
	Queued int
	// Waiting is the number of sessions currently tracked in the waiting queue.
	Waiting int
	// MatchesCreated counts rooms that were assembled and announced.
	MatchesCreated int64
	// DisconnectsCleaned counts disconnected sessions removed from a queue or
	// rejected while entering a room because their connection had ended.
	DisconnectsCleaned int64
	// CommandsRejected counts add/remove commands refused because the command
	// buffer was full or the matchmaker was closed.
	CommandsRejected int64
}

// Matchmaker owns the matchmaking queues and turns sessions into rooms.
//
// Public methods do not modify the queues directly. They send commands to an
// internal worker goroutine, which serializes all queue mutations. That design
// keeps queue state consistent while still letting the rest of the application
// call AddToQueue and RemoveFromQueue from request handlers, connect hooks, or
// disconnect hooks.
//
// Consistency guarantees under disconnect and concurrency:
//
//   - Every session end is observed through Adler.OnDisconnect and recorded as
//     a removal; a 25ms liveness sweep removes any closed session that a
//     command path missed. Dead sessions never consume a queue slot, are never
//     promoted, and are never selected for a room.
//   - A RemoveFromQueue rejected by a full command buffer is kept in a bounded
//     compensation map drained by the worker, and the sweep provides a second
//     independent cleanup path for closed sessions.
//   - Room assembly re-checks liveness while popping candidates, Room.Join
//     rejects closed sessions under the session lock, and the matchmaker
//     announces the count of the room's live snapshot and broadcasts only to
//     those targets. A session that closes while joining is removed from the
//     room by Session.close, so room size, session room pointer, and broadcast
//     recipients stay aligned.
type Matchmaker struct {
	commands chan matchmakingCommand

	// stateMu serializes worker-side queue state against test/observer
	// snapshots. The worker is the only mutator and holds it for each pass.
	stateMu            sync.Mutex
	waitQueue          *list.List
	queue              *list.List
	inWaitQueueMap     map[*adler.Session]*list.Element
	inQueueMap         map[*adler.Session]*list.Element
	adler              *adler.Adler
	maxQueue           int
	roomSize           int // Number of players per room
	minRoomSize        int // Minimum number of players until the game should start
	partialRoomTimeout time.Duration

	// pendingMu guards pendingRemovals, a compensation backlog for removal
	// requests that could not use the command channel (disconnect observations
	// and RemoveFromQueue calls rejected with ErrMatchmakerBusy). The worker
	// drains the map on every pass, so cleanup does not depend on command
	// buffer capacity or caller retries.
	pendingMu       sync.Mutex
	pendingRemovals map[*adler.Session]struct{}
	// wake is a coalescing signal that a pending removal is available.
	wake chan struct{}

	closeOnce  sync.Once
	done       chan struct{}
	workerDone sync.WaitGroup

	// pauseReq is a deterministic test seam: when a test sends a
	// chan struct{} on it, the worker acknowledges that it is parked and waits
	// for the test to release the same channel. It is nil for zero-value
	// matchmakers and an unbuffered channel created by NewMatchmaker; a nil
	// select case never fires.
	pauseReq chan chan struct{}

	queuedCount        atomic.Int64
	waitingCount       atomic.Int64
	matchesCreated     atomic.Int64
	disconnectsCleaned atomic.Int64
	commandsRejected   atomic.Int64
}

func (m *Matchmaker) run() {
	defer m.workerDone.Done()

	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.done:
			return

		case resume := <-m.pauseReq:
			// Test-only parking handshake: report parked, then wait for release
			// or shutdown.
			resume <- struct{}{}
			select {
			case <-resume:
				resume <- struct{}{}
			case <-m.done:
				return
			}

		case cmd := <-m.commands:
			now := time.Now()
			m.stateMu.Lock()
			m.drainPendingRemovalsLocked(now)
			switch cmd.kind {
			case matchmakingCommandAdd:
				m.handleAddToQueue(cmd.session, now)
			case matchmakingCommandRemove:
				m.handleRemoveFromQueue(cmd.session, now)
			}
			m.stateMu.Unlock()

		case <-m.wake:
			now := time.Now()
			m.stateMu.Lock()
			m.drainPendingRemovalsLocked(now)
			m.processQueueTransitionsLocked(now)
			m.stateMu.Unlock()

		case now := <-ticker.C:
			m.stateMu.Lock()
			m.drainPendingRemovalsLocked(now)
			m.processQueueTransitionsLocked(now)
			m.stateMu.Unlock()
		}
	}
}

// Close stops the matchmaker worker and releases its ticker. It is safe to call
// multiple times and on a matchmaker created by NewMatchmaker. It must not be
// called from a callback running on the matchmaker worker itself.
func (m *Matchmaker) Close() error {
	m.closeOnce.Do(func() {
		if m.done != nil {
			close(m.done)
			m.workerDone.Wait()
		}
	})
	return nil
}

func (m *Matchmaker) isClosed() bool {
	if m.done == nil {
		return false
	}
	select {
	case <-m.done:
		return true
	default:
		return false
	}
}

// Stats returns a non-blocking snapshot of queue sizes and counters.
func (m *Matchmaker) Stats() Stats {
	return Stats{
		Queued:             int(m.queuedCount.Load()),
		Waiting:            int(m.waitingCount.Load()),
		MatchesCreated:     m.matchesCreated.Load(),
		DisconnectsCleaned: m.disconnectsCleaned.Load(),
		CommandsRejected:   m.commandsRejected.Load(),
	}
}

// Status returns the matchmaking status stored on the session
// ("queued", "waiting", "playing", or "left"). ok is false when the session
// has never interacted with the matchmaker. The read uses the session store
// mutex and is safe from any goroutine.
func (m *Matchmaker) Status(s *adler.Session) (string, bool) {
	if s == nil {
		return "", false
	}
	return s.GetString(sessionKeyQueueStatus)
}

// onSessionDisconnect is the Adler.OnDisconnect observer. It only records the
// session for worker-side removal and signals the worker; it never blocks the
// disconnect lifecycle.
func (m *Matchmaker) onSessionDisconnect(s *adler.Session) {
	if s == nil {
		return
	}
	m.scheduleRemoval(s)
}

// scheduleRemoval durably records a session that must be removed from a queue.
// It is safe to call from disconnect hooks and from public RemoveFromQueue
// callers. The map coalesces repeated observations of the same session.
func (m *Matchmaker) scheduleRemoval(s *adler.Session) {
	if s == nil {
		return
	}

	m.pendingMu.Lock()
	if m.pendingRemovals == nil {
		m.pendingRemovals = make(map[*adler.Session]struct{})
	}
	m.pendingRemovals[s] = struct{}{}
	m.pendingMu.Unlock()

	if m.wake != nil {
		select {
		case m.wake <- struct{}{}:
		default:
			// A wake is already pending; the worker drains the whole backlog
			// when it services it (and on every other pass).
		}
	}
}

// drainPendingRemovalsLocked applies all recorded removals on the worker.
// The caller must hold m.stateMu.
func (m *Matchmaker) drainPendingRemovalsLocked(now time.Time) {
	m.pendingMu.Lock()
	pending := m.pendingRemovals
	if len(pending) == 0 {
		m.pendingMu.Unlock()
		return
	}
	m.pendingRemovals = make(map[*adler.Session]struct{})
	m.pendingMu.Unlock()

	for s := range pending {
		m.handleRemoveFromQueue(s, now)
	}
}

// AddToQueue asks the matchmaker to place a session into the active queue.
//
// The call is non-blocking. It only enqueues a command for the worker goroutine
// and returns ErrMatchmakerBusy if the command buffer is full. When the worker
// eventually processes the request, it either places the session into the main
// queue, moves it to the waiting queue, rejects a duplicate with a queue_error
// event, or leaves it alone if the session is already marked as playing in a
// room.
//
// A session whose connection has already ended is rejected with
// adler.ErrSessionClosed and is never queued. The worker re-checks liveness
// before mutating queues, so a session that disconnects between the call and
// the worker pass is purged instead of queued.
func (m *Matchmaker) AddToQueue(s *adler.Session) error {
	if s == nil {
		return ErrSessionNil
	}
	if s.IsClosed() {
		return adler.ErrSessionClosed
	}
	if m.isClosed() {
		m.commandsRejected.Add(1)
		return ErrMatchmakerClosed
	}

	select {
	case m.commands <- matchmakingCommand{
		kind:    matchmakingCommandAdd,
		session: s,
	}:
		return nil
	default:
		m.commandsRejected.Add(1)
		return ErrMatchmakerBusy
	}
}

// RemoveFromQueue enqueues removal from the main or waiting queue without blocking.
// A nil error confirms command acceptance, not completion of removal.
// It returns ErrSessionNil for a nil session, ErrMatchmakerClosed after Close,
// or ErrMatchmakerBusy when the shared command buffer is full.
//
// A busy removal is still recorded in the internal compensation backlog, so the
// worker applies it on the next pass even if the caller does not retry. The
// error is returned so callers can observe that the command was not accepted
// through the fast path and may log or retry.
func (m *Matchmaker) RemoveFromQueue(s *adler.Session) error {
	if s == nil {
		return ErrSessionNil
	}
	if m.isClosed() {
		m.commandsRejected.Add(1)
		return ErrMatchmakerClosed
	}

	select {
	case m.commands <- matchmakingCommand{
		kind:    matchmakingCommandRemove,
		session: s,
	}:
		return nil
	default:
		m.commandsRejected.Add(1)
		m.scheduleRemoval(s)
		return ErrMatchmakerBusy
	}
}

func (m *Matchmaker) handleAddToQueue(s *adler.Session, now time.Time) {
	if s == nil || s.IsClosed() {
		return
	}

	queueStatus, ok := s.GetString(sessionKeyQueueStatus)
	if ok && queueStatus == queueStatusPlaying {
		return
	}

	if _, exists := m.inQueueMap[s]; exists {
		m.writeQueueError(s, "You are already in a queue")
		return
	}

	if _, exists := m.inWaitQueueMap[s]; exists {
		m.writeQueueError(s, "You are already in a queue")
		return
	}

	// Remove dead sessions before deciding whether the main queue is full, so a
	// stale entry cannot force a live session into the waiting queue.
	m.purgeClosedSessionsLocked()

	if m.maxQueue > 0 && m.queue.Len() >= m.maxQueue {
		m.addToWaitingQueue(s, now)
	} else {
		m.addToMainQueue(s, now)
	}
	m.processQueueTransitionsLocked(now)
}

func (m *Matchmaker) writeQueueError(s *adler.Session, message string) {
	if s.IsClosed() {
		return
	}
	msg := &QueueStatus{
		Payload: &QueueStatus_QueueError{
			QueueError: &QueueError{
				Message: message,
			},
		},
	}
	_ = s.Write(msg)
}

func (m *Matchmaker) addToMainQueue(s *adler.Session, now time.Time) {
	item := &queueItem{
		session:    s,
		enqueuedAt: now,
	}

	element := m.queue.PushBack(item)
	m.inQueueMap[s] = element
	m.queuedCount.Add(1)
	s.Set(sessionKeyQueueStatus, queueStatusQueued)

	msg := &QueueStatus{
		Payload: &QueueStatus_QueueJoined{
			QueueJoined: &QueueJoined{
				Message: "You have joined the main queue",
			},
		},
	}
	_ = s.Write(msg)
}

func (m *Matchmaker) addToWaitingQueue(s *adler.Session, now time.Time) {
	item := &queueItem{
		session:    s,
		enqueuedAt: now,
	}

	element := m.waitQueue.PushBack(item)
	m.inWaitQueueMap[s] = element
	m.waitingCount.Add(1)
	s.Set(sessionKeyQueueStatus, queueStatusWaiting)

	msg := &QueueStatus{
		Payload: &QueueStatus_WaitQueueJoined{
			WaitQueueJoined: &WaitQueueJoined{
				Message: "The main queue is full. You have joined the waiting queue.",
			},
		},
	}
	_ = s.Write(msg)
}

// processQueueTransitionsLocked runs one full matching pass. The caller holds
// m.stateMu. Purge runs first so every later decision sees only live sessions.
func (m *Matchmaker) processQueueTransitionsLocked(now time.Time) {
	m.purgeClosedSessionsLocked()
	m.createFullRoomsLocked()
	m.promoteFromWaitingQueueLocked(now)
	m.createFullRoomsLocked()
	m.createPartialRoomIfAllowedLocked(now)
}

// purgeClosedSessionsLocked removes disconnected sessions from both queues.
// It runs before every transition pass so closed sessions cannot consume a
// queue slot, be promoted, or be selected for a room. Returns the number of
// dead sessions removed.
func (m *Matchmaker) purgeClosedSessionsLocked() int {
	cleaned := 0
	for element := m.queue.Front(); element != nil; {
		next := element.Next()
		item := element.Value.(*queueItem)
		if item.session == nil || item.session.IsClosed() {
			m.removeElementLocked(m.queue, m.inQueueMap, element, item.session)
			if item.session != nil {
				item.session.Set(sessionKeyQueueStatus, queueStatusLeft)
				m.disconnectsCleaned.Add(1)
				cleaned++
			}
		}
		element = next
	}

	for element := m.waitQueue.Front(); element != nil; {
		next := element.Next()
		item := element.Value.(*queueItem)
		if item.session == nil || item.session.IsClosed() {
			m.removeElementLocked(m.waitQueue, m.inWaitQueueMap, element, item.session)
			if item.session != nil {
				item.session.Set(sessionKeyQueueStatus, queueStatusLeft)
				m.disconnectsCleaned.Add(1)
				cleaned++
			}
		}
		element = next
	}
	return cleaned
}

// removeElementLocked drops an element from a list and its index map and keeps
// the atomic queue counter in sync. The caller holds m.stateMu.
func (m *Matchmaker) removeElementLocked(queue *list.List, index map[*adler.Session]*list.Element, element *list.Element, s *adler.Session) {
	queue.Remove(element)
	if s != nil {
		delete(index, s)
	}
	if queue == m.queue {
		m.queuedCount.Add(-1)
	} else {
		m.waitingCount.Add(-1)
	}
}

func (m *Matchmaker) createFullRoomsLocked() {
	if m.adler == nil {
		return
	}
	for m.queue.Len() >= m.roomSize {
		// createRoomFromQueue always pops at least one element when the queue
		// is non-empty, so this loop makes progress even if every candidate
		// was dead.
		m.createRoomFromQueueLocked(m.roomSize)
	}
}

func (m *Matchmaker) createPartialRoomIfAllowedLocked(now time.Time) {
	if m.queue.Len() < m.minRoomSize || m.queue.Len() == 0 {
		return
	}

	if m.partialRoomTimeout > 0 {
		front := m.queue.Front()
		if front == nil {
			return
		}

		item := front.Value.(*queueItem)
		if now.Sub(item.enqueuedAt) < m.partialRoomTimeout { // must stay at least partialRoomTimeout time
			return
		}
	}

	size := m.queue.Len()
	size = min(size, m.roomSize)
	m.createRoomFromQueueLocked(size)
}

// createRoomFromQueueLocked pops up to size live sessions from the front of the
// main queue, joins them to a new room, and announces the match.
//
// Every popped candidate is removed from the queue index before any room work,
// so a session can never be both queued and in a room. Dead candidates are
// discarded. A candidate that closes between the liveness check and Room.Join
// is rejected by Join and discarded. The announced player count is the size of
// the room's live member snapshot and the event is delivered only to that
// snapshot, so room size, session room pointers, and broadcast recipients
// agree. It returns true when a room with at least one live member was
// announced. The caller holds m.stateMu.
func (m *Matchmaker) createRoomFromQueueLocked(size int) bool {
	if m.adler == nil {
		return false
	}

	candidates := make([]*adler.Session, 0, size)
	for element := m.queue.Front(); element != nil && len(candidates) < size; {
		next := element.Next()
		item := element.Value.(*queueItem)
		session := item.session

		m.removeElementLocked(m.queue, m.inQueueMap, element, session)
		element = next

		if session == nil || session.IsClosed() {
			if session != nil {
				session.Set(sessionKeyQueueStatus, queueStatusLeft)
				m.disconnectsCleaned.Add(1)
			}
			continue
		}
		candidates = append(candidates, session)
	}

	if len(candidates) == 0 {
		return false
	}

	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New() // CAREFUL! Generating UUIDv4 instead of UUIDv7 could cause issues
	}

	roomID := "room_" + id.String()
	room := m.adler.NewRoom(roomID)

	joined := make([]*adler.Session, 0, len(candidates))
	for _, player := range candidates {
		if err := room.Join(player); err != nil {
			// The session disconnected between the liveness check and the
			// join; Join's closed check rejected it. It must not enter the
			// room and its status is normalized to left.
			player.Set(sessionKeyQueueStatus, queueStatusLeft)
			m.disconnectsCleaned.Add(1)
			continue
		}

		player.Set(sessionKeyQueueStatus, queueStatusPlaying)
		player.Set(sessionKeyRoomID, roomID)
		joined = append(joined, player)
	}

	if len(joined) == 0 {
		// Every candidate closed before joining. Drop the empty room so no
		// match is announced for a room with no recipients.
		_ = m.adler.DeleteRoom(roomID)
		return false
	}

	// Snapshot the members that are still open. The room lock and the close
	// path's room Leave coordinate membership: a disconnect processed before
	// this snapshot has already removed the session; a disconnect after the
	// targeted write is a post-announcement leave handled by Adler.
	targets := room.LiveSessions()
	if len(targets) == 0 {
		_ = m.adler.DeleteRoom(roomID)
		return false
	}

	msg := &QueueStatus{
		Payload: &QueueStatus_MatchFound{
			MatchFound: &MatchFound{
				RoomId:  roomID,
				Players: int32(len(targets)),
			},
		},
	}
	_, _ = room.BroadcastAnyTo(msg, targets)
	m.matchesCreated.Add(1)
	return true
}

// promoteFromWaitingQueueLocked moves the oldest waiting sessions into the
// main queue while a main-queue slot exists, preserving enqueue order. Each
// promoted session gets PromotedToQueue and its status changes from waiting to
// queued. Dead waiters are skipped and do not consume a promotion slot. The
// caller holds m.stateMu.
func (m *Matchmaker) promoteFromWaitingQueueLocked(now time.Time) {
	for m.waitQueue.Len() > 0 && (m.maxQueue == 0 || m.queue.Len() < m.maxQueue) {
		front := m.waitQueue.Front()
		if front == nil {
			break
		}

		item := front.Value.(*queueItem)
		session := item.session

		m.removeElementLocked(m.waitQueue, m.inWaitQueueMap, front, session)

		if session == nil || session.IsClosed() {
			if session != nil {
				session.Set(sessionKeyQueueStatus, queueStatusLeft)
				m.disconnectsCleaned.Add(1)
			}
			continue
		}

		newItem := &queueItem{
			session:    session,
			enqueuedAt: now, // reset the main-queue enqueue time for partial-room timing
		}

		element := m.queue.PushBack(newItem)
		m.inQueueMap[session] = element
		m.queuedCount.Add(1)

		session.Set(sessionKeyQueueStatus, queueStatusQueued)

		msg := &QueueStatus{
			Payload: &QueueStatus_PromotedToQueue{
				PromotedToQueue: &PromotedToQueue{
					Message: "A spot opened up. You are now in the main queue",
				},
			},
		}
		_ = session.Write(msg)
	}
}

// handleRemoveFromQueueLocked applies a removal command or backlogged cleanup.
// The caller holds m.stateMu.
func (m *Matchmaker) handleRemoveFromQueue(s *adler.Session, now time.Time) {
	if s == nil {
		return
	}

	removed := false
	if element, exists := m.inQueueMap[s]; exists {
		m.removeElementLocked(m.queue, m.inQueueMap, element, s)
		removed = true
	} else if element, exists := m.inWaitQueueMap[s]; exists {
		m.removeElementLocked(m.waitQueue, m.inWaitQueueMap, element, s)
		removed = true
	}

	if removed {
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		if s.IsClosed() {
			m.disconnectsCleaned.Add(1)
		}
		// Freeing a main-queue slot may promote the next waiting session; a
		// waiting removal only triggers the ordinary transition pass (purge +
		// promotion checks) and keeps behavior uniform.
		m.processQueueTransitionsLocked(now)
		return
	}

	// The session is not in either queue. If it already ended while playing in
	// a room, Adler's disconnect path releases room membership; normalize the
	// stored queue status so observers no longer see a stale "playing".
	if s.IsClosed() {
		if status, ok := s.GetString(sessionKeyQueueStatus); ok && status == queueStatusPlaying {
			s.Set(sessionKeyQueueStatus, queueStatusLeft)
		}
	}
}

func clampTime(v, min, max time.Duration) time.Duration {
	if v <= min {
		return min
	}

	if v >= max {
		return max
	}

	return v
}

func matchmakingTickInterval(timeout time.Duration) time.Duration {
	return clampTime(timeout, 10*time.Millisecond, 1*time.Second)
}
