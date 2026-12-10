package matchmaking

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/catalinfl/adler"
	"github.com/lxzan/gws"
)

// accEvent mirrors the JSON envelope emitted for a QueueStatus oneof. The
// field layout matches the generated protobuf Go representation serialized by
// encoding/json through Adler's JSON serializer.
type accEvent struct {
	Payload struct {
		QueueJoined     *struct{ Message string } `json:"QueueJoined"`
		WaitQueueJoined *struct{ Message string } `json:"WaitQueueJoined"`
		PromotedToQueue *struct{ Message string } `json:"PromotedToQueue"`
		MatchFound      *struct {
			RoomID  string `json:"room_id"`
			Players int32  `json:"players"`
		} `json:"MatchFound"`
		QueueError *struct{ Message string } `json:"QueueError"`
	} `json:"Payload"`
}

func (e accEvent) kind() string {
	switch {
	case e.Payload.QueueJoined != nil:
		return "queue_joined"
	case e.Payload.WaitQueueJoined != nil:
		return "wait_queue_joined"
	case e.Payload.PromotedToQueue != nil:
		return "promoted"
	case e.Payload.MatchFound != nil:
		return "match_found"
	case e.Payload.QueueError != nil:
		return "queue_error"
	default:
		return "unknown"
	}
}

// accRecorder is a real gws client event handler that decodes queue events.
type accRecorder struct {
	msgs      chan accEvent
	closed    chan struct{}
	closeOnce sync.Once
	matchNS   atomic.Int64 // first MatchFound receipt time (unix nanos)
}

func (r *accRecorder) OnOpen(*gws.Conn) {}

func (r *accRecorder) OnClose(*gws.Conn, error) {
	r.closeOnce.Do(func() { close(r.closed) })
}

func (r *accRecorder) OnPing(socket *gws.Conn, payload []byte) {
	_ = socket.WritePong(payload)
}

func (r *accRecorder) OnPong(*gws.Conn, []byte) {}

func (r *accRecorder) OnMessage(_ *gws.Conn, message *gws.Message) {
	var event accEvent
	if err := json.Unmarshal(message.Bytes(), &event); err != nil {
		message.Close()
		return
	}
	message.Close()
	if event.Payload.MatchFound != nil && event.Payload.MatchFound.RoomID != "" {
		r.matchNS.CompareAndSwap(0, time.Now().UnixNano())
	}
	select {
	case r.msgs <- event:
	default:
		// The test is not draining this peer; dropping is safe because the
		// match timestamp is recorded independently.
	}
}

// accPeer is a real WebSocket client driven by gws over the network.
type accPeer struct {
	t    *testing.T
	conn *gws.Conn
	rec  *accRecorder
}

func accDial(t *testing.T, url string) *accPeer {
	t.Helper()
	rec := &accRecorder{
		msgs:   make(chan accEvent, 512),
		closed: make(chan struct{}),
	}
	conn, _, err := gws.NewClient(rec, &gws.ClientOption{Addr: url})
	if err != nil {
		t.Fatalf("dial websocket %s: %v", url, err)
	}
	go conn.ReadLoop()
	return &accPeer{t: t, conn: conn, rec: rec}
}

// kill drops the underlying TCP connection without a close handshake, like a
// process/network failure.
func (p *accPeer) kill() {
	_ = p.conn.NetConn().Close()
}

func (p *accPeer) waitClosed(timeout time.Duration) bool {
	select {
	case <-p.rec.closed:
		return true
	case <-time.After(timeout):
		return false
	}
}

// tryNext returns the next buffered event without blocking.
func (p *accPeer) tryNext() (accEvent, bool) {
	select {
	case event := <-p.rec.msgs:
		return event, true
	default:
		return accEvent{}, false
	}
}

// next waits for one event or the deadline.
func (p *accPeer) next(timeout time.Duration) (accEvent, bool) {
	select {
	case event := <-p.rec.msgs:
		return event, true
	case <-p.rec.closed:
		p.t.Fatalf("peer connection closed while waiting for a queue event")
		return accEvent{}, false
	case <-time.After(timeout):
		return accEvent{}, false
	}
}

// waitKind reads events until one of the wanted kinds arrives.
func (p *accPeer) waitKind(timeout time.Duration, kinds ...string) accEvent {
	p.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			p.t.Fatalf("timed out waiting for event %v (last events exhausted)", kinds)
		}
		event, ok := p.next(remaining)
		if !ok {
			p.t.Fatalf("timed out waiting for event %v", kinds)
		}
		for _, kind := range kinds {
			if event.kind() == kind {
				return event
			}
		}
	}
}

// drain discards all currently buffered events.
func (p *accPeer) drain() {
	for {
		if _, ok := p.tryNext(); !ok {
			return
		}
	}
}

// expectNoEvent fails if any queue event arrives within the window.
func (p *accPeer) expectNoEvent(window time.Duration) {
	p.t.Helper()
	select {
	case event := <-p.rec.msgs:
		p.t.Fatalf("peer received unexpected queue event %q", event.kind())
	case <-time.After(window):
	}
}

func (p *accPeer) matchAt() (time.Time, bool) {
	ns := p.rec.matchNS.Load()
	if ns == 0 {
		return time.Time{}, false
	}
	return time.Unix(0, ns), true
}

// accHarness wires a real Adler HTTP server, a matchmaker, and a session
// registry keyed by the client cid query parameter.
type accHarness struct {
	t           *testing.T
	a           *adler.Adler
	mm          *Matchmaker
	srv         *httptest.Server
	mu          sync.Mutex
	sessions    map[string]*adler.Session
	disconnects atomic.Int64
	closeOnce   sync.Once
}

func newAccHarness(t *testing.T, opts ...MatchmakingOption) *accHarness {
	t.Helper()

	a := adler.New(
		adler.WithDispatchAsync(false),
		adler.WithMessageBufferSize(128),
	)
	mm := NewMatchmaker(a, opts...)

	h := &accHarness{
		t:        t,
		a:        a,
		mm:       mm,
		sessions: make(map[string]*adler.Session),
	}
	a.HandleConnect(func(s *adler.Session) {
		id := s.Request().URL.Query().Get("cid")
		h.mu.Lock()
		h.sessions[id] = s
		h.mu.Unlock()
	})
	a.HandleDisconnect(func(*adler.Session) {
		h.disconnects.Add(1)
	})
	a.HandleError(func(*adler.Session, error) {
		// Errors from racing writes (for example a buffer full or a write to a
		// closed socket) are expected under the disconnect storm; the invariants
		// are asserted through state and events instead.
	})

	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))

	t.Cleanup(h.close)
	return h
}

func (h *accHarness) close() {
	h.closeOnce.Do(func() {
		_ = h.mm.Close()
		h.srv.Close()
	})
}

func (h *accHarness) wsURL() string {
	return "ws" + strings.TrimPrefix(h.srv.URL, "http")
}

// connect dials a real peer with the given cid and returns the peer plus the
// server-side Session captured from the connect hook.
func (h *accHarness) connect(id string) (*accPeer, *adler.Session) {
	h.t.Helper()
	peer := accDial(h.t, h.wsURL()+"?cid="+id)

	deadline := time.Now().Add(3 * time.Second)
	for {
		h.mu.Lock()
		s := h.sessions[id]
		h.mu.Unlock()
		if s != nil {
			return peer, s
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("server did not capture session for cid=%q", id)
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *accHarness) session(id string) *adler.Session {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.mu.Lock()
		s := h.sessions[id]
		h.mu.Unlock()
		if s != nil {
			return s
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("session %q not captured", id)
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *accHarness) waitStats(timeout time.Duration, cond func(Stats) bool) Stats {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	var stats Stats
	for {
		stats = h.mm.Stats()
		if cond(stats) {
			return stats
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("matchmaker stats did not converge: %+v", stats)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (h *accHarness) waitDisconnects(n int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if h.disconnects.Load() >= n {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return h.disconnects.Load() >= n
}

// queueMembership returns the session's presence in the two queue index maps.
func (h *accHarness) queueMembership(s *adler.Session) (inMain, inWaiting bool) {
	h.mm.stateMu.Lock()
	defer h.mm.stateMu.Unlock()
	_, inMain = h.mm.inQueueMap[s]
	_, inWaiting = h.mm.inWaitQueueMap[s]
	return
}

func (h *accHarness) requireNotQueued(s *adler.Session, context string) {
	h.t.Helper()
	inMain, inWaiting := h.queueMembership(s)
	if inMain {
		h.t.Fatalf("%s: session still tracked in the main queue", context)
	}
	if inWaiting {
		h.t.Fatalf("%s: session still tracked in the waiting queue", context)
	}
}

func requireStatus(t *testing.T, mm *Matchmaker, s *adler.Session, want string) {
	t.Helper()
	got, ok := mm.Status(s)
	if !ok {
		t.Fatalf("session has no queue status; want %q", want)
	}
	if got != want {
		t.Fatalf("queue status: got=%q want=%q", got, want)
	}
}

// TestAccA1_HappyMatchRealConnections covers acceptance A1: two real WebSocket
// clients with room size 2 receive the same MatchFound room with players=2,
// and room membership, session room pointer, and event agree.
func TestAccA1_HappyMatchRealConnections(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(2), WithQueueLength(10))

	p1, s1 := h.connect("a1-1")
	defer p1.kill()
	p2, s2 := h.connect("a1-2")
	defer p2.kill()

	if err := h.mm.AddToQueue(s1); err != nil {
		t.Fatalf("AddToQueue s1: %v", err)
	}
	if err := h.mm.AddToQueue(s2); err != nil {
		t.Fatalf("AddToQueue s2: %v", err)
	}

	e1 := p1.waitKind(2*time.Second, "queue_joined")
	if e1.Payload.QueueJoined == nil {
		t.Fatalf("p1 expected queue_joined, got %q", e1.kind())
	}
	e2 := p2.waitKind(2*time.Second, "queue_joined")
	if e2.Payload.QueueJoined == nil {
		t.Fatalf("p2 expected queue_joined, got %q", e2.kind())
	}

	m1 := p1.waitKind(2*time.Second, "match_found")
	m2 := p2.waitKind(2*time.Second, "match_found")
	if m1.Payload.MatchFound == nil || m2.Payload.MatchFound == nil {
		t.Fatalf("both peers expected match_found: %#v %#v", m1.Payload, m2.Payload)
	}
	roomID := m1.Payload.MatchFound.RoomID
	if roomID == "" || roomID != m2.Payload.MatchFound.RoomID {
		t.Fatalf("room ids differ or empty: %q vs %q", roomID, m2.Payload.MatchFound.RoomID)
	}
	if m1.Payload.MatchFound.Players != 2 || m2.Payload.MatchFound.Players != 2 {
		t.Fatalf("announced players: %d vs %d, want 2",
			m1.Payload.MatchFound.Players, m2.Payload.MatchFound.Players)
	}

	room, err := h.a.Room(roomID)
	if err != nil {
		t.Fatalf("room lookup %q: %v", roomID, err)
	}
	if got := room.Len(); got != 2 {
		t.Fatalf("room size=%d want 2", got)
	}
	if s1.Room() != room || s2.Room() != room {
		t.Fatalf("session room pointers do not match announced room")
	}
	requireStatus(t, h.mm, s1, queueStatusPlaying)
	requireStatus(t, h.mm, s2, queueStatusPlaying)
	if stored, _ := s1.GetString(sessionKeyRoomID); stored != roomID {
		t.Fatalf("stored room id=%q want %q", stored, roomID)
	}
}

// TestAccA2_DisconnectPurgesMainQueueWithinOneSecond covers acceptance A2 for a
// session queued alone: the slot is freed within one second of the TCP drop,
// cleanup is counted/observable, the status becomes left, and the dead peer
// receives no further match event.
func TestAccA2_DisconnectPurgesMainQueueWithinOneSecond(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(2), WithQueueLength(10))

	peer, session := h.connect("a2-1")
	if err := h.mm.AddToQueue(session); err != nil {
		t.Fatalf("AddToQueue: %v", err)
	}
	peer.waitKind(2*time.Second, "queue_joined")
	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 1 })
	inMain, inWait := h.queueMembership(session)
	if !inMain || inWait {
		t.Fatalf("precondition: session not in main queue (main=%v wait=%v)", inMain, inWait)
	}
	peer.drain()

	killStart := time.Now()
	peer.kill()
	if !peer.waitClosed(2 * time.Second) {
		t.Fatal("client did not observe its own close")
	}

	converged := false
	deadline := killStart.Add(time.Second)
	var stats Stats
	for time.Now().Before(deadline) {
		stats = h.mm.Stats()
		inMain, inWait = h.queueMembership(session)
		if stats.Queued == 0 && stats.Waiting == 0 && !inMain && !inWait && session.IsClosed() {
			converged = true
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	elapsed := time.Since(killStart)
	if !converged {
		t.Fatalf("queue state did not converge within 1s (elapsed=%v stats=%+v)", elapsed, stats)
	}
	if elapsed > time.Second {
		t.Fatalf("convergence took %v > 1s", elapsed)
	}
	if stats.DisconnectsCleaned < 1 {
		t.Fatalf("disconnect cleanup not counted: %+v", stats)
	}
	requireStatus(t, h.mm, session, queueStatusLeft)
	peer.expectNoEvent(250 * time.Millisecond)
}

// TestAccA2b_DeadCandidateNeverEntersRoom proves the A2/A8 cross-module invariant
// with a room size of 3: B drops while two players are queued; after purge the
// live A, C, D form a room of exactly three and B is never a member or recipient.
func TestAccA2b_DeadCandidateNeverEntersRoom(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(3), WithQueueLength(10))

	pa, sa := h.connect("a2b-a")
	defer pa.kill()
	pb, sb := h.connect("a2b-b")
	defer pb.kill()

	if err := h.mm.AddToQueue(sa); err != nil {
		t.Fatal(err)
	}
	pa.waitKind(2*time.Second, "queue_joined")
	if err := h.mm.AddToQueue(sb); err != nil {
		t.Fatal(err)
	}
	pb.waitKind(2*time.Second, "queue_joined")
	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 2 })

	// B disconnects before any room exists.
	pb.kill()
	if !pb.waitClosed(2 * time.Second) {
		t.Fatal("B did not close")
	}
	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 1 && st.Waiting == 0 })
	h.requireNotQueued(sb, "dead candidate B")
	requireStatus(t, h.mm, sb, queueStatusLeft)
	pb.expectNoEvent(200 * time.Millisecond)
	pa.expectNoEvent(150 * time.Millisecond)

	// Two more live players bring the live main queue to three.
	pc, sc := h.connect("a2b-c")
	defer pc.kill()
	pd, sd := h.connect("a2b-d")
	defer pd.kill()
	if err := h.mm.AddToQueue(sc); err != nil {
		t.Fatal(err)
	}
	pc.waitKind(2*time.Second, "queue_joined")
	if err := h.mm.AddToQueue(sd); err != nil {
		t.Fatal(err)
	}
	pd.waitKind(2*time.Second, "queue_joined")

	ma := pa.waitKind(2*time.Second, "match_found")
	roomID := ma.Payload.MatchFound.RoomID
	if ma.Payload.MatchFound.Players != 3 {
		t.Fatalf("players=%d want 3", ma.Payload.MatchFound.Players)
	}
	for _, p := range []*accPeer{pc, pd} {
		ev := p.waitKind(2*time.Second, "match_found")
		if ev.Payload.MatchFound.RoomID != roomID || ev.Payload.MatchFound.Players != 3 {
			t.Fatalf("peer got room=%q players=%d, want %q/3",
				ev.Payload.MatchFound.RoomID, ev.Payload.MatchFound.Players, roomID)
		}
	}

	room, err := h.a.Room(roomID)
	if err != nil {
		t.Fatalf("room: %v", err)
	}
	if room.Len() != 3 {
		t.Fatalf("room size=%d want 3", room.Len())
	}
	for _, s := range []*adler.Session{sa, sc, sd} {
		if s.Room() != room {
			t.Fatal("live session missing from announced room")
		}
	}
	for _, member := range room.Sessions() {
		if member == sb || member.IsClosed() {
			t.Fatal("disconnected session B entered the room or a closed member is present")
		}
	}
	h.requireNotQueued(sa, "matched A")
	h.requireNotQueued(sc, "matched C")
	h.requireNotQueued(sd, "matched D")
	pb.expectNoEvent(100 * time.Millisecond)
}

// TestAccA3_WaitingFIFOPromotion covers acceptance A3: with main capacity one,
// B and C wait in FIFO order. Removing the sole main player promotes B only;
// disconnecting promoted B then promotes C.
func TestAccA3_WaitingFIFOPromotion(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(10), WithQueueLength(1))

	pa, sa := h.connect("a3-a")
	defer pa.kill()
	pb, sb := h.connect("a3-b")
	defer pb.kill()
	pc, sc := h.connect("a3-c")
	defer pc.kill()

	if err := h.mm.AddToQueue(sa); err != nil {
		t.Fatal(err)
	}
	pa.waitKind(2*time.Second, "queue_joined")
	if err := h.mm.AddToQueue(sb); err != nil {
		t.Fatal(err)
	}
	pb.waitKind(2*time.Second, "wait_queue_joined")
	if err := h.mm.AddToQueue(sc); err != nil {
		t.Fatal(err)
	}
	pc.waitKind(2*time.Second, "wait_queue_joined")

	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 1 && st.Waiting == 2 })
	if main, wait := h.queueMembership(sb); main || !wait {
		t.Fatalf("B should be waiting: main=%v wait=%v", main, wait)
	}
	if main, wait := h.queueMembership(sc); main || !wait {
		t.Fatalf("C should be waiting: main=%v wait=%v", main, wait)
	}

	// Removing A frees exactly one main slot -> oldest waiter B promoted.
	if err := h.mm.RemoveFromQueue(sa); err != nil {
		t.Fatalf("RemoveFromQueue(A): %v", err)
	}
	promotedB := pb.waitKind(2*time.Second, "promoted")
	if promotedB.Payload.PromotedToQueue == nil {
		t.Fatalf("B did not receive promotion: %#v", promotedB.Payload)
	}
	h.requireNotQueued(sa, "removed A")
	requireStatus(t, h.mm, sb, queueStatusQueued)
	if main, wait := h.queueMembership(sb); !main || wait {
		t.Fatalf("B should now be main-only: main=%v wait=%v", main, wait)
	}
	if main, wait := h.queueMembership(sc); main || !wait {
		t.Fatalf("C should still be waiting: main=%v wait=%v", main, wait)
	}
	pc.expectNoEvent(150 * time.Millisecond)
	pa.expectNoEvent(150 * time.Millisecond)

	// Disconnect the promoted main-queue player B; the slot frees and C is
	// promoted next in FIFO order.
	pb.drain()
	pb.kill()
	if !pb.waitClosed(2 * time.Second) {
		t.Fatal("B did not close")
	}
	promotedC := pc.waitKind(2*time.Second, "promoted")
	if promotedC.Payload.PromotedToQueue == nil {
		t.Fatalf("C did not receive promotion after B disconnect: %#v", promotedC.Payload)
	}
	requireStatus(t, h.mm, sc, queueStatusQueued)
	if main, wait := h.queueMembership(sc); !main || wait {
		t.Fatalf("C should be main-only after promotion: main=%v wait=%v", main, wait)
	}
	h.requireNotQueued(sb, "disconnected promoted B")
	requireStatus(t, h.mm, sb, queueStatusLeft)
	pb.expectNoEvent(150 * time.Millisecond)
}

// TestAccA4_RejectedRemovalIsCompensated covers acceptance A4 with a real
// WebSocket session and a deterministically full command buffer: the rejected
// RemoveFromQueue returns ErrMatchmakerBusy, but the backlogged removal is
// applied by the worker after it resumes, so the session never sticks.
func TestAccA4_RejectedRemovalIsCompensated(t *testing.T) {
	h := newAccHarness(t,
		WithRoomSize(10),
		WithQueueLength(10),
		WithCommandBuffer(1),
	)

	peer, session := h.connect("a4-1")
	defer peer.kill()
	if err := h.mm.AddToQueue(session); err != nil {
		t.Fatalf("AddToQueue: %v", err)
	}
	peer.waitKind(2*time.Second, "queue_joined")
	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 1 })

	// Park the worker between passes so the one-slot command buffer stays full.
	resume := make(chan struct{})
	h.mm.pauseReq <- resume
	<-resume // worker parked acknowledgement

	// Fill the buffer with a decoy command for a session that is not queued.
	h.mm.commands <- matchmakingCommand{
		kind:    matchmakingCommandRemove,
		session: &adler.Session{},
	}

	err := h.mm.RemoveFromQueue(session)
	if !errors.Is(err, ErrMatchmakerBusy) {
		t.Fatalf("RemoveFromQueue on full buffer: got=%v want %v", err, ErrMatchmakerBusy)
	}
	if stats := h.mm.Stats(); stats.CommandsRejected == 0 {
		t.Fatal("busy rejection was not counted")
	}

	// Release the worker. The rejected removal was recorded in the compensation
	// backlog and must be drained on the next pass.
	resume <- struct{}{}
	<-resume // worker resumed acknowledgement

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		inMain, inWait := h.queueMembership(session)
		if !inMain && !inWait && h.mm.Stats().Queued == 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	h.requireNotQueued(session, "after compensated rejected removal")
	requireStatus(t, h.mm, session, queueStatusLeft)
}

// TestAccA5_DuplicateEnqueueKeepsSingleMembership covers the duplicate-enqueue
// boundary: repeated AddToQueue calls leave exactly one queue membership and
// answer duplicates with queue_error events.
func TestAccA5_DuplicateEnqueueKeepsSingleMembership(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(10), WithQueueLength(2))

	peer, session := h.connect("a5-dup")
	defer peer.kill()

	for i := 0; i < 5; i++ {
		if err := h.mm.AddToQueue(session); err != nil {
			t.Fatalf("duplicate AddToQueue #%d: %v", i+1, err)
		}
	}

	joined := peer.waitKind(2*time.Second, "queue_joined")
	if joined.Payload.QueueJoined == nil {
		t.Fatalf("expected queue_joined, got %q", joined.kind())
	}
	errEvent := peer.waitKind(2*time.Second, "queue_error")
	if errEvent.Payload.QueueError == nil {
		t.Fatalf("expected queue_error for duplicate, got %#v", errEvent.Payload)
	}

	h.waitStats(time.Second, func(st Stats) bool { return st.Queued == 1 && st.Waiting == 0 })
	inMain, inWait := h.queueMembership(session)
	if !inMain || inWait {
		t.Fatalf("duplicate enqueue produced membership main=%v wait=%v", inMain, inWait)
	}
	requireStatus(t, h.mm, session, queueStatusQueued)
	if session.Room() != nil {
		t.Fatalf("queued session unexpectedly in room %v", session.Room())
	}
}

// TestAccA5b_ConcurrentEnqueueAndDisconnect runs 50 real sessions through a
// simultaneous enqueue/kill race and verifies the unique-membership and
// no-queue-plus-room invariants for every interleaving.
func TestAccA5b_ConcurrentEnqueueAndDisconnect(t *testing.T) {
	h := newAccHarness(t, WithRoomSize(10), WithQueueLength(10), WithCommandBuffer(4096))

	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("a5b-%d", i)
		peer, session := h.connect(id)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var addErr error
		var errMu sync.Mutex
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if err := h.mm.AddToQueue(session); err != nil {
				errMu.Lock()
				addErr = err
				errMu.Unlock()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			peer.kill()
		}()
		close(start)
		wg.Wait()
		// If the disconnect won the race far enough that the server session is
		// already marked closed, AddToQueue is allowed to reject with
		// ErrSessionClosed; the queue invariants below are the actual contract.
		if addErr != nil && !errors.Is(addErr, adler.ErrSessionClosed) {
			t.Fatalf("concurrent AddToQueue: %v", addErr)
		}

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			inMain, inWait := h.queueMembership(session)
			if !inMain && !inWait && session.IsClosed() {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		h.requireNotQueued(session, "concurrent enqueue/disconnect")
		if session.Room() != nil {
			t.Fatalf("session raced into a room during enqueue/disconnect: %v", session.Room())
		}
		peer.kill()
	}
}

// TestAccA8_StraddleBroadcastConsistency drives repeated real-connection
// storms where half the peers drop while matches are being assembled and
// announced. For every room that a live peer was told about, room membership,
// session room pointers, the announced player count, and the surviving
// recipients must agree, and no room may contain a closed session.
func TestAccA8_StraddleBroadcastConsistency(t *testing.T) {
	for round := 0; round < 4; round++ {
		t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
			h := newAccHarness(t,
				WithRoomSize(2),
				WithQueueLength(128),
				WithCommandBuffer(4096),
			)

			const n = 20
			peers := make([]*accPeer, n)
			sessions := make([]*adler.Session, n)
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("a8-r%d-%d", round, i)
				peers[i], sessions[i] = h.connect(id)
				if err := h.mm.AddToQueue(sessions[i]); err != nil {
					t.Fatalf("AddToQueue[%d]: %v", i, err)
				}
			}

			// Burst-kill the even-indexed peers while the worker is matching.
			var killWg sync.WaitGroup
			for i := 0; i < n; i += 2 {
				killWg.Add(1)
				go func(idx int) {
					defer killWg.Done()
					peers[idx].kill()
				}(i)
			}
			killWg.Wait()

			// Collect every MatchFound event delivered to the surviving odd peers.
			announcedPlayers := map[string]int32{}
			reporters := map[string]map[int]struct{}{}
			collectDeadline := time.Now().Add(2 * time.Second)
			lastProgress := time.Now()
			collect := func() bool {
				progress := false
				for i := 1; i < n; i += 2 {
					for {
						event, ok := peers[i].tryNext()
						if !ok {
							break
						}
						progress = true
						if mf := event.Payload.MatchFound; mf != nil {
							announcedPlayers[mf.RoomID] = mf.Players
							if reporters[mf.RoomID] == nil {
								reporters[mf.RoomID] = map[int]struct{}{}
							}
							reporters[mf.RoomID][i] = struct{}{}
						}
					}
				}
				return progress
			}
			for time.Now().Before(collectDeadline) {
				if collect() {
					lastProgress = time.Now()
				}
				// Once the command channel is drained and events have been quiet
				// for a short window, the storm outcome is settled.
				if len(h.mm.commands) == 0 && time.Since(lastProgress) > 250*time.Millisecond {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			// Final drain after the collection window so late frames are counted.
			time.Sleep(100 * time.Millisecond)
			collect()

			// Every killed session must be out of both queue maps within 1s.
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				allGone := true
				for i := 0; i < n; i += 2 {
					inMain, inWait := h.queueMembership(sessions[i])
					if inMain || inWait {
						allGone = false
						break
					}
				}
				if allGone && h.disconnects.Load() >= int64(n/2) {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			for i := 0; i < n; i += 2 {
				h.requireNotQueued(sessions[i], fmt.Sprintf("killed peer %d", i))
			}

			if len(announcedPlayers) == 0 {
				t.Fatalf("round %d: no MatchFound event reached a live peer; stats=%+v", round, h.mm.Stats())
			}

			// Global no-ghost invariant across every surviving room.
			for _, room := range h.a.Rooms() {
				for _, member := range room.Sessions() {
					if member.IsClosed() {
						t.Fatalf("room %s contains closed session %p", room.Name(), member)
					}
					if member.Room() != room {
						t.Fatalf("room %s has member whose Room() pointer differs", room.Name())
					}
				}
			}

			// Per-announced-room three-way consistency.
			for roomID, players := range announcedPlayers {
				room, err := h.a.Room(roomID)
				if err != nil {
					t.Fatalf("announced room %q no longer exists: %v", roomID, err)
				}
				members := room.Sessions()
				if int32(len(members)) > players {
					t.Fatalf("room %s has %d members but announced %d players", roomID, len(members), players)
				}

				oddMembers := 0
				for _, member := range members {
					if member.IsClosed() {
						t.Fatalf("room %s has a closed member", roomID)
					}
					if member.Room() != room {
						t.Fatalf("room %s member pointer mismatch", roomID)
					}
					if status, ok := mmStatus(h.mm, member); !ok || status != queueStatusPlaying {
						t.Fatalf("room %s member status=%q ok=%v", roomID, status, ok)
					}
					for i := 1; i < n; i += 2 {
						if sessions[i] == member {
							oddMembers++
						}
					}
				}

				reps := reporters[roomID]
				if oddMembers != len(reps) {
					t.Fatalf("room %s: %d live odd members but %d odd peers received MatchFound",
						roomID, oddMembers, len(reps))
				}
				for idx := range reps {
					if sessions[idx].Room() != room {
						t.Fatalf("reporter peer %d for room %s is not a current member", idx, roomID)
					}
				}
			}

			// Tear down the surviving peers and wait for all server disconnects
			// before the subtest harness cleanup closes the matchmaker.
			for i := 1; i < n; i += 2 {
				peers[i].kill()
			}
			if !h.waitDisconnects(int64(n), 2*time.Second) {
				t.Fatalf("only %d/%d disconnect callbacks observed", h.disconnects.Load(), n)
			}
		})
	}
}

// mmStatus is a small helper so the room loop reads status without the method
// receiver in every call.
func mmStatus(m *Matchmaker, s *adler.Session) (string, bool) {
	return m.Status(s)
}
