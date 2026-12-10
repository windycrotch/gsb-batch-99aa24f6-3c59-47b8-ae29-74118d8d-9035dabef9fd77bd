package matchmaking_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/catalinfl/adler"
	matchmaking "github.com/catalinfl/adler/matchmaker"
)

// TestPublicAPI_AutoCleanupOnDisconnect uses exactly the wiring documented in
// the README: the connect hook only calls AddToQueue; the application does not
// register a disconnect removal. The matchmaker subscribes to Adler disconnect
// events itself, so a dropped queued session is purged within the convergence
// window and a later pair forms a room that never contains the dead session.
//
// It drives real WebSocket connections through the exported API only.
func TestPublicAPI_AutoCleanupOnDisconnect(t *testing.T) {
	a := adler.New(
		adler.WithDispatchAsync(true),
		adler.WithMessageBufferSize(32),
	)
	mm := matchmaking.NewMatchmaker(a,
		matchmaking.WithRoomSize(2),
		matchmaking.WithQueueLength(10),
	)

	sessions := make(chan *adler.Session, 16)
	a.HandleConnect(func(s *adler.Session) {
		if err := mm.AddToQueue(s); err != nil {
			t.Logf("AddToQueue during connect: %v", err)
		}
		sessions <- s
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))
	defer srv.Close()

	// First peer joins the main queue alone.
	dead := dialWS(t, wsURL(srv.URL)+"?cid=public-dead")
	defer dead.Close()
	deadSession := waitSession(t, sessions, "dead session not captured")
	joined := waitQueueEvent(t, dead)
	if joined.Payload.QueueJoined == nil {
		t.Fatalf("expected QueueJoined, got %#v", joined.Payload)
	}

	// Drop the connection without a close handshake.
	if err := dead.Close(); err != nil {
		t.Fatalf("close dead client: %v", err)
	}
	select {
	case <-dead.handler.errc:
	case <-time.After(2 * time.Second):
		t.Fatal("dead client did not observe connection close")
	}

	// Exported observability: queue counters converge to zero within one second.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st := mm.Stats()
		if st.Queued == 0 && st.Waiting == 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	st := mm.Stats()
	if st.Queued != 0 || st.Waiting != 0 {
		t.Fatalf("dead session remained in queues: %+v", st)
	}
	if status, ok := mm.Status(deadSession); !ok || status != "left" {
		t.Fatalf("dead session status=%q ok=%v want left", status, ok)
	}

	// The dead peer must not receive any further match event.
	select {
	case msg := <-dead.handler.msgs:
		msg.Close()
		t.Fatalf("disconnected peer received another server message")
	case <-time.After(200 * time.Millisecond):
	}

	// Two fresh live peers form a room of exactly two. Dial both before
	// waiting for match events so the room can actually be assembled.
	live1 := dialWS(t, wsURL(srv.URL)+"?cid=public-live-1")
	defer live1.Close()
	live2 := dialWS(t, wsURL(srv.URL)+"?cid=public-live-2")
	defer live2.Close()
	liveSession1 := waitSession(t, sessions, "live session 1 not captured")
	liveSession2 := waitSession(t, sessions, "live session 2 not captured")

	roomID1 := waitMatchRoomID(t, live1)
	roomID2 := waitMatchRoomID(t, live2)

	if roomID1 != roomID2 {
		t.Fatalf("live peers matched into different rooms: %q vs %q", roomID1, roomID2)
	}
	room, err := a.Room(roomID1)
	if err != nil {
		t.Fatalf("room lookup: %v", err)
	}
	if room.Len() != 2 {
		t.Fatalf("room size=%d want 2 (dead session leaked?)", room.Len())
	}
	if liveSession1.Room() != room || liveSession2.Room() != room {
		t.Fatal("live session room pointers do not match the announced room")
	}
	for _, member := range room.Sessions() {
		if member == deadSession {
			t.Fatal("disconnected session was pulled into the new room")
		}
		if member.IsClosed() {
			t.Fatal("room contains a closed session")
		}
	}
}

// TestPublicAPI_RejectsOperationsOnClosedAndNilSessions checks the exported
// error contract used by applications wiring the matchmaker themselves.
func TestPublicAPI_RejectsOperationsOnClosedAndNilSessions(t *testing.T) {
	a := adler.New()
	mm := matchmaking.NewMatchmaker(a)
	defer mm.Close()

	if err := mm.AddToQueue(nil); !errors.Is(err, matchmaking.ErrSessionNil) {
		t.Fatalf("AddToQueue(nil): got=%v want %v", err, matchmaking.ErrSessionNil)
	}
	if err := mm.RemoveFromQueue(nil); !errors.Is(err, matchmaking.ErrSessionNil) {
		t.Fatalf("RemoveFromQueue(nil): got=%v want %v", err, matchmaking.ErrSessionNil)
	}

	sessions := make(chan *adler.Session, 1)
	disconnected := make(chan struct{}, 1)
	a.HandleConnect(func(s *adler.Session) { sessions <- s })
	a.HandleDisconnect(func(*adler.Session) { disconnected <- struct{}{} })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))
	defer srv.Close()

	c := dialWS(t, wsURL(srv.URL)+"?cid=public-closed")
	defer c.Close()
	s := waitSession(t, sessions, "session not captured")

	if err := c.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}
	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("disconnect handler not called")
	}

	if !s.IsClosed() {
		t.Fatal("Session.IsClosed should report true after disconnect")
	}
	if err := mm.AddToQueue(s); !errors.Is(err, adler.ErrSessionClosed) {
		t.Fatalf("AddToQueue on closed session: got=%v want %v", err, adler.ErrSessionClosed)
	}
	// Removal of a closed session is still accepted (cleanup path).
	if err := mm.RemoveFromQueue(s); err != nil {
		t.Fatalf("RemoveFromQueue on closed session should be accepted: %v", err)
	}
}
