package adler_test

import (
	"sync"
	"testing"
	"time"

	"github.com/catalinfl/adler"
)

// TestOnDisconnectHooksRunAlongsideHandleDisconnect verifies that the additive
// OnDisconnect observer list fires for every session end in registration order,
// and that the single HandleDisconnect callback is still invoked afterwards.
// This is the contract the matchmaker relies on to clean queues without taking
// over the application's disconnect slot.
func TestOnDisconnectHooksRunAlongsideHandleDisconnect(t *testing.T) {
	a := adler.New()

	var orderMu sync.Mutex
	order := make([]string, 0, 3)
	hook1Done := make(chan struct{}, 1)
	hook2Done := make(chan struct{}, 1)
	handlerDone := make(chan struct{}, 1)

	a.OnDisconnect(func(*adler.Session) {
		orderMu.Lock()
		order = append(order, "hook1")
		orderMu.Unlock()
		hook1Done <- struct{}{}
	})
	a.OnDisconnect(func(*adler.Session) {
		orderMu.Lock()
		order = append(order, "hook2")
		orderMu.Unlock()
		hook2Done <- struct{}{}
	})
	a.HandleDisconnect(func(*adler.Session) {
		orderMu.Lock()
		order = append(order, "handler")
		orderMu.Unlock()
		handlerDone <- struct{}{}
	})

	c, s := setupSingleSession(t, a)

	if s.IsClosed() {
		t.Fatal("freshly connected session should not be closed")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	waitSignal(t, hook1Done, "first OnDisconnect hook not called")
	waitSignal(t, hook2Done, "second OnDisconnect hook not called")
	waitSignal(t, handlerDone, "HandleDisconnect not called")

	if !s.IsClosed() {
		t.Fatal("Session.IsClosed should be true after the disconnect lifecycle")
	}

	orderMu.Lock()
	got := append([]string(nil), order...)
	orderMu.Unlock()
	if len(got) != 3 || got[0] != "hook1" || got[1] != "hook2" || got[2] != "handler" {
		t.Fatalf("disconnect callback order=%v want [hook1 hook2 handler]", got)
	}
}

// TestSessionCloseReleasesRoomMembership verifies the close-time room leave
// safety net: when a session ends while it belongs to a room, the room loses
// the member and the session's room pointer is cleared.
func TestSessionCloseReleasesRoomMembership(t *testing.T) {
	a := adler.New(adler.WithDeleteRoomOnEmpty(false))
	room := a.NewRoom("close-leave")

	c, s := setupSingleSession(t, a)
	if err := room.Join(s); err != nil {
		t.Fatalf("join room: %v", err)
	}
	if room.Len() != 1 || s.Room() != room {
		t.Fatalf("precondition failed: len=%d room=%v", room.Len(), s.Room())
	}

	if err := c.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if room.Len() == 0 && s.Room() == nil && s.IsClosed() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("room membership not released after close: len=%d sessionRoom=%v closed=%v",
		room.Len(), s.Room(), s.IsClosed())
}
