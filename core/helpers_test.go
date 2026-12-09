package core

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// registerTestRoomTypes registers a set of room types used across the core recovery tests.
// Must be called while the server is considered stopped.
func registerTestRoomTypes() {
	roomTypes = make(map[string]*RoomType)
	NewRoomType("default", false).
		EnableBroadcastUserEnter().
		EnableBroadcastUserLeave()
	NewRoomType("serverOnly", true)
	NewRoomType("quiet", false)
}

func testSetup(t *testing.T) {
	t.Helper()
	ResetServerState() // also flips serverStarted off, so room types can be (re)registered
	registerTestRoomTypes()
	SettingsSet(false, "!server!", true, false, false, false, 255)
	SetServerStarted(true)
}

// testClient wraps the client side of a websocket pair with a continuous background reader
// goroutine, mirroring the production per-connection read loop. Messages are buffered and can be
// inspected without ever using read deadlines (which are fragile across platforms). This is the
// correct way to observe server-pushed notifications like room destruction.
type testClient struct {
	conn    *websocket.Conn
	mu      sync.Mutex
	msgs    []map[string]map[string]interface{}
	done    chan struct{}
	closed  bool
	closeMu sync.Mutex
}

func newTestClient(t *testing.T, serverConn **websocket.Conn) (*testClient, func()) {
	t.Helper()
	up := websocket.Upgrader{}
	srvConns := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		srvConns <- c
	}))
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	client, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial: %v", err)
	}
	sc := <-srvConns
	if serverConn != nil {
		*serverConn = sc
	}
	tc := &testClient{conn: client, done: make(chan struct{})}
	go tc.pump()
	cleanup := func() {
		tc.close()
		sc.Close()
		srv.Close()
	}
	return tc, cleanup
}

func (tc *testClient) pump() {
	defer close(tc.done)
	for {
		var msg map[string]map[string]interface{}
		if err := tc.conn.ReadJSON(&msg); err != nil {
			return
		}
		tc.mu.Lock()
		tc.msgs = append(tc.msgs, msg)
		tc.mu.Unlock()
	}
}

func (tc *testClient) close() {
	tc.closeMu.Lock()
	defer tc.closeMu.Unlock()
	if tc.closed {
		return
	}
	tc.closed = true
	_ = tc.conn.Close()
}

// messages returns a snapshot copy of everything received so far.
func (tc *testClient) messages() []map[string]map[string]interface{} {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	out := make([]map[string]map[string]interface{}, len(tc.msgs))
	copy(out, tc.msgs)
	return out
}

// waitFor polls briefly for at least min messages to arrive.
func (tc *testClient) waitFor(min int) []map[string]map[string]interface{} {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(tc.messages()) >= min {
			return tc.messages()
		}
		time.Sleep(5 * time.Millisecond)
	}
	return tc.messages()
}

// waitUntil polls until the predicate is true or the timeout elapses. This avoids counting
// messages (an earlier message can satisfy a bare count before the target arrives).
func (tc *testClient) waitUntil(pred func([]map[string]map[string]interface{}) bool) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pred(tc.messages()) {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return pred(tc.messages())
}

// hasResponse reports whether any buffered message is a client-action response for the given
// action, optionally requiring it to carry an error payload.
func (tc *testClient) hasResponse(action string, requireErr bool) bool {
	for _, m := range tc.messages() {
		body, ok := m["c"]
		if !ok || body["a"] != action {
			continue
		}
		if requireErr {
			if _, hasErr := body["e"]; hasErr {
				return true
			}
			continue
		}
		return true
	}
	return false
}

// hasServerAction reports whether any buffered message carries the given server push action key.
func (tc *testClient) hasServerAction(action string) bool {
	for _, m := range tc.messages() {
		if _, ok := m[action]; ok {
			return true
		}
	}
	return false
}

// wsPair returns a connected client/server websocket pair backed by an httptest server.
func wsPair(t *testing.T) (*websocket.Conn, *websocket.Conn, func()) {
	t.Helper()
	var serverConn *websocket.Conn
	tc, cleanup := newTestClient(t, &serverConn)
	return tc.conn, serverConn, cleanup
}

// loginTestUser creates a User with a real socket and returns it together with the connID,
// the observing testClient, and a cleanup func.
func loginTestUserWithClient(t *testing.T, name string) (*User, string, *testClient, func()) {
	t.Helper()
	var serverConn *websocket.Conn
	tc, wsCleanup := newTestClient(t, &serverConn)
	var clientMux sync.Mutex
	var connUser *User
	connID, gErr := Login(name, -1, "", true, false, serverConn, &connUser, &clientMux)
	if gErr.ID != 0 {
		wsCleanup()
		t.Fatalf("login %s: %s", name, gErr.Message)
	}
	u, err := GetUser(name)
	if err != nil {
		wsCleanup()
		t.Fatalf("get user %s: %v", name, err)
	}
	return u, connID, tc, wsCleanup
}

func loginTestUser(t *testing.T, name string) (*User, string, *websocket.Conn, func()) {
	u, connID, tc, cleanup := loginTestUserWithClient(t, name)
	return u, connID, tc.conn, cleanup
}
