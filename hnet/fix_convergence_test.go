package hnet

// Convergence regression tests for the online-presence / spectate / status
// fixes. All identifiers use the fixcv prefix so they cannot collide with
// externally injected acceptance tests (e.g. TestConcurrentLoginSpectate).

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hexis-revival/hexagon/common"
)

const fixcvCleanupDeadline = 2 * time.Second

func fixcvQuietLogger() *common.Logger {
	return common.CreateLogger("fixcv", common.QUIET)
}

func fixcvNewServer(t *testing.T) *HNetServer {
	t.Helper()

	server := NewServer("127.0.0.1", 0, fixcvQuietLogger(), nil)
	// Default sink discards accounting; tests that care override it.
	server.PlaytimeSink = func(uint32, int) {}

	return server
}

// ---------------------------------------------------------------------------
// Frame helpers over net.Pipe (the same transport the acceptance harness uses)
// ---------------------------------------------------------------------------

type fixcvFrame struct {
	id      uint32
	payload []byte
	err     error
}

type fixcvCollector struct {
	mu     sync.Mutex
	frames []fixcvFrame
	signal chan struct{}
}

func newFixcvCollector() *fixcvCollector {
	return &fixcvCollector{signal: make(chan struct{}, 1)}
}

func (c *fixcvCollector) add(frame fixcvFrame) {
	c.mu.Lock()
	c.frames = append(c.frames, frame)
	c.mu.Unlock()

	select {
	case c.signal <- struct{}{}:
	default:
	}
}

func (c *fixcvCollector) waitID(id uint32, timeout time.Duration) (fixcvFrame, bool) {
	deadline := time.Now().Add(timeout)

	for {
		c.mu.Lock()
		for _, frame := range c.frames {
			if frame.id == id && frame.err == nil {
				c.mu.Unlock()
				return frame, true
			}
		}
		c.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fixcvFrame{}, false
		}

		select {
		case <-c.signal:
		case <-time.After(remaining):
			return fixcvFrame{}, false
		}
	}
}

func (c *fixcvCollector) waitError(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for {
		c.mu.Lock()
		for _, frame := range c.frames {
			if frame.err != nil {
				c.mu.Unlock()
				return true
			}
		}
		c.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}

		select {
		case <-c.signal:
		case <-time.After(remaining):
		}
	}
}

func (c *fixcvCollector) countID(id uint32) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	count := 0
	for _, frame := range c.frames {
		if frame.id == id && frame.err == nil {
			count++
		}
	}

	return count
}

// waitQuitForUser waits for a SERVER_USER_QUIT frame carrying the given user
// id. Collectors may already hold QUIT frames for other accounts (for
// example the kick of a duplicate login), so matching the uid is required.
func (c *fixcvCollector) waitQuitForUser(userID uint32, timeout time.Duration) (fixcvFrame, bool) {
	deadline := time.Now().Add(timeout)
	want := make([]byte, 4)
	binary.BigEndian.PutUint32(want, userID)

	matches := func(frame fixcvFrame) bool {
		if frame.id != SERVER_USER_QUIT || frame.err != nil || len(frame.payload) < 5 {
			return false
		}
		// QuitResponse serializes a leading u8 (0) followed by the u32 id.
		return bytes.Equal(frame.payload[1:5], want)
	}

	for {
		c.mu.Lock()
		for _, frame := range c.frames {
			if matches(frame) {
				c.mu.Unlock()
				return frame, true
			}
		}
		c.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fixcvFrame{}, false
		}

		select {
		case <-c.signal:
		case <-time.After(remaining):
			return fixcvFrame{}, false
		}
	}
}

type fixcvClient struct {
	conn   net.Conn
	reader *bufio.Reader
	col    *fixcvCollector
}

func fixcvDialPipe(t *testing.T) (*fixcvClient, net.Conn) {
	t.Helper()

	clientEnd, serverEnd := net.Pipe()
	client := &fixcvClient{
		conn:   clientEnd,
		reader: bufio.NewReaderSize(clientEnd, 64*1024),
		col:    newFixcvCollector(),
	}

	go client.collect()

	return client, serverEnd
}

func (c *fixcvClient) collect() {
	for {
		id, payload, err := c.readFrame()
		c.col.add(fixcvFrame{id: id, payload: payload, err: err})

		if err != nil {
			return
		}
	}
}

func (c *fixcvClient) readFrame() (uint32, []byte, error) {
	header := make([]byte, HNET_PACKET_SIZE)

	if _, err := io.ReadFull(c.reader, header); err != nil {
		return 0, nil, err
	}

	if header[0] != 0x87 {
		return 0, nil, fmt.Errorf("invalid magic byte %#x", header[0])
	}

	packetID := binary.BigEndian.Uint32(header[1:5])
	packetSize := binary.BigEndian.Uint32(header[5:9])

	if packetSize > maxFramePayload {
		return packetID, nil, fmt.Errorf("frame payload too large: %d", packetSize)
	}

	payload := make([]byte, packetSize)

	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return packetID, nil, err
	}

	return packetID, payload, nil
}

func (c *fixcvClient) writeFrame(packetID uint32, payload []byte) error {
	frame := make([]byte, 0, HNET_PACKET_SIZE+len(payload))
	frame = append(frame, 0x87)

	header := make([]byte, 8)
	binary.BigEndian.PutUint32(header[0:4], packetID)
	binary.BigEndian.PutUint32(header[4:8], uint32(len(payload)))

	frame = append(frame, header...)
	frame = append(frame, payload...)

	_, err := c.conn.Write(frame)
	return err
}

func (c *fixcvClient) writePacket(packetID uint32, packet Serializable) {
	stream := common.NewIOStream([]byte{}, binary.BigEndian)
	packet.Serialize(stream)

	if err := c.writeFrame(packetID, stream.Get()); err != nil {
		panic(fmt.Sprintf("write packet %d: %s", packetID, err))
	}
}

func (c *fixcvClient) login(t *testing.T, name string) {
	t.Helper()

	request := &LoginRequest{
		Username: name,
		Password: "password",
		Client: &ClientInfo{
			Version:        &VersionInfo{Major: 1, Minor: 0, Patch: 0},
			ExecutableHash: strings.Repeat("a", 32),
			Adapters:       []string{"eth0"},
			AdaptersHash:   strings.Repeat("b", 32),
			UninstallId:    strings.Repeat("c", 32),
			DiskSignature:  strings.Repeat("d", 32),
		},
	}

	stream := common.NewIOStream([]byte{}, binary.BigEndian)
	request.Serialize(stream)

	if err := c.writeFrame(CLIENT_LOGIN, stream.Get()); err != nil {
		t.Fatalf("write login for %q: %s", name, err)
	}

	if _, ok := c.col.waitID(SERVER_LOGIN_RESPONSE, 5*time.Second); !ok {
		t.Fatalf("login %q: timed out waiting for login response", name)
	}
}

func (c *fixcvClient) close() {
	_ = c.conn.Close()
}

func fixcvWaitUntil(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("condition not met within %s: %s", timeout, message)
}

// fixcvLoginRecorder captures the Player instance created for each login name.
type fixcvLoginRecorder struct {
	mu      sync.Mutex
	players map[string]*Player
}

func newFixcvLoginRecorder() *fixcvLoginRecorder {
	return &fixcvLoginRecorder{players: make(map[string]*Player)}
}

func (r *fixcvLoginRecorder) record(name string, player *Player) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.players[name] = player
}

func (r *fixcvLoginRecorder) get(name string) *Player {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.players[name]
}

// fixcvInstallLoginFake replaces the real database-backed login handler with
// one that drives the same OnLoginSuccess registration/kick/fanout path using
// an in-memory user.
func fixcvInstallLoginFake(t *testing.T, resolveID func(username string) uint32) *fixcvLoginRecorder {
	t.Helper()

	original := Handlers[CLIENT_LOGIN]
	recorder := newFixcvLoginRecorder()

	Handlers[CLIENT_LOGIN] = func(stream *common.IOStream, player *Player) error {
		request := ReadLoginRequest(stream)
		if request == nil {
			return fmt.Errorf("failed to read fake login request")
		}

		// Mirror the real login handlers: the client info is part of the
		// session and is serialized into the login response.
		player.Client = request.Client

		userID := resolveID(request.Username)
		recorder.record(request.Username, player)

		return player.OnLoginSuccess("", &common.User{
			Id:    int(userID),
			Name:  request.Username,
			Stats: common.Stats{UserId: int(userID)},
		})
	}

	t.Cleanup(func() {
		Handlers[CLIENT_LOGIN] = original
	})

	return recorder
}

func fixcvStartConnection(t *testing.T, server *HNetServer) (*fixcvClient, net.Conn) {
	t.Helper()

	client, serverEnd := fixcvDialPipe(t)
	go server.HandleConnection(serverEnd)

	t.Cleanup(client.close)

	return client, serverEnd
}

// ---------------------------------------------------------------------------
// Collection invariants
// ---------------------------------------------------------------------------

func TestFixCV79085CollectionIdentityConditionalRemove(t *testing.T) {
	collection := NewPlayerCollection()
	logger := fixcvQuietLogger()

	oldSession := &Player{Info: &UserInfo{Id: 1, Name: "alice"}, Logger: logger}
	newSession := &Player{Info: &UserInfo{Id: 1, Name: "alice"}, Logger: logger}

	collection.Add(oldSession)
	collection.Add(newSession)

	if collection.Count() != 1 {
		t.Fatalf("Count=%d want 1", collection.Count())
	}

	if collection.ByID(1) != newSession {
		t.Fatal("expected newest session to own the id mapping")
	}

	// The old session's late disconnect cleanup must not delete the new one.
	collection.Remove(oldSession)

	if collection.Count() != 1 {
		t.Fatalf("Count after stale remove=%d want 1", collection.Count())
	}

	if collection.ByID(1) != newSession {
		t.Fatal("identity-conditional Remove deleted the replacement session")
	}

	collection.Remove(newSession)

	if collection.Count() != 0 {
		t.Fatalf("Count after final remove=%d want 0", collection.Count())
	}

	collection.Add(oldSession)
	collection.Add(newSession)

	drained := collection.Drain()
	if len(drained) != 1 || collection.Count() != 0 {
		t.Fatalf("Drain returned %d entries, Count=%d", len(drained), collection.Count())
	}
}

func TestFixCV79085CollectionConcurrentAccess(t *testing.T) {
	collection := NewPlayerCollection()
	logger := fixcvQuietLogger()

	var wg sync.WaitGroup

	for group := 0; group < 16; group++ {
		wg.Add(1)

		go func(group int) {
			defer wg.Done()

			for iteration := 0; iteration < 200; iteration++ {
				id := uint32(group%4 + 1)
				player := &Player{
					Info:   &UserInfo{Id: id, Name: "user"},
					Logger: logger,
				}

				collection.Add(player)
				_ = collection.ByID(id)
				_ = collection.ByName("user")
				_ = collection.All()
				_ = collection.Count()
				collection.Remove(player)
			}
		}(group)
	}

	wg.Wait()
}

// ---------------------------------------------------------------------------
// Status ordering and playtime accounting
// ---------------------------------------------------------------------------

func TestFixCV79085StatusOrderingAndPlaytimeOnce(t *testing.T) {
	var sinkMu sync.Mutex

	type playtimeCall struct {
		userID  uint32
		seconds int
	}

	var calls []playtimeCall

	server := fixcvNewServer(t)
	server.PlaytimeSink = func(userID uint32, seconds int) {
		sinkMu.Lock()
		calls = append(calls, playtimeCall{userID, seconds})
		sinkMu.Unlock()
	}

	player := &Player{
		Server: server,
		Info:   &UserInfo{Id: 42, Name: "status-user"},
		Stats:  NewUserStats(),
		Logger: fixcvQuietLogger(),
	}

	base := time.Now()
	player.Stats.Status = &Status{UserId: 42, Action: ACTION_IDLE, LastChanged: base}

	apply := func(status *Status, wantAccepted bool) {
		t.Helper()

		if accepted := player.ApplyStatus(status); accepted != wantAccepted {
			t.Fatalf("ApplyStatus(action=%d, at=%v) = %v, want %v",
				status.Action, status.LastChanged, accepted, wantAccepted)
		}
	}

	// Start playing at +10s.
	apply(&Status{UserId: 42, Action: ACTION_PLAYING, LastChanged: base.Add(10 * time.Second)}, true)

	// Beatmap switch while still playing: closes the first 60s segment once.
	apply(&Status{UserId: 42, Action: ACTION_PLAYING, LastChanged: base.Add(70 * time.Second)}, true)

	// Go idle at +100s: settles the remaining 30s.
	apply(&Status{UserId: 42, Action: ACTION_IDLE, LastChanged: base.Add(100 * time.Second)}, true)

	// A late old status (timestamp +50s, still playing) must be rejected and
	// must not accrue anything.
	apply(&Status{UserId: 42, Action: ACTION_PLAYING, LastChanged: base.Add(50 * time.Second)}, false)

	// Re-applying the same current idle status is a no-op for accounting.
	apply(&Status{UserId: 42, Action: ACTION_IDLE, LastChanged: base.Add(100 * time.Second)}, true)

	// A fresh playing segment of 30s.
	apply(&Status{UserId: 42, Action: ACTION_PLAYING, LastChanged: base.Add(200 * time.Second)}, true)
	apply(&Status{UserId: 42, Action: ACTION_IDLE, LastChanged: base.Add(230 * time.Second)}, true)

	// Long segment is capped at 5 hours (18000s).
	apply(&Status{UserId: 42, Action: ACTION_PLAYING, LastChanged: base.Add(300 * time.Second)}, true)
	apply(&Status{UserId: 42, Action: ACTION_IDLE, LastChanged: base.Add(300*time.Second + 6*time.Hour)}, true)

	sinkMu.Lock()
	got := append([]playtimeCall(nil), calls...)
	sinkMu.Unlock()

	want := []playtimeCall{
		{42, 60},
		{42, 30},
		{42, 30},
		{42, 18000},
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("playtime calls mismatch:\n got=%v\nwant=%v", got, want)
	}

	current := player.CurrentStatus()
	if current.Action != ACTION_IDLE || !current.LastChanged.Equal(base.Add(300*time.Second+6*time.Hour)) {
		t.Fatalf("current status not the newest: %+v", current)
	}

	// Disconnect settlement flushes an active segment exactly once.
	disconnectPlayer := &Player{
		Server: server,
		Info:   &UserInfo{Id: 43, Name: "disconnect-user"},
		Stats:  NewUserStats(),
		Logger: fixcvQuietLogger(),
	}
	disconnectPlayer.Stats.Status = &Status{
		UserId:      43,
		Action:      ACTION_PLAYING,
		LastChanged: time.Now().Add(-2500 * time.Millisecond),
	}

	disconnectPlayer.settlePlayingTime()
	disconnectPlayer.settlePlayingTime()
	disconnectPlayer.settlePlayingTime()

	sinkMu.Lock()
	var disconnectCalls []playtimeCall
	for _, call := range calls {
		if call.userID == 43 {
			disconnectCalls = append(disconnectCalls, call)
		}
	}
	sinkMu.Unlock()

	if len(disconnectCalls) != 1 {
		t.Fatalf("disconnect playtime settled %d times, want exactly 1: %v", len(disconnectCalls), disconnectCalls)
	}

	if disconnectCalls[0].seconds < 2 || disconnectCalls[0].seconds > 4 {
		t.Fatalf("disconnect settled seconds=%d outside expected range", disconnectCalls[0].seconds)
	}

	if disconnectPlayer.CurrentStatus().Action != ACTION_IDLE {
		t.Fatal("disconnect settlement did not close the playing segment")
	}
}

// ---------------------------------------------------------------------------
// End-to-end: duplicate login eviction + spectator disconnect cleanup
// ---------------------------------------------------------------------------

func TestFixCV79085DuplicateLoginAndSpectatorCleanup(t *testing.T) {
	server := fixcvNewServer(t)

	recorder := fixcvInstallLoginFake(t, func(username string) uint32 {
		switch username {
		case "host":
			return 2001
		case "spec":
			return 3001
		case "dupA", "dupB":
			return 1001
		default:
			t.Fatalf("unexpected login username %q", username)
			return 0
		}
	})

	hostClient, _ := fixcvStartConnection(t, server)
	hostClient.login(t, "host")

	specClient, _ := fixcvStartConnection(t, server)
	specClient.login(t, "spec")

	dupAClient, _ := fixcvStartConnection(t, server)
	dupAClient.login(t, "dupA")

	dupBClient, _ := fixcvStartConnection(t, server)
	dupBClient.login(t, "dupB")

	pHost := recorder.get("host")
	pSpec := recorder.get("spec")
	pDupA := recorder.get("dupA")
	pDupB := recorder.get("dupB")

	if pHost == nil || pSpec == nil || pDupA == nil || pDupB == nil {
		t.Fatal("login recorder missing players")
	}

	// The registry must converge on the newest session only.
	if count := server.Players.Count(); count != 3 {
		t.Fatalf("online count after duplicate login=%d want 3", count)
	}

	if server.Players.ByID(1001) != pDupB {
		t.Fatal("new duplicate session is not the registered session")
	}

	if server.Players.ByID(1001) == pDupA {
		t.Fatal("evicted old session still owns the account mapping")
	}

	// The old session must receive the revoke and its transport must close.
	if frame, ok := dupAClient.col.waitID(SERVER_LOGIN_REVOKED, fixcvCleanupDeadline); !ok || len(frame.payload) != 0 {
		t.Fatalf("old session did not receive empty LOGIN_REVOKED (ok=%v, payload=%x)", ok, frame.payload)
	}

	if !dupAClient.col.waitError(fixcvCleanupDeadline) {
		t.Fatal("old connection remained readable after duplicate-login eviction")
	}

	// The old read loop's deferred cleanup (and any concurrent duplicate
	// calls) must be idempotent and must not remove the replacement session.
	pDupA.OnDisconnect()

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pDupA.OnDisconnect()
		}()
	}
	wg.Wait()

	if count := server.Players.Count(); count != 3 {
		t.Fatalf("online count after stale cleanup=%d want 3", count)
	}

	if server.Players.ByID(1001) != pDupB {
		t.Fatal("stale old-session cleanup removed the replacement session")
	}

	// Spectator starts watching the host.
	specClient.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: 2001})

	if _, ok := hostClient.col.waitID(SERVER_START_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("host did not receive SERVER_START_SPECTATING")
	}

	if _, ok := specClient.col.waitID(SERVER_SPECTATE_STATUS_UPDATE, fixcvCleanupDeadline); !ok {
		t.Fatal("spectator did not receive initial status update")
	}

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost.Spectators.Count() == 1 && pSpec.CurrentHost() == pHost
	}, "spectator edge was not established")

	// Spectator exits abruptly without sending STOP: cleanup must be driven by
	// connection close within the deadline, bidirectionally.
	specClient.close()

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost.Spectators.Count() == 0
	}, "host spectator count did not return to zero after spectator disconnect")

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pSpec.CurrentHost() == nil
	}, "spectator Host pointer was not cleared after disconnect")

	if frame, ok := hostClient.col.waitID(SERVER_STOP_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("host did not receive SERVER_STOP_SPECTATING for departing spectator")
	} else if uid := binary.BigEndian.Uint32(frame.payload[1:5]); uid != 3001 {
		t.Fatalf("STOP_SPECTATING user id=%d want 3001", uid)
	}

	if frame, ok := hostClient.col.waitQuitForUser(3001, fixcvCleanupDeadline); !ok {
		t.Fatal("host did not receive SERVER_USER_QUIT for departing spectator 3001")
	} else if uid := binary.BigEndian.Uint32(frame.payload[1:5]); uid != 3001 {
		t.Fatalf("USER_QUIT user id=%d want 3001", uid)
	}

	// Tear down the remaining clients and verify the whole registry drains.
	dupBClient.close()
	hostClient.close()
	dupAClient.close()

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return server.Players.Count() == 0
	}, "online set did not drain after all connections closed")
}

func TestFixCV79085HostDisconnectClearsAllSpectators(t *testing.T) {
	server := fixcvNewServer(t)

	recorder := fixcvInstallLoginFake(t, func(username string) uint32 {
		switch username {
		case "host":
			return 2001
		case "s1":
			return 3001
		case "s2":
			return 3002
		default:
			t.Fatalf("unexpected login username %q", username)
			return 0
		}
	})

	hostClient, _ := fixcvStartConnection(t, server)
	hostClient.login(t, "host")

	spec1Client, _ := fixcvStartConnection(t, server)
	spec1Client.login(t, "s1")

	spec2Client, _ := fixcvStartConnection(t, server)
	spec2Client.login(t, "s2")

	pHost := recorder.get("host")
	pSpec1 := recorder.get("s1")
	pSpec2 := recorder.get("s2")

	spec1Client.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: 2001})
	spec2Client.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: 2001})

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost.Spectators.Count() == 2
	}, "host spectator count did not reach 2")

	if _, ok := hostClient.col.waitID(SERVER_START_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("host missed first START_SPECTATING")
	}

	// Host drops unexpectedly: every spectator edge must be reclaimed.
	hostClient.close()

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost.Spectators.Count() == 0
	}, "host spectator collection was not drained on host disconnect")

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pSpec1.CurrentHost() == nil && pSpec2.CurrentHost() == nil
	}, "spectator Host pointers were not reset when host disconnected")

	if _, ok := spec1Client.col.waitID(SERVER_USER_QUIT, fixcvCleanupDeadline); !ok {
		t.Fatal("spectator 1 did not receive host QUIT")
	}

	if _, ok := spec2Client.col.waitID(SERVER_USER_QUIT, fixcvCleanupDeadline); !ok {
		t.Fatal("spectator 2 did not receive host QUIT")
	}

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return server.Players.Count() == 2
	}, "registry should retain the two still-connected spectators")

	spec1Client.close()
	spec2Client.close()

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return server.Players.Count() == 0
	}, "registry did not drain after spectators closed")
}

// ---------------------------------------------------------------------------
// Plain connect/close must not grow the registry or leak state
// ---------------------------------------------------------------------------

func TestFixCV79085PlainConnectionsDoNotAccumulate(t *testing.T) {
	server := fixcvNewServer(t)

	for range 50 {
		client, serverEnd := fixcvDialPipe(t)
		done := make(chan struct{})

		go func(conn net.Conn) {
			server.HandleConnection(conn)
			close(done)
		}(serverEnd)

		client.close()

		select {
		case <-done:
		case <-time.After(fixcvCleanupDeadline):
			t.Fatal("HandleConnection did not return after client close")
		}
	}

	if count := server.Players.Count(); count != 0 {
		t.Fatalf("registry count after 50 plain connect/close cycles=%d want 0", count)
	}
}

// ---------------------------------------------------------------------------
// Spectate redirect reclaims the old edge and routes offline targets safely
// ---------------------------------------------------------------------------

func TestFixCV79085SpectateRedirectAndOfflineTarget(t *testing.T) {
	server := fixcvNewServer(t)

	recorder := fixcvInstallLoginFake(t, func(username string) uint32 {
		switch username {
		case "host1":
			return 2001
		case "host2":
			return 2002
		case "viewer":
			return 3001
		default:
			t.Fatalf("unexpected login username %q", username)
			return 0
		}
	})

	host1Client, _ := fixcvStartConnection(t, server)
	host1Client.login(t, "host1")

	host2Client, _ := fixcvStartConnection(t, server)
	host2Client.login(t, "host2")

	viewerClient, _ := fixcvStartConnection(t, server)
	viewerClient.login(t, "viewer")

	pHost1 := recorder.get("host1")
	pHost2 := recorder.get("host2")
	pViewer := recorder.get("viewer")

	// Establish viewer -> host1.
	viewerClient.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: 2001})

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost1.Spectators.Count() == 1 && pViewer.CurrentHost() == pHost1
	}, "initial spectate edge not established")

	if _, ok := host1Client.col.waitID(SERVER_START_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("host1 did not receive START_SPECTATING")
	}

	// Redirect to host2 without an explicit STOP: the old edge must be
	// reclaimed server-side and host1 must be notified of the departure.
	viewerClient.writePacket(CLIENT_START_SPECTATING, &SpectateRequest{UserId: 2002})

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return pHost1.Spectators.Count() == 0 &&
			pHost2.Spectators.Count() == 1 &&
			pViewer.CurrentHost() == pHost2
	}, "redirect did not move the spectator edge cleanly")

	if frame, ok := host1Client.col.waitID(SERVER_STOP_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("previous host did not receive STOP_SPECTATING on redirect")
	} else if uid := binary.BigEndian.Uint32(frame.payload[1:5]); uid != 3001 {
		t.Fatalf("redirect STOP user id=%d want 3001", uid)
	}

	if _, ok := host2Client.col.waitID(SERVER_START_SPECTATING, fixcvCleanupDeadline); !ok {
		t.Fatal("new host did not receive START_SPECTATING")
	}

	// A spectate request for an account with no live session must fail through
	// the handler instead of resolving to a stale/offline player.
	requestStream := common.NewIOStream([]byte{}, binary.BigEndian)
	(&SpectateRequest{UserId: 9999}).Serialize(requestStream)

	if err := Handlers[CLIENT_START_SPECTATING](
		common.NewIOStream(requestStream.Get(), binary.BigEndian),
		pViewer,
	); err == nil {
		t.Fatal("spectate request for offline user 9999 unexpectedly succeeded")
	}

	// Cleanup and full drain.
	viewerClient.close()
	host1Client.close()
	host2Client.close()

	fixcvWaitUntil(t, fixcvCleanupDeadline, func() bool {
		return server.Players.Count() == 0
	}, "registry did not drain after redirect test closes")
}
