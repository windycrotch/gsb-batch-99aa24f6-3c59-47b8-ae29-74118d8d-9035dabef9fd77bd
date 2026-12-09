package gopher

import (
	"encoding/json"
	"io/ioutil"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hewiefreeman/GopherGameServer/core"
)

// resetForTest returns the package globals to a clean slate and registers a room type, mirroring a
// fresh process. It must be called before Start().
func resetForTest() {
	core.ResetServerState()
	core.NewRoomType("default", false)
	setLifecycle(false, false, false)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("allocate port: %v", err)
	}
	addr := l.Addr().(*net.TCPAddr)
	_ = l.Close()
	return addr.Port
}

func waitUntilServing(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", "localhost:"+strconv.Itoa(port), 200*time.Millisecond); err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server did not start listening in time")
}

func testSettings(t *testing.T, dir string, port int) *ServerSettings {
	t.Helper()
	return &ServerSettings{
		ServerName: "!server!",
		HostName:   "localhost", HostAlias: "localhost", IP: "localhost", Port: port,
		UserRoomControl:   true,
		RoomDeleteOnLeave: true,
		EnableRecovery:    true, RecoveryLocation: dir,
		AdminLogin: "admin", AdminPassword: "pass",
	}
}

// TestWriteAndRecoverRoundTrip verifies the canonical recovery file is written and read back with
// full fidelity (private flag, owner, capacity, invite list, variables, membership).
func TestWriteAndRecoverRoundTrip(t *testing.T) {
	resetForTest()
	dir := t.TempDir()

	states := map[string]core.RoomRecoveryState{
		"priv": {
			T: "default", P: true, O: "owner1", M: 8,
			I: []string{"a", "b", "c"},
			V: map[string]interface{}{"level": 3},
			U: []string{"owner1", "a"},
		},
	}
	if err := writeState(serverRestore{R: states}, dir); err != nil {
		t.Fatalf("writeState: %v", err)
	}
	data, err := ioutil.ReadFile(filepath.Join(dir, RecoveryFileName))
	if err != nil {
		t.Fatalf("canonical recovery file missing: %v", err)
	}
	var onDisk serverRestore
	if err := json.Unmarshal(data, &onDisk); err != nil {
		t.Fatalf("recovery file is not valid JSON: %v", err)
	}
	if len(onDisk.R) != 1 || onDisk.R["priv"].O != "owner1" || len(onDisk.R["priv"].I) != 3 {
		t.Fatalf("on-disk state mismatch: %+v", onDisk.R)
	}

	settings = testSettings(t, dir, freePort(t))
	recoverState()
	st := GetRecoveryStatus()
	if !st.Success || st.Recovered != 1 {
		t.Fatalf("recovery status wrong: %+v", st)
	}
	room, err := core.GetRoom("priv")
	if err != nil {
		t.Fatalf("room not restored: %v", err)
	}
	if !room.IsPrivate() || room.Owner() != "owner1" || room.MaxUsers() != 8 {
		t.Errorf("attributes not restored: %+v", room)
	}
	list, _ := room.InviteList()
	if len(list) != 3 {
		t.Errorf("invite list not restored: %v", list)
	}
	if rn, ok := core.PendingRejoinRoom("a"); !ok || rn != "priv" {
		t.Errorf("membership index not restored: %q %v", rn, ok)
	}
}

// TestRecoverCorruptFileDoesNotAbortStartup ensures a damaged recovery file is reported but never
// prevents the server from starting and accepting connections.
func TestRecoverCorruptFileDoesNotAbortStartup(t *testing.T) {
	resetForTest()
	dir := t.TempDir()
	if err := ioutil.WriteFile(filepath.Join(dir, RecoveryFileName), []byte("{not valid json"), 0644); err != nil {
		t.Fatal(err)
	}
	settings = testSettings(t, dir, freePort(t))

	recoverState() // must not panic or abort

	st := GetRecoveryStatus()
	if st.Success {
		t.Error("corrupt file should not be reported as success")
	}
	if len(st.Errors) == 0 {
		t.Error("corrupt file must produce an observable error")
	}
	if core.RoomCount() != 0 {
		t.Errorf("no rooms should be restored from corrupt file, got %d", core.RoomCount())
	}
}

// TestRecoverUnwritableDirectoryIsTolerated ensures an unwritable recovery location is tolerated:
// start-up verification warns instead of refusing to boot.
func TestRecoverUnwritableDirectoryIsTolerated(t *testing.T) {
	resetForTest()
	// A path that is a regular file, not a directory, cannot be written into.
	blocker := filepath.Join(t.TempDir(), "afile")
	if err := ioutil.WriteFile(blocker, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	s := testSettings(t, blocker, freePort(t))
	if !s.verify() {
		t.Fatal("verify() must still return true even when the recovery dir is unwritable")
	}
	if len(GetRecoveryStatus().Errors) == 0 {
		t.Error("unwritable recovery location must surface an observable warning")
	}
}

// TestRecoverCallbackFiresOnFailure checks the observable callback hook receives the failure.
func TestRecoverCallbackFiresOnFailure(t *testing.T) {
	resetForTest()
	dir := t.TempDir()
	if err := ioutil.WriteFile(filepath.Join(dir, RecoveryFileName), []byte("@@@"), 0644); err != nil {
		t.Fatal(err)
	}
	settings = testSettings(t, dir, freePort(t))

	var mu sync.Mutex
	fired := false
	if err := SetRecoveryCallback(func(s RecoveryStatus) {
		mu.Lock()
		fired = len(s.Errors) > 0
		mu.Unlock()
	}); err != nil {
		t.Fatalf("set callback: %v", err)
	}
	recoverState()
	mu.Lock()
	defer mu.Unlock()
	if !fired {
		t.Error("recovery callback did not report the failure")
	}
}

// TestFullServerRestartRestoresRooms drives a real Start/ShutDown, then a second Start, and checks
// the room set survives with every attribute, exercising the whole persistence path end to end.
func TestFullServerRestartRestoresRooms(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)

	// First run.
	resetForTest()
	s := testSettings(t, dir, port)
	go Start(s)
	waitUntilServing(t, port)
	room, err := core.NewRoom("match", "default", true, 6, "host")
	if err != nil {
		t.Fatalf("new room: %v", err)
	}
	if err := room.AddInvite("guest1"); err != nil {
		t.Fatalf("invite: %v", err)
	}
	room.SetVariable("score", 99)
	if err := ShutDown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, RecoveryFileName)); err != nil {
		t.Fatalf("recovery file not written: %v", err)
	}

	// Second run, simulating a fresh process.
	resetForTest()
	core.NewRoomType("default", false)
	s2 := testSettings(t, dir, port)
	go Start(s2)
	waitUntilServing(t, port)
	defer func() { _ = ShutDown() }()

	restored, err := core.GetRoom("match")
	if err != nil {
		t.Fatalf("room not restored after restart: %v", err)
	}
	if !restored.IsPrivate() || restored.Owner() != "host" || restored.MaxUsers() != 6 {
		t.Errorf("restored attributes wrong: %+v", restored)
	}
	list, _ := restored.InviteList()
	if len(list) != 1 || list[0] != "guest1" {
		t.Errorf("invite list wrong after restart: %v", list)
	}
	// JSON round-trips numbers as float64, so compare numerically rather than by Go type.
	v, _ := restored.GetVariable("score")
	if f, _ := v.(float64); int(f) != 99 {
		t.Errorf("room var not restored: %v", v)
	}
}

// TestConnectionAcceptedDuringRecovery ensures new WebSocket connections establish even after a
// large recovery, and the accept path stays well under the 2s budget with >=99% success.
func TestConnectionAcceptedDuringRecovery(t *testing.T) {
	resetForTest()
	dir := t.TempDir()
	port := freePort(t)

	states := make(map[string]core.RoomRecoveryState, 200)
	for i := 0; i < 200; i++ {
		inv := make([]string, 20)
		mem := make([]string, 20)
		for j := 0; j < 20; j++ {
			inv[j] = "u" + strconv.Itoa(i) + "-" + strconv.Itoa(j)
			mem[j] = "m" + strconv.Itoa(i) + "-" + strconv.Itoa(j)
		}
		states["room"+strconv.Itoa(i)] = core.RoomRecoveryState{
			T: "default", P: true, O: "owner" + strconv.Itoa(i), M: 30, I: inv,
			V: map[string]interface{}{}, U: mem,
		}
	}
	if err := writeState(serverRestore{R: states}, dir); err != nil {
		t.Fatal(err)
	}

	s := testSettings(t, dir, port)
	go Start(s)
	waitUntilServing(t, port)
	defer func() { _ = ShutDown() }()

	if core.RoomCount() != 200 {
		t.Errorf("expected 200 recovered rooms, got %d", core.RoomCount())
	}

	url := "ws://localhost:" + strconv.Itoa(port) + "/ws"
	const attempts = 30
	ok := 0
	for i := 0; i < attempts; i++ {
		begin := time.Now()
		c, _, err := websocket.DefaultDialer.Dial(url, nil)
		if err != nil {
			continue
		}
		if d := time.Since(begin); d > 2*time.Second {
			t.Errorf("connection %d took %v to establish (>2s budget)", i, d)
		}
		ok++
		_ = c.Close()
	}
	if rate := float64(ok) / float64(attempts); rate < 0.99 {
		t.Errorf("connection success rate %.2f below 0.99 (%d/%d)", rate, ok, attempts)
	}
}

// TestPrivateRoomInviteSurvivesRestart is the headline incident regression: a private room's
// invite list must not come back empty after restart.
func TestPrivateRoomInviteSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)

	resetForTest()
	go Start(testSettings(t, dir, port))
	waitUntilServing(t, port)
	room, _ := core.NewRoom("clan", "default", true, 4, "chief")
	if err := room.AddInvite("mate"); err != nil {
		t.Fatal(err)
	}
	if err := ShutDown(); err != nil {
		t.Fatal(err)
	}

	resetForTest()
	core.NewRoomType("default", false)
	go Start(testSettings(t, dir, port))
	waitUntilServing(t, port)
	defer func() { _ = ShutDown() }()

	restored, err := core.GetRoom("clan")
	if err != nil {
		t.Fatalf("room missing after restart: %v", err)
	}
	list, _ := restored.InviteList()
	if len(list) != 1 || list[0] != "mate" {
		t.Fatalf("invite list lost on restart: %v", list)
	}
}
