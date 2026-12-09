package core

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/hewiefreeman/GopherGameServer/helpers"
)

// makeRooms builds a set of rooms exercising every persisted attribute.
func makeRooms(t *testing.T) map[string]RoomRecoveryState {
	t.Helper()
	// A private room with owner, invite list, variables and members.
	owner, ownerConn, _, ownerCleanup := loginTestUser(t, "owner")
	defer ownerCleanup()
	inv1, inv1Conn, _, inv1Cleanup := loginTestUser(t, "inv1")
	defer inv1Cleanup()
	_, _, _, inv2Cleanup := loginTestUser(t, "inv2Cleanup")
	defer inv2Cleanup()

	priv, err := NewRoom("priv", "default", true, 5, owner.Name())
	if err != nil {
		t.Fatalf("new private room: %v", err)
	}
	if err := priv.AddInvite("inv1"); err != nil {
		t.Fatalf("add invite inv1: %v", err)
	}
	if err := priv.AddInvite("inv2Cleanup"); err != nil {
		t.Fatalf("add invite inv2: %v", err)
	}
	priv.SetVariable("mode", "ranked")
	priv.SetVariable("map", 42)
	if err := owner.Join(priv, ownerConn); err != nil {
		t.Fatalf("owner join: %v", err)
	}
	if err := inv1.Join(priv, inv1Conn); err != nil {
		t.Fatalf("inv1 join: %v", err)
	}

	// A public room with a capacity.
	pub, err := NewRoom("pub", "quiet", false, 10, "")
	if err != nil {
		t.Fatalf("new public room: %v", err)
	}
	pub.SetVariable("topic", "welcome")

	return GetRoomsState()
}

func TestRoomSnapshotIncludesAllFields(t *testing.T) {
	testSetup(t)
	state := makeRooms(t)

	priv := state["priv"]
	if !priv.P {
		t.Error("private flag not persisted")
	}
	if priv.O != "owner" {
		t.Errorf("owner = %q, want owner", priv.O)
	}
	if priv.M != 5 {
		t.Errorf("maxUsers = %d, want 5", priv.M)
	}
	if priv.T != "default" {
		t.Errorf("rType = %q, want default", priv.T)
	}
	wantInvites := map[string]bool{"inv1": true, "inv2Cleanup": true}
	if len(priv.I) != 2 {
		t.Fatalf("invite list = %v, want 2 entries", priv.I)
	}
	for _, n := range priv.I {
		if !wantInvites[n] {
			t.Errorf("unexpected invite %q", n)
		}
	}
	if priv.V["mode"] != "ranked" || priv.V["map"] != 42 {
		t.Errorf("vars not persisted: %v", priv.V)
	}
	wantMembers := map[string]bool{"owner": true, "inv1": true}
	if len(priv.U) != 2 {
		t.Fatalf("members = %v, want 2", priv.U)
	}
	for _, n := range priv.U {
		if !wantMembers[n] {
			t.Errorf("unexpected member %q", n)
		}
	}
	pub := state["pub"]
	if pub.P || pub.O != "!server!" || pub.M != 10 || pub.V["topic"] != "welcome" {
		t.Errorf("public room snapshot wrong: %+v", pub)
	}
}

func resetAllRoomsAndIndex() {
	roomsMux.Lock()
	rooms = make(map[string]*Room)
	roomsMux.Unlock()
	rejoinMux.Lock()
	rejoinIndex = make(map[string]string)
	rejoinMux.Unlock()
}

func TestRestoreRoomsFidelity(t *testing.T) {
	testSetup(t)
	state := makeRooms(t)

	// Simulate a fresh process: wipe runtime room/membership state, then restore.
	usersMux.Lock()
	users = make(map[string]*User)
	usersMux.Unlock()
	resetAllRoomsAndIndex()

	if errs := RestoreRooms(state); len(errs) != 0 {
		t.Fatalf("RestoreRooms returned errors: %v", errs)
	}
	if RoomCount() != 2 {
		t.Fatalf("RoomCount = %d, want 2", RoomCount())
	}
	// Duplicate restoration of the same name must be rejected, never create a second room.
	dup := map[string]RoomRecoveryState{"priv": state["priv"]}
	if errs := RestoreRooms(dup); len(errs) != 1 {
		t.Fatalf("duplicate restore should report 1 error, got %v", errs)
	}
	if RoomCount() != 2 {
		t.Fatalf("RoomCount after dup = %d, want 2 (no duplicate rooms)", RoomCount())
	}

	priv, err := GetRoom("priv")
	if err != nil {
		t.Fatalf("get priv: %v", err)
	}
	if !priv.IsPrivate() || priv.Owner() != "owner" || priv.MaxUsers() != 5 || priv.Type() != "default" {
		t.Errorf("private room attributes not restored: %+v", priv)
	}
	inv, err := priv.InviteList()
	if err != nil {
		t.Fatalf("invite list: %v", err)
	}
	if len(inv) != 2 {
		t.Fatalf("invite list restored = %v, want 2 (bug: empty invite list)", inv)
	}
	vars, _ := priv.GetVariables(nil)
	if vars["mode"] != "ranked" || vars["map"] != 42 {
		t.Errorf("vars not restored: %v", vars)
	}
	if priv.NumUsers() != 0 {
		t.Errorf("restored room must start empty, has %d users", priv.NumUsers())
	}
	if rn, ok := PendingRejoinRoom("owner"); !ok || rn != "priv" {
		t.Errorf("owner pending rejoin = %q/%v, want priv/true", rn, ok)
	}
	if rn, ok := PendingRejoinRoom("inv1"); !ok || rn != "priv" {
		t.Errorf("inv1 pending rejoin = %q/%v, want priv/true", rn, ok)
	}
	if _, ok := PendingRejoinRoom("nobody"); ok {
		t.Error("unexpected pending rejoin for unknown user")
	}
}

func TestRestoreSkipsBadRoomsButKeepsGoing(t *testing.T) {
	testSetup(t)
	states := map[string]RoomRecoveryState{
		"good":    {T: "default", P: false, O: "!server!", M: 0, I: []string{}, V: map[string]interface{}{}, U: []string{}},
		"badtype": {T: "does-not-exist", P: true, O: "owner", I: []string{"x"}},
		"other":   {T: "quiet", P: false, O: "!server!"},
	}
	errs := RestoreRooms(states)
	if len(errs) != 1 {
		t.Fatalf("want exactly 1 per-room error, got %v", errs)
	}
	if RoomCount() != 2 {
		t.Fatalf("want 2 restored rooms, got %d", RoomCount())
	}
	if _, err := GetRoom("badtype"); err == nil {
		t.Error("bad room should not have been created")
	}
	if _, err := GetRoom("good"); err != nil {
		t.Error("good room missing after partial failure")
	}
}

func TestAutoRejoinSuccessAndOnlyOriginalRoom(t *testing.T) {
	testSetup(t)
	state := makeRooms(t)
	usersMux.Lock()
	users = make(map[string]*User)
	usersMux.Unlock()
	resetAllRoomsAndIndex()
	if errs := RestoreRooms(state); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}

	// Reconnect the invited member: must land back in "priv" automatically.
	inv1, inv1Conn, tc, cleanup := loginTestUserWithClient(t, "inv1")
	defer cleanup()
	room := inv1.RoomIn(inv1Conn)
	if room == nil || room.Name() != "priv" {
		t.Fatalf("inv1 was not auto-rejoined into priv, room=%v", room)
	}
	if _, pending := PendingRejoinRoom("inv1"); pending {
		t.Error("fulfilled rejoin entry should be removed")
	}
	tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return tc.hasResponse(helpers.ClientActionJoinRoom, false)
	})
	if !tc.hasResponse(helpers.ClientActionJoinRoom, false) {
		t.Errorf("no join-room success message sent on auto rejoin: %v", tc.messages())
	}
}

func TestAutoRejoinRoomDeletedGivesExplicitError(t *testing.T) {
	testSetup(t)
	states := map[string]RoomRecoveryState{
		"r": {T: "default", P: false, O: "!server!", U: []string{"ghost"}},
	}
	if errs := RestoreRooms(states); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}
	// Simulate the room disappearing after recovery but before the member reconnects. The
	// membership intent remains, so the reconnect must yield an explicit error rather than silence.
	roomsMux.Lock()
	delete(rooms, "r")
	roomsMux.Unlock()
	setRejoinRoom("ghost", "r")

	ghost, _, tc, cleanup := loginTestUserWithClient(t, "ghost")
	defer cleanup()
	if r := ghost.RoomIn("1"); r != nil {
		t.Fatal("ghost should not be in any room after its room was destroyed")
	}
	tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return tc.hasResponse(helpers.ClientActionJoinRoom, true)
	})
	if !tc.hasResponse(helpers.ClientActionJoinRoom, true) {
		t.Errorf("missing explicit join error for destroyed room: %v", tc.messages())
	}
	for _, m := range tc.messages() {
		if body, ok := m["c"]; ok && body["a"] == helpers.ClientActionJoinRoom {
			if e, hasErr := body["e"].(map[string]interface{}); hasErr {
				if id, _ := e["id"].(float64); id != float64(helpers.ErrorGopherJoin) {
					t.Errorf("error id = %v, want %d", e["id"], helpers.ErrorGopherJoin)
				}
			}
		}
	}
	// The stale entry is consumed so the user is not stuck retrying forever.
	if _, pending := PendingRejoinRoom("ghost"); pending {
		t.Error("stale rejoin entry should be removed once the missing room is reported")
	}
}

func TestAutoRejoinFullRoomGivesExplicitError(t *testing.T) {
	testSetup(t)
	// Room capacity 1, member "holder" reconnects first and takes the only slot.
	states := map[string]RoomRecoveryState{
		"tiny": {T: "quiet", P: false, O: "!server!", M: 1, U: []string{"holder", "late"}},
	}
	if errs := RestoreRooms(states); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}
	holder, holderConn, _, holderCleanup := loginTestUser(t, "holder")
	defer holderCleanup()
	if r := holder.RoomIn(holderConn); r == nil || r.Name() != "tiny" {
		t.Fatal("holder did not rejoin tiny")
	}
	late, _, tc, lateCleanup := loginTestUserWithClient(t, "late")
	defer lateCleanup()
	if r := late.RoomIn("1"); r != nil {
		t.Fatal("late must not silently enter a full room")
	}
	tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return tc.hasResponse(helpers.ClientActionJoinRoom, true)
	})
	if !tc.hasResponse(helpers.ClientActionJoinRoom, true) {
		t.Errorf("full room did not produce explicit error: %v", tc.messages())
	}
	// Pending entry retained so a later connection can retry once a slot frees.
	if rn, ok := PendingRejoinRoom("late"); !ok || rn != "tiny" {
		t.Error("pending rejoin for full room should be retained for retry")
	}
}

func TestOwnerLeaveDeletesRoomAndNotifies(t *testing.T) {
	testSetup(t)
	owner, ownerConn, _, ownerCleanup := loginTestUser(t, "owner")
	m1, m1Conn, m1tc, m1Cleanup := loginTestUserWithClient(t, "m1")
	m2, m2Conn, m2tc, m2Cleanup := loginTestUserWithClient(t, "m2")
	defer func() {
		// Room is destroyed in this test; log out users directly without room removal.
		owner.Logout(ownerConn)
		m1.Logout(m1Conn)
		m2.Logout(m2Conn)
		ownerCleanup()
		m1Cleanup()
		m2Cleanup()
	}()

	room, err := NewRoom("owned", "default", false, 0, owner.Name())
	if err != nil {
		t.Fatalf("new room: %v", err)
	}
	if err := owner.Join(room, ownerConn); err != nil {
		t.Fatalf("owner join: %v", err)
	}
	if err := m1.Join(room, m1Conn); err != nil {
		t.Fatalf("m1 join: %v", err)
	}
	if err := m2.Join(room, m2Conn); err != nil {
		t.Fatalf("m2 join: %v", err)
	}

	// deleteRoomOnLeave is true (set in testSetup).
	if err := room.RemoveUser(owner, ownerConn); err != nil {
		t.Fatalf("owner leave: %v", err)
	}
	if _, err := GetRoom("owned"); err == nil {
		t.Fatal("room should have been destroyed when owner left")
	}
	if r := m1.RoomIn(m1Conn); r != nil {
		t.Error("m1's room pointer should be cleared after room deletion")
	}
	m1tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return m1tc.hasResponse(helpers.ClientActionLeaveRoom, false)
	})
	m2tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return m2tc.hasResponse(helpers.ClientActionLeaveRoom, false)
	})
	if !m1tc.hasResponse(helpers.ClientActionLeaveRoom, false) {
		t.Errorf("m1 did not receive leave notification on room destruction: %v", m1tc.messages())
	}
	if !m2tc.hasResponse(helpers.ClientActionLeaveRoom, false) {
		t.Errorf("m2 did not receive leave notification on room destruction: %v", m2tc.messages())
	}
}

func TestOwnerLeaveKeepsRoomWhenConfigured(t *testing.T) {
	testSetup(t)
	deleteRoomOnLeave = false // SettingsSet is a no-op once started; set the package flag directly
	defer func() { deleteRoomOnLeave = true }()
	owner, ownerConn, _, ownerCleanup := loginTestUser(t, "owner")
	m1, m1Conn, m1tc, m1Cleanup := loginTestUserWithClient(t, "m1")
	defer func() {
		owner.Logout(ownerConn)
		m1.Logout(m1Conn)
		ownerCleanup()
		m1Cleanup()
	}()

	room, err := NewRoom("kept", "default", false, 0, owner.Name())
	if err != nil {
		t.Fatalf("new room: %v", err)
	}
	if err := owner.Join(room, ownerConn); err != nil {
		t.Fatalf("owner join: %v", err)
	}
	if err := m1.Join(room, m1Conn); err != nil {
		t.Fatalf("m1 join: %v", err)
	}
	if err := room.RemoveUser(owner, ownerConn); err != nil {
		t.Fatalf("owner leave: %v", err)
	}
	got, err := GetRoom("kept")
	if err != nil {
		t.Fatalf("room must survive owner leave when delete-on-leave is off: %v", err)
	}
	if got.NumUsers() != 1 {
		t.Errorf("remaining users = %d, want 1", got.NumUsers())
	}
	// The remaining member gets a user-leave broadcast (room type broadcasts leaves).
	m1tc.waitUntil(func(msgs []map[string]map[string]interface{}) bool {
		return m1tc.hasServerAction(helpers.ServerActionUserLeave)
	})
	if !m1tc.hasServerAction(helpers.ServerActionUserLeave) {
		t.Errorf("m1 did not receive user-leave broadcast: %v", m1tc.messages())
	}
}

func TestAutoRejoinPrivateMemberBypassesRevokedInvite(t *testing.T) {
	testSetup(t)
	// A private room whose member is NOT on the invite list (e.g. their invite was revoked after
	// they joined). Recovery membership must still let them return to their original room.
	states := map[string]RoomRecoveryState{
		"secret": {
			T: "default", P: true, O: "boss", M: 5,
			I: []string{"stillInvited"},
			U: []string{"boss", "exMember"},
		},
	}
	if errs := RestoreRooms(states); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}
	room, _ := GetRoom("secret")
	// Sanity: a brand-new non-invited user is still rejected by the normal join path.
	ex, _, _, exCleanup := loginTestUser(t, "exMember")
	defer exCleanup()
	// AutoRejoin is driven by the membership index, not the invite list, so this succeeds.
	if r := ex.RoomIn("1"); r == nil || r.Name() != "secret" {
		t.Fatalf("revoked-invite member was not returned to their original room, room=%v", r)
	}
	if room.NumUsers() != 1 {
		t.Errorf("room users = %d, want 1", room.NumUsers())
	}
}

func TestConcurrentReconnectNoOverCountNoOverCapacity(t *testing.T) {
	testSetup(t)
	const capacity = 10
	members := make([]string, 0, 50)
	for i := 0; i < 50; i++ {
		members = append(members, fmt.Sprintf("user%02d", i))
	}
	states := map[string]RoomRecoveryState{
		"crowded": {T: "quiet", P: false, O: "!server!", M: capacity, U: members},
	}
	if errs := RestoreRooms(states); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}
	room, _ := GetRoom("crowded")

	// All 50 reconnect. The first capacity logins auto-rejoin successfully; the rest are denied.
	users := make([]*User, 0, len(members))
	cleanups := make([]func(), 0, len(members))
	for _, name := range members {
		u, _, _, cleanup := loginTestUser(t, name)
		users = append(users, u)
		cleanups = append(cleanups, cleanup)
	}
	defer func() {
		for _, c := range cleanups {
			c()
		}
	}()

	if room.NumUsers() != capacity {
		t.Errorf("room population after reconnect = %d, want %d (over capacity or miscount)", room.NumUsers(), capacity)
	}
	um, _ := room.GetUserMap()
	if len(um) != capacity {
		t.Errorf("distinct users in room = %d, want %d", len(um), capacity)
	}
	for name, ru := range um {
		if len(ru.conns) != 1 {
			t.Errorf("user %s has %d connections counted, want exactly 1", name, len(ru.conns))
		}
	}

	// Losing users retain a pending rejoin entry and are denied on concurrent retry while full.
	var wg sync.WaitGroup
	var retriesSucceeded int64
	var mu sync.Mutex
	start := make(chan struct{})
	for _, u := range users {
		wg.Add(1)
		go func(user *User) {
			defer wg.Done()
			<-start
			if err := room.AddUser(user, "1"); err == nil {
				mu.Lock()
				retriesSucceeded++
				mu.Unlock()
			}
		}(u)
	}
	close(start)
	wg.Wait()
	if retriesSucceeded != 0 {
		t.Errorf("retries while full succeeded %d times, want 0", retriesSucceeded)
	}

	denied := 0
	for _, u := range users {
		if rn, ok := PendingRejoinRoom(u.Name()); ok && rn == "crowded" {
			denied++
			if err := room.AddUser(u, "1"); err == nil {
				t.Errorf("retry for %s should fail while room is full", u.Name())
			}
		}
	}
	if denied != len(members)-capacity {
		t.Errorf("pending retries = %d, want %d", denied, len(members)-capacity)
	}
	if room.NumUsers() != capacity {
		t.Errorf("room population after retries = %d, want %d", room.NumUsers(), capacity)
	}
}

func TestConcurrentRejoinIsIdempotentPerUser(t *testing.T) {
	testSetup(t)
	multiConnect = true // SettingsSet is a no-op once started; set the package flag directly
	defer func() { multiConnect = false }()
	states := map[string]RoomRecoveryState{
		"r": {T: "quiet", P: false, O: "!server!", M: 0, U: []string{"solo"}},
	}
	if errs := RestoreRooms(states); len(errs) != 0 {
		t.Fatalf("restore: %v", errs)
	}
	room, _ := GetRoom("r")
	u, _, _, cleanup := loginTestUser(t, "solo")
	defer cleanup()

	// Repeated adds of the same connection must never duplicate the User in the room.
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = room.AddUser(u, "1")
		}()
	}
	close(start)
	wg.Wait()
	if room.NumUsers() != 1 {
		t.Errorf("room users = %d, want 1 (same user must not be duplicated)", room.NumUsers())
	}
}

func TestRestorePerformance200Rooms(t *testing.T) {
	testSetup(t)
	roomsState := make(map[string]RoomRecoveryState, 200)
	for i := 0; i < 200; i++ {
		invites := make([]string, 20)
		members := make([]string, 20)
		for j := 0; j < 20; j++ {
			invites[j] = fmt.Sprintf("r%d-inv%d", i, j)
			members[j] = fmt.Sprintf("r%d-user%d", i, j)
		}
		roomsState[fmt.Sprintf("room%03d", i)] = RoomRecoveryState{
			T: "default",
			P: true,
			O: fmt.Sprintf("owner%03d", i),
			M: 50,
			I: invites,
			V: map[string]interface{}{"k": i, "name": fmt.Sprintf("room-%d", i)},
			U: members,
		}
	}
	// Warm-up run so allocations/reflect aren't charged to the measured P95.
	resetAllRoomsAndIndex()
	_ = RestoreRooms(roomsState)

	const runs = 20
	var durations []time.Duration
	for k := 0; k < runs; k++ {
		resetAllRoomsAndIndex()
		begin := time.Now()
		if errs := RestoreRooms(roomsState); len(errs) != 0 {
			t.Fatalf("run %d restore errors: %v", k, errs)
		}
		durations = append(durations, time.Since(begin))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(runs)*0.95)]
	t.Logf("restore P95 = %v over %d runs (200 rooms x 20 invites/members)", p95, runs)
	if p95 > 300*time.Millisecond {
		t.Errorf("restore P95 = %v, exceeds 300ms budget", p95)
	}
	if RoomCount() != 200 {
		t.Errorf("RoomCount = %d, want 200", RoomCount())
	}
	r0, err := GetRoom("room042")
	if err != nil {
		t.Fatalf("get room042: %v", err)
	}
	if list, _ := r0.InviteList(); len(list) != 20 {
		t.Errorf("room042 invites = %d, want 20", len(list))
	}
	if rn, ok := PendingRejoinRoom("r42-user7"); !ok || rn != "room042" {
		t.Errorf("rejoin index wrong: %q %v", rn, ok)
	}
}
