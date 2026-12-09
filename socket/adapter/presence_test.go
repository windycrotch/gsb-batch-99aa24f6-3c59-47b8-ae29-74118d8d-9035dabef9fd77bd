package adapter

import (
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/socket/gateway"
	"github.com/zishang520/socket.io/socket"
)

// gsbPresenceFakeGateway records "onlineUsers" broadcasts and implements the full
// gateway.ISocketGateway surface without any network.
type gsbPresenceFakeGateway struct {
	mu        sync.Mutex
	broadcast [][]string // snapshots emitted via Emit("onlineUsers", ...)
	events    []string   // all Emit event names in order
}

func (g *gsbPresenceFakeGateway) OnConnection(func(*socket.Socket))             {}
func (g *gsbPresenceFakeGateway) JoinRoom(*socket.Socket, string)               {}
func (g *gsbPresenceFakeGateway) EmitRoom(string, string, interface{})           {}
func (g *gsbPresenceFakeGateway) EmitToNotificationRoom(string, string, any)    {}
func (g *gsbPresenceFakeGateway) EmitToRoomId(string, string, any)            {}
func (g *gsbPresenceFakeGateway) Emit(event string, data interface{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.events = append(g.events, event)
	if event == "onlineUsers" {
		if list, ok := data.([]string); ok {
			cp := append([]string(nil), list...)
			g.broadcast = append(g.broadcast, cp)
		}
	}
}

var _ gateway.ISocketGateway = (*gsbPresenceFakeGateway)(nil)

func newGsbPresenceTestAdapter() (*socketAdapter, *gsbPresenceFakeGateway) {
	gw := &gsbPresenceFakeGateway{}
	a := &socketAdapter{
		Gateway:  gw,
		presence: NewPresenceRegistry(),
	}
	return a, gw
}

func TestPresenceRegistryDedupAndRefcount(t *testing.T) {
	r := NewPresenceRegistry()
	const email = "multi@test.local"

	if !r.Connect(email, "conn-1") {
		t.Fatal("first connection must report becameOnline=true")
	}
	if r.Connect(email, "conn-1") {
		t.Fatal("duplicate connection id must be idempotent (becameOnline=false)")
	}
	if r.Connect(email, "conn-2") {
		t.Fatal("second distinct device connection must report becameOnline=false (email already present)")
	}
	if got := r.OnlineEmailCount(); got != 1 {
		t.Fatalf("expected exactly 1 online email, got %d", got)
	}
	if got := r.ConnectionCount(email); got != 2 {
		t.Fatalf("expected 2 live connections for email, got %d", got)
	}
	if snap := r.Snapshot(); len(snap) != 1 || snap[0] != email {
		t.Fatalf("unexpected snapshot: %v", snap)
	}

	if r.Disconnect(email, "conn-1") {
		t.Fatal("disconnecting one of two connections must NOT remove the email")
	}
	if !r.Has(email) {
		t.Fatal("email must remain online while another connection is alive")
	}
	if r.Disconnect(email, "conn-1") {
		t.Fatal("disconnecting an already-removed connection id must be a no-op")
	}
	if !r.Disconnect(email, "conn-2") {
		t.Fatal("disconnecting the last connection must report becameOffline=true")
	}
	if r.Has(email) || r.OnlineEmailCount() != 0 {
		t.Fatal("email must be removed after its last connection closes")
	}
}

func TestPresenceRegistrySnapshotSortedAndUnique(t *testing.T) {
	r := NewPresenceRegistry()
	emails := []string{"zeta@test.local", "alpha@test.local", "mid@test.local", "alpha@test.local"}
	for i, e := range emails {
		r.Connect(e, uuid.NewString())
		_ = i
	}
	snap := r.Snapshot()
	want := []string{"alpha@test.local", "mid@test.local", "zeta@test.local"}
	if len(snap) != len(want) {
		t.Fatalf("expected %d unique sorted emails, got %v", len(want), snap)
	}
	for i := range want {
		if snap[i] != want[i] {
			t.Fatalf("snapshot not sorted/deduped: got %v want %v", snap, want)
		}
	}
}

// TestPresenceRegistryConcurrentChurn hammers the registry with 100 emails
// each opening/closing connections concurrently; the final state must match
// the actual live connections and contain no duplicates. Run with -race.
func TestPresenceRegistryConcurrentChurn(t *testing.T) {
	r := NewPresenceRegistry()
	const emails = 100
	var wg sync.WaitGroup

	// Phase 1: every email opens one connection concurrently.
	for i := 0; i < emails; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			email := gsbPresenceEmail(i)
			r.Connect(email, "c-"+email+"-0")
		}(i)
	}
	wg.Wait()
	if got := r.OnlineEmailCount(); got != emails {
		t.Fatalf("after connect phase expected %d emails, got %d", emails, got)
	}

	// Phase 2: 200 churn rounds across the pool: each round closes and
	// reopens a connection for a (possibly same) email, with extra
	// multi-device connections for a few accounts.
	for round := 0; round < 200; round++ {
		wg.Add(1)
		go func(round int) {
			defer wg.Done()
			i := round % emails
			email := gsbPresenceEmail(i)
			old := "c-" + email + "-0"
			r.Disconnect(email, old)
			r.Connect(email, old)
			// Occasionally add/remove a second device for the same email.
			if round%7 == 0 {
				r.Connect(email, "second-"+email)
				r.Disconnect(email, "second-"+email)
			}
		}(round)
	}
	wg.Wait()

	snap := r.Snapshot()
	if len(snap) != emails {
		preview := snap
		if len(preview) > 5 {
			preview = preview[:5]
		}
		t.Fatalf("after churn expected %d online emails, got %d (%v...)", emails, len(snap), preview)
	}
	seen := make(map[string]struct{}, len(snap))
	for _, e := range snap {
		if _, dup := seen[e]; dup {
			t.Fatalf("duplicate email in snapshot: %s", e)
		}
		seen[e] = struct{}{}
	}
	for i := 0; i < emails; i++ {
		if !r.Has(gsbPresenceEmail(i)) {
			t.Fatalf("email %s missing after churn", gsbPresenceEmail(i))
		}
		if got := r.ConnectionCount(gsbPresenceEmail(i)); got != 1 {
			t.Fatalf("email %s expected exactly 1 live connection, got %d", gsbPresenceEmail(i), got)
		}
	}
}

// TestAdapterPresenceBroadcastOrdering drives the adapter's connect/disconnect
// path with a fake gateway under concurrent churn and verifies that every
// broadcast payload is a valid deduped snapshot and the final broadcast
// equals the registry state.
func TestAdapterPresenceBroadcastOrdering(t *testing.T) {
	a, gw := newGsbPresenceTestAdapter()
	const emails = 60
	var wg sync.WaitGroup

	for i := 0; i < emails; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			email := gsbPresenceEmail(i)
			a.handlePresenceConnect(email, "conn-"+email)
		}(i)
	}
	wg.Wait()

	// 200 connect/disconnect cycles spread over the pool.
	for round := 0; round < 200; round++ {
		wg.Add(1)
		go func(round int) {
			defer wg.Done()
			email := gsbPresenceEmail(round % emails)
			connID := "conn-" + email
			a.handleDisconnect(email, connID)
			a.handlePresenceConnect(email, connID)
		}(round)
	}
	wg.Wait()

	gw.mu.Lock()
	broadcasts := append([][]string(nil), gw.broadcast...)
	gw.mu.Unlock()

	if len(broadcasts) < emails+200 {
		t.Fatalf("expected at least %d broadcasts, got %d", emails+200, len(broadcasts))
	}
	for idx, list := range broadcasts {
		seen := make(map[string]struct{})
		for _, e := range list {
			if _, dup := seen[e]; dup {
				t.Fatalf("broadcast #%d contains duplicate email %s", idx, e)
			}
			seen[e] = struct{}{}
		}
		if !gsbSortedStrings(list) {
			t.Fatalf("broadcast #%d is not sorted: %v", idx, list)
		}
	}

	final := broadcasts[len(broadcasts)-1]
	want := a.PresenceSnapshot()
	if len(final) != len(want) {
		t.Fatalf("final broadcast len %d != registry len %d", len(final), len(want))
	}
	for i := range want {
		if final[i] != want[i] {
			t.Fatalf("final broadcast %v != registry snapshot %v", final, want)
		}
	}
}

// BenchmarkPresenceBroadcastLatency measures the adapter-side cost of one
// roster change + broadcast fan-out call (with a fake gateway). The real
// network P95 is covered by the Node end-to-end stress harness.
func BenchmarkPresenceBroadcastLatency(b *testing.B) {
	a, _ := newGsbPresenceTestAdapter()
	for i := 0; i < 100; i++ {
		a.handlePresenceConnect(gsbPresenceEmail(i), "conn-"+gsbPresenceEmail(i))
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		email := "probe@test.local"
		a.handlePresenceConnect(email, "probe-conn")
		a.handleDisconnect(email, "probe-conn")
	}
}

func gsbPresenceEmail(i int) string {
	return "user" + gsbPadInt(i) + "@test.local"
}

func gsbPadInt(i int) string {
	// Fixed-width without importing strconv in the hot test helpers.
	const digits = "0123456789"
	if i == 0 {
		return "000"
	}
	var buf [4]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = digits[i%10]
		i /= 10
	}
	for pos > 1 {
		pos--
		buf[pos] = '0'
	}
	return string(buf[pos:])
}

func gsbSortedStrings(s []string) bool {
	for i := 1; i < len(s); i++ {
		if s[i-1] > s[i] {
			return false
		}
	}
	return true
}
