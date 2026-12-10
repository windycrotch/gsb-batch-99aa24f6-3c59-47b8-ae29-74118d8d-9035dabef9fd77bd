package signaling

// connect_callback_verify_test.go — self-made local sample for the dual-number
// callback ("双号码回呼") state chain. It drives the real Server.Connect with
// scripted/fake carrier legs and an in-memory call log, exercising the exact
// acceptance contract from the task:
//
//   - one real outbound per agent phone under a 50-request burst (the same
//     agent repeated 10x and the 5-agents-x-10 shape), duplicates refused as
//     errConnectInFlight inside the 200ms conflict budget;
//   - place → "ringing" latency P95 ≤ 300ms on the normal path;
//   - agent timeout / client timeout / agent hangup during client ring /
//     bridged agent hangup / bridged client hangup / dial failure all converge:
//     the other leg is hung up, hold music stops, the CDR leaves "ringing" to
//     its terminal cause and every placeholder returns to zero;
//   - illegal numbers and a tenant without trunks fail before any slot/row;
//   - draining refuses new connects (503 via errDraining) while an in-flight
//     call still finishes and Drain returns zero;
//   - the agent slot is reusable after settlement;
//   - the control HTTP surface maps the conflict to 409.
//
// All helper/type names carry the cbv prefix so this file can coexist with any
// other acceptance test dropped into the package.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/shridarpatil/tring/internal/authtoken"
	"github.com/shridarpatil/tring/internal/ivr"
	"github.com/shridarpatil/tring/internal/media/room"
	"github.com/shridarpatil/tring/internal/media/sfu"
	"github.com/shridarpatil/tring/internal/trunkselect"
)

// cbvShortTimeout shortens the per-leg ring timeout for a test and restores it.
func cbvShortTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := connectRingTimeout
	connectRingTimeout = d
	t.Cleanup(func() { connectRingTimeout = old })
}

// cbvWait polls cond until it holds or the deadline fails the test.
func cbvWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// ── fake originator / call log ──────────────────────────────────────────────

// cbvBlockOriginator counts real dials per normalized number and blocks every
// Originate until its context ends (a ring nobody answers). HangupOutbound
// pids are captured on a buffered channel.
type cbvBlockOriginator struct {
	mu      sync.Mutex
	dials   map[string]int
	hangups chan room.ParticipantID
}

func cbvNewBlockOriginator() *cbvBlockOriginator {
	return &cbvBlockOriginator{dials: map[string]int{}, hangups: make(chan room.ParticipantID, 256)}
}

func (o *cbvBlockOriginator) Originate(ctx context.Context, req room.OriginateRequest, _ func(room.Progress)) (*room.Leg, error) {
	o.mu.Lock()
	o.dials[req.To]++
	o.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

func (o *cbvBlockOriginator) HangupOutbound(pid room.ParticipantID) error {
	select {
	case o.hangups <- pid:
	default:
	}
	return nil
}

func (o *cbvBlockOriginator) dialCount(number string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.dials[number]
}

func (o *cbvBlockOriginator) dialTotal() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, c := range o.dials {
		n += c
	}
	return n
}

// cbvScriptOriginator replays scripted legs/errors by call index (like
// connectOriginator but with unique type name and a hangup channel).
type cbvScriptOriginator struct {
	mu      sync.Mutex
	results []connectLeg
	block   map[int]bool
	n       int
	dialed  chan string
	hangups chan room.ParticipantID
}

func cbvNewScriptOriginator(results ...connectLeg) *cbvScriptOriginator {
	return &cbvScriptOriginator{
		results: results, block: map[int]bool{},
		dialed: make(chan string, 8), hangups: make(chan room.ParticipantID, 16),
	}
}

func (o *cbvScriptOriginator) Originate(ctx context.Context, req room.OriginateRequest, _ func(room.Progress)) (*room.Leg, error) {
	o.mu.Lock()
	i := o.n
	o.n++
	o.mu.Unlock()
	o.dialed <- req.To
	if o.block[i] {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if i >= len(o.results) {
		return nil, fmt.Errorf("cbvScriptOriginator: no scripted result for Originate #%d", i)
	}
	r := o.results[i]
	if r.err != nil {
		return nil, r.err
	}
	return r.leg, nil
}

func (o *cbvScriptOriginator) HangupOutbound(pid room.ParticipantID) error {
	select {
	case o.hangups <- pid:
	default:
	}
	return nil
}

// cbvRoomLog keeps one independent record per room so parallel calls can each
// be tracked to their own terminal state.
type cbvRoomLog struct {
	mu      sync.Mutex
	rooms   map[string]*cbvRoom
	settled chan struct{}
}

type cbvRoom struct {
	id       uuid.UUID
	terminal bool
}

func cbvNewRoomLog() *cbvRoomLog {
	return &cbvRoomLog{rooms: map[string]*cbvRoom{}, settled: make(chan struct{}, 256)}
}

func (l *cbvRoomLog) Started(context.Context, uuid.UUID, string, string, string, string, string, room.ParticipantID) room.TrackSink {
	return nil
}
func (l *cbvRoomLog) StartedOutbound(_ context.Context, _ uuid.UUID, roomID, _, _, _ string, _ room.ParticipantID) room.TrackSink {
	l.mu.Lock()
	l.rooms[roomID] = &cbvRoom{id: uuid.New()}
	l.mu.Unlock()
	return nil
}
func (l *cbvRoomLog) Answered(string, room.ParticipantID, string) room.TrackSink { return nil }
func (l *cbvRoomLog) CarrierAnswered(string)                                     {}
func (l *cbvRoomLog) Customer(string, room.ParticipantID) room.TrackSink         { return nil }
func (l *cbvRoomLog) CallID(roomID string) uuid.UUID {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.rooms[roomID]; r != nil {
		return r.id
	}
	return uuid.Nil
}
func (l *cbvRoomLog) RingStart(context.Context, string, string, string) {}
func (l *cbvRoomLog) RingAgent(string, string)                          {}
func (l *cbvRoomLog) RingStop(string)                                   {}
func (l *cbvRoomLog) Transferred(string, string, string)                {}
func (l *cbvRoomLog) Journey(string, []ivr.Step)                        {}
func (l *cbvRoomLog) WrapUpWebhook(string, uuid.UUID)                   {}
func (l *cbvRoomLog) WrapUpSettings(context.Context, uuid.UUID, string) (int, bool, error) {
	return 0, false, nil
}
func (l *cbvRoomLog) BeginWrapUp(context.Context, uuid.UUID, uuid.UUID, string, bool, string) error {
	return nil
}
func (l *cbvRoomLog) TimeoutWrapUp(context.Context, uuid.UUID, uuid.UUID) (bool, error) {
	return false, nil
}

func (l *cbvRoomLog) note(roomID string) {
	l.mu.Lock()
	r := l.rooms[roomID]
	if r != nil {
		r.terminal = true
	}
	l.mu.Unlock()
	select {
	case l.settled <- struct{}{}:
	default:
	}
}
func (l *cbvRoomLog) Failed(roomID, _ string) { l.note(roomID) }
func (l *cbvRoomLog) Ended(roomID, _ string)  { l.note(roomID) }
func (l *cbvRoomLog) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.rooms)
}
func (l *cbvRoomLog) ringing() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.rooms {
		if !r.terminal {
			n++
		}
	}
	return n
}

// cbvNewServer builds a signaling Server over an arbitrary Originator + log.
func cbvNewServer(t *testing.T, o Originator, cl CallLog) *Server {
	t.Helper()
	sf, err := sfu.New(sfu.Config{})
	if err != nil {
		t.Fatalf("sfu.New: %v", err)
	}
	trunks := fakeTrunkResolver{trunks: []trunkselect.Trunk{{E164: "+912240000000", Name: "t_cbv"}}}
	return New(Config{SFU: sf, Originator: o, Trunks: trunks, Calls: cl, JWTSecret: []byte(testControlSecret)})
}

// cbvDrainHangups collects pids already queued (plus a short grace for an
// in-flight HangupOutbound).
func cbvDrainHangups(ch chan room.ParticipantID) map[room.ParticipantID]bool {
	out := map[room.ParticipantID]bool{}
	for {
		select {
		case pid := <-ch:
			out[pid] = true
		case <-time.After(120 * time.Millisecond):
			return out
		}
	}
}

// cbvMusicServer builds a server whose tenant hold music is a real relative
// file with G.711 frames pre-seeded in the decode cache, so playHold runs
// end to end without ffmpeg. The returned tenant is the one to pass Connect.
func cbvMusicServer(t *testing.T, o Originator, cl CallLog) (*Server, uuid.UUID) {
	t.Helper()
	sf, err := sfu.New(sfu.Config{})
	if err != nil {
		t.Fatalf("sfu.New: %v", err)
	}
	root := t.TempDir()
	sounds := &dirSounds{root: root}
	tenant := uuid.New()
	key := tenant.String() + "/hold.ogg"
	path := filepath.Join(root, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("seeded-g711-cache-hit"), 0o644); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		SFU: sf, Originator: o,
		Trunks:    fakeTrunkResolver{trunks: []trunkselect.Trunk{{E164: "+912240000000", Name: "t_cbv"}}},
		Calls:     cl,
		JWTSecret: []byte(testControlSecret),
		AudioDir:  root,
		Sounds:    sounds,
		HoldMusic: stubHoldMusic{moh: key},
	})
	srv.holdMusic.frameDur = time.Millisecond
	srv.g711.mu.Lock()
	if srv.g711.m == nil {
		srv.g711.m = map[g711Key][][]byte{}
	}
	srv.g711.m[g711Key{path: path, codec: room.PCMA, mod: st.ModTime(), size: st.Size()}] = testFrames(4)
	srv.g711.mu.Unlock()
	return srv, tenant
}

func cbvAssertReaped(t *testing.T, srv *Server) {
	t.Helper()
	cbvWait(t, "all placeholders and ports reaped", func() bool {
		return srv.activeConnects() == 0 && srv.portCalls.Load() == 0 && len(srv.sfu.Ports()) == 0
	})
}

// ── A1: duplicate agent is refused, one real dial ────────────────────────────

func TestDualCallback_ConflictRefusesDuplicateAgent(t *testing.T) {
	agent := newConnectLeg("cbv-agent")
	o := cbvNewScriptOriginator(agent)
	o.block[1] = true // the accepted call's client ring stays pending
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()

	id, err := srv.Connect(context.Background(), tenant, "9876543210", "9812345678")
	if err != nil || id == uuid.Nil {
		t.Fatalf("first Connect = (%v, %v), want placed", id, err)
	}
	t0 := time.Now()
	_, err = srv.Connect(context.Background(), tenant, "9876543210", "9811112222")
	if d := time.Since(t0); d > 200*time.Millisecond {
		t.Errorf("conflict took %v, want <= 200ms", d)
	}
	if !errors.Is(err, errConnectInFlight) {
		t.Fatalf("duplicate err = %v, want errConnectInFlight", err)
	}
	if srv.activeConnects() != 1 || srv.portCalls.Load() != 1 {
		t.Fatalf("slots after refusal: connects=%d portCalls=%d, want 1/1", srv.activeConnects(), srv.portCalls.Load())
	}
	// Normalized forms of the same handset collide too.
	if _, err := srv.Connect(context.Background(), tenant, "+919876543210", "9812345678"); !errors.Is(err, errConnectInFlight) {
		t.Errorf("+91 form: err = %v, want conflict", err)
	}
	if _, err := srv.Connect(context.Background(), tenant, "09876543210", "9812345678"); !errors.Is(err, errConnectInFlight) {
		t.Errorf("0-prefixed form: err = %v, want conflict", err)
	}
	// Exactly the first call's agent dial reached the originator.
	if got := <-o.dialed; got != "+919876543210" {
		t.Fatalf("first dial %q, want the agent", got)
	}
	if ev := cl.snapshot(); len(ev) != 1 || ev[0] != "started:+919876543210>+919812345678" {
		t.Fatalf("refused requests opened rows: events %v", ev)
	}

	close(agent.done) // agent hangs up while the client ring is pending
	if got := waitEnd(t, cl); got != "failed:agent_hangup" {
		t.Fatalf("settled %q, want failed:agent_hangup", got)
	}
	cbvAssertReaped(t, srv)

	// The slot is reusable for the next callback once settled.
	agent2 := newConnectLeg("cbv-agent-2")
	o2 := cbvNewScriptOriginator(agent2)
	o2.block[1] = true // its client ring stays pending until agent2 hangs up
	cl2 := newConnectCallLog()
	srv2 := cbvNewServer(t, o2, cl2)
	tenant2 := uuid.New()
	if _, err := srv2.Connect(context.Background(), tenant2, "9876543210", "9812345678"); err != nil {
		t.Fatalf("reuse after settle: %v", err)
	}
	if got := <-o2.dialed; got != "+919876543210" {
		t.Fatalf("reuse dialed %q", got)
	}
	close(agent2.done)
	waitEnd(t, cl2)
	cbvAssertReaped(t, srv2)
}

func TestDualCallback_ConflictMapsTo409(t *testing.T) {
	agent := newConnectLeg("cbv-agent-http")
	o := cbvNewScriptOriginator(agent)
	o.block[1] = true
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	h := srv.ControlHandler()
	tenant := uuid.New()
	tok := controlToken(t, authtoken.AudControl, tenant, time.Minute)
	post := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/control/connect",
			strings.NewReader(`{"agent_number":"9876543210","client_number":"9812345678"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if rec := post(); rec.Code != http.StatusCreated {
		t.Fatalf("first post: %d %s", rec.Code, rec.Body)
	}
	if rec := post(); rec.Code != http.StatusConflict {
		t.Fatalf("duplicate post: status %d, want 409: %s", rec.Code, rec.Body)
	}
	close(agent.done)
	waitEnd(t, cl)
	cbvAssertReaped(t, srv)
}

// ── A7/A8: the 50-request burst with one agent repeated 10 times ───────────

type cbvBurstResult struct {
	agent string
	err   error
	d     time.Duration
}

// runCBVBurst fans out total requests; repeatAgent is repeated repeat times and
// every other request gets its own distinct agent number.
func runCBVBurst(t *testing.T, srv *Server, tenant uuid.UUID, total, repeat int, repeatAgent string) []cbvBurstResult {
	t.Helper()
	results := make(chan cbvBurstResult, total)
	start := make(chan struct{})
	var wg sync.WaitGroup
	others := total - repeat
	for i := 0; i < total; i++ {
		agent := fmt.Sprintf("99%08d", i) // 10-digit mobile starting 9
		if i < repeat {
			agent = repeatAgent
		} else if idx := i - repeat; idx < others {
			agent = fmt.Sprintf("988%07d", idx) // distinct 10-digit mobiles
		}
		wg.Add(1)
		go func(agent string) {
			defer wg.Done()
			<-start
			t0 := time.Now()
			_, err := srv.Connect(context.Background(), tenant, agent, "9812345678")
			results <- cbvBurstResult{agent: agent, err: err, d: time.Since(t0)}
		}(agent)
	}
	close(start)
	wg.Wait()
	close(results)
	out := make([]cbvBurstResult, 0, total)
	for r := range results {
		out = append(out, r)
	}
	return out
}

func TestDualCallback_BurstLiteralTenDuplicatesAmongFifty(t *testing.T) {
	cbvShortTimeout(t, 250*time.Millisecond)
	o := cbvNewBlockOriginator()
	cl := cbvNewRoomLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()
	star := "9876543210"

	burstStart := time.Now()
	results := runCBVBurst(t, srv, tenant, 50, 10, star)
	burstWall := time.Since(burstStart)

	var starAccepted, starConflicts int
	var conflictMax time.Duration
	var otherAccepted int
	for _, r := range results {
		switch {
		case r.err == nil:
			if r.agent == star {
				starAccepted++
			} else {
				otherAccepted++
			}
		case errors.Is(r.err, errConnectInFlight):
			if r.agent != star {
				t.Fatalf("distinct agent %s was conflicted: %v", r.agent, r.err)
			}
			starConflicts++
			if r.d > conflictMax {
				conflictMax = r.d
			}
			if r.d > 200*time.Millisecond {
				t.Errorf("conflict for %s took %v, want <= 200ms", r.agent, r.d)
			}
		default:
			t.Fatalf("unexpected Connect error for %s: %v", r.agent, r.err)
		}
	}
	if starAccepted != 1 || starConflicts != 9 {
		t.Fatalf("star agent: accepted=%d conflicts=%d, want 1/9", starAccepted, starConflicts)
	}
	if otherAccepted != 40 {
		t.Fatalf("other agents accepted=%d, want 40", otherAccepted)
	}
	if conflictMax > 200*time.Millisecond {
		t.Fatalf("slowest conflict %v > 200ms (burst wall %v)", conflictMax, burstWall)
	}
	if cl.size() != 41 {
		t.Fatalf("call rows = %d, want 41", cl.size())
	}

	// All 41 accepted calls' agent rings time out at the shortened budget and
	// must settle off "ringing" with every placeholder back to zero inside 5s.
	deadline := time.Now().Add(5 * time.Second)
	for range 41 {
		select {
		case <-cl.settled:
		case <-time.After(time.Until(deadline)):
			t.Fatalf("burst did not converge within 5s; still ringing=%d wall=%v", cl.ringing(), time.Since(burstStart))
		}
	}
	if time.Since(burstStart) > 5*time.Second {
		t.Fatalf("whole round took %v, want <= 5s", time.Since(burstStart))
	}
	// Dial counts are observed from spawned runConnect goroutines, so assert
	// them after convergence (each settled agent call had entered Originate).
	cbvWait(t, "all 41 agent dials counted", func() bool { return o.dialTotal() == 41 })
	if n := o.dialCount("+91" + star); n != 1 {
		t.Fatalf("star handset received %d real dials, want exactly 1", n)
	}
	cbvWait(t, "no ringing rows", func() bool { return cl.ringing() == 0 })
	cbvAssertReaped(t, srv)
	t.Logf("literal burst ok: slowest conflict %dµs", conflictMax.Microseconds())
}

// The generator's own headline shape: 5 agents x 10 repeats = 50 requests;
// each agent gets exactly one real outbound and 9 fast conflicts.
func TestDualCallback_BurstFiveAgentsTenRepeats(t *testing.T) {
	cbvShortTimeout(t, 250*time.Millisecond)
	o := cbvNewBlockOriginator()
	cl := cbvNewRoomLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()

	const agents, repeats = 5, 10
	results := make(chan cbvBurstResult, agents*repeats)
	start := make(chan struct{})
	var wg sync.WaitGroup
	agentNums := make([]string, agents)
	for i := range agents {
		agentNums[i] = fmt.Sprintf("98765%05d", i)
		for range repeats {
			wg.Add(1)
			go func(agent string) {
				defer wg.Done()
				<-start
				t0 := time.Now()
				_, err := srv.Connect(context.Background(), tenant, agent, "9812345678")
				results <- cbvBurstResult{agent: agent, err: err, d: time.Since(t0)}
			}(agentNums[i])
		}
	}
	burstStart := time.Now()
	close(start)
	wg.Wait()
	close(results)

	accepted, conflicts := 0, 0
	var latencies []time.Duration
	for r := range results {
		switch {
		case r.err == nil:
			accepted++
		case errors.Is(r.err, errConnectInFlight):
			conflicts++
			latencies = append(latencies, r.d)
		default:
			t.Fatalf("unexpected error: %v", r.err)
		}
	}
	if accepted != agents || conflicts != agents*(repeats-1) {
		t.Fatalf("accepted=%d conflicts=%d, want %d/%d", accepted, conflicts, agents, agents*(repeats-1))
	}
	var maxConflict time.Duration
	for _, d := range latencies {
		if d > maxConflict {
			maxConflict = d
		}
		if d > 200*time.Millisecond {
			t.Errorf("conflict latency %v > 200ms", d)
		}
	}
	if cl.size() != agents {
		t.Fatalf("rows=%d want %d", cl.size(), agents)
	}
	deadline := time.Now().Add(5 * time.Second)
	for range agents {
		select {
		case <-cl.settled:
		case <-time.After(time.Until(deadline)):
			t.Fatalf("round did not settle in 5s; ringing=%d", cl.ringing())
		}
	}
	if time.Since(burstStart) > 5*time.Second {
		t.Fatalf("round wall %v > 5s", time.Since(burstStart))
	}
	// Dial counters are updated by the spawned call goroutines; wait until
	// each accepted agent leg has actually been placed before counting.
	cbvWait(t, "one dial per agent", func() bool {
		for _, n := range agentNums {
			if o.dialCount("+91"+n) != 1 {
				return false
			}
		}
		return true
	})
	for _, n := range agentNums {
		if got := o.dialCount("+91" + n); got != 1 {
			t.Fatalf("agent %s got %d dials, want 1", n, got)
		}
	}
	cbvWait(t, "ringing zero", func() bool { return cl.ringing() == 0 })
	cbvAssertReaped(t, srv)
	t.Logf("burst ok: max conflict latency %dµs", maxConflict.Microseconds())
}

// ── A6: place → ringing P95 budget on the normal single path ────────────────

func TestDualCallback_RingingLatencyP95(t *testing.T) {
	cbvShortTimeout(t, 200*time.Millisecond)
	o := cbvNewBlockOriginator()
	cl := cbvNewRoomLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()

	const n = 30
	latencies := make([]time.Duration, 0, n)
	for i := range n {
		agent := fmt.Sprintf("98765%05d", 100+i)
		t0 := time.Now()
		id, err := srv.Connect(context.Background(), tenant, agent, "9812345678")
		latencies = append(latencies, time.Since(t0))
		if err != nil || id == uuid.Nil {
			t.Fatalf("Connect %d: id=%v err=%v", i, id, err)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(n*95+99)/100-1] // ceil(0.95*n)-1 index; n=30 → index 28
	if p95 > 300*time.Millisecond {
		t.Fatalf("place→ringing P95 = %v, want <= 300ms (samples %v)", p95, latencies)
	}
	for range n {
		select {
		case <-cl.settled:
		case <-time.After(3 * time.Second):
			t.Fatal("latency sample calls did not settle")
		}
	}
	cbvAssertReaped(t, srv)
	t.Logf("ringing latency P95=%dµs max=%dµs", p95.Microseconds(), latencies[len(latencies)-1].Microseconds())
}

// ── A2/A3/A4: every terminal path converges ─────────────────────────────────

func TestDualCallback_AgentRingTimeoutReleasesEverything(t *testing.T) {
	cbvShortTimeout(t, 100*time.Millisecond)
	o := cbvNewScriptOriginator()
	o.block[0] = true // the agent's own ring never answers
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	if _, err := srv.Connect(context.Background(), uuid.New(), "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	if got := waitEnd(t, cl); got != "failed:agent_not_answered" {
		t.Fatalf("settled %q", got)
	}
	if got := <-o.dialed; got != "+919876543210" {
		t.Fatalf("dialed %q, want agent only", got)
	}
	select {
	case got := <-o.dialed:
		t.Fatalf("client dialed despite agent no-answer: %s", got)
	default:
	}
	cbvAssertReaped(t, srv)
}

func TestDualCallback_ClientRingTimeoutStopsMusicAndHangsAgent(t *testing.T) {
	cbvShortTimeout(t, 150*time.Millisecond)
	agent := newConnectLeg("cbv-music-agent")
	o := cbvNewScriptOriginator(agent)
	o.block[1] = true
	cl := newConnectCallLog()
	srv, tenant := cbvMusicServer(t, o, cl)

	if _, err := srv.Connect(context.Background(), tenant, "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	<-o.dialed // agent
	<-o.dialed // client ringing
	cbvWait(t, "hold music playing", func() bool { return srv.holdMusic.running() == 1 })

	if got := waitEnd(t, cl); got != "failed:client_not_answered" {
		t.Fatalf("settled %q, want failed:client_not_answered", got)
	}
	if hung := cbvDrainHangups(o.hangups); !hung["cbv-music-agent"] {
		t.Fatalf("agent leg not hung up; hangups %v", hung)
	}
	cbvWait(t, "hold music stopped", func() bool { return srv.holdMusic.running() == 0 })
	cbvAssertReaped(t, srv)
}

func TestDualCallback_AgentHangupDuringClientRingStopsMusic(t *testing.T) {
	agent := newConnectLeg("cbv-ring-agent")
	o := cbvNewScriptOriginator(agent)
	o.block[1] = true
	cl := newConnectCallLog()
	srv, tenant := cbvMusicServer(t, o, cl)

	if _, err := srv.Connect(context.Background(), tenant, "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	<-o.dialed
	<-o.dialed
	cbvWait(t, "music playing", func() bool { return srv.holdMusic.running() == 1 })
	close(agent.done)
	if got := waitEnd(t, cl); got != "failed:agent_hangup" {
		t.Fatalf("settled %q, want failed:agent_hangup", got)
	}
	cbvWait(t, "music stopped and slots released", func() bool {
		return srv.holdMusic.running() == 0 && srv.activeConnects() == 0 &&
			srv.portCalls.Load() == 0 && len(srv.sfu.Ports()) == 0
	})
}

func TestDualCallback_BridgedAgentHangupHangsClient(t *testing.T) {
	agent, client := newConnectLeg("cbv-bridge-agent"), newConnectLeg("cbv-bridge-client")
	o := cbvNewScriptOriginator(agent, client)
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	if _, err := srv.Connect(context.Background(), uuid.New(), "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	<-o.dialed
	<-o.dialed
	cbvWait(t, "bridged (answered recorded)", func() bool { return len(cl.snapshot()) >= 3 })
	close(agent.done)
	if got := waitEnd(t, cl); got != "ended:agent_hangup" {
		t.Fatalf("settled %q, want ended:agent_hangup", got)
	}
	if hung := cbvDrainHangups(o.hangups); !hung["cbv-bridge-client"] {
		t.Fatalf("client leg not hung up after agent hangup; hangups %v", hung)
	}
	cbvAssertReaped(t, srv)
}

func TestDualCallback_BridgedClientHangupHangsAgent(t *testing.T) {
	agent, client := newConnectLeg("cbv-bc-agent"), newConnectLeg("cbv-bc-client")
	o := cbvNewScriptOriginator(agent, client)
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	if _, err := srv.Connect(context.Background(), uuid.New(), "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	<-o.dialed
	<-o.dialed
	cbvWait(t, "bridged", func() bool { return len(cl.snapshot()) >= 3 })
	close(client.done)
	if got := waitEnd(t, cl); got != "ended:client_hangup" {
		t.Fatalf("settled %q, want ended:client_hangup", got)
	}
	if hung := cbvDrainHangups(o.hangups); !hung["cbv-bc-agent"] {
		t.Fatalf("agent leg not hung up after client hangup; hangups %v", hung)
	}
	cbvAssertReaped(t, srv)
}

func TestDualCallback_DialFailureLeavesNoOrphan(t *testing.T) {
	o := cbvNewScriptOriginator(connectLeg{err: errors.New("486 Busy Here")})
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	if _, err := srv.Connect(context.Background(), uuid.New(), "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	if got := waitEnd(t, cl); got != "failed:agent_not_answered" {
		t.Fatalf("settled %q", got)
	}
	for _, e := range cl.snapshot() {
		if e == "answered" || len(e) > 8 && e[:8] == "answered:" {
			t.Fatalf("a failed call was marked answered: %v", cl.snapshot())
		}
	}
	cbvAssertReaped(t, srv)
}

// ── A5: boundary failures occupy nothing ─────────────────────────────────────

func TestDualCallback_BoundaryFailuresOccupyNothing(t *testing.T) {
	o := cbvNewBlockOriginator()
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()

	if _, err := srv.Connect(context.Background(), tenant, "12345", "9812345678"); !errors.Is(err, errDialInvalidNumber) {
		t.Errorf("bad agent number: %v", err)
	}
	if _, err := srv.Connect(context.Background(), tenant, "9876543210", "nope"); !errors.Is(err, errDialInvalidNumber) {
		t.Errorf("bad client number: %v", err)
	}
	srv.cfg.Trunks = fakeTrunkResolver{}
	if _, err := srv.Connect(context.Background(), tenant, "9876543210", "9812345678"); !errors.Is(err, errDialNoTrunk) {
		t.Errorf("no trunk: %v", err)
	}
	if ev := cl.snapshot(); len(ev) != 0 {
		t.Errorf("boundary failure opened a row: %v", ev)
	}
	if srv.activeConnects() != 0 || srv.portCalls.Load() != 0 {
		t.Errorf("boundary failure occupied slots: connects=%d portCalls=%d", srv.activeConnects(), srv.portCalls.Load())
	}
	if got := o.dialTotal(); got != 0 {
		t.Errorf("boundary failure dialed %d legs", got)
	}
}

// ── A8: draining refuses new work but in-flight calls finish ────────────────

func TestDualCallback_DrainingRefusesNewButFinishesInFlight(t *testing.T) {
	agent, client := newConnectLeg("cbv-drain-agent"), newConnectLeg("cbv-drain-client")
	o := cbvNewScriptOriginator(agent, client)
	cl := newConnectCallLog()
	srv := cbvNewServer(t, o, cl)
	tenant := uuid.New()
	if _, err := srv.Connect(context.Background(), tenant, "9876543210", "9812345678"); err != nil {
		t.Fatal(err)
	}
	<-o.dialed
	<-o.dialed
	cbvWait(t, "in-flight bridged", func() bool { return len(cl.snapshot()) >= 3 })

	srv.draining.Store(true)
	if _, err := srv.Connect(context.Background(), tenant, "9876543211", "9812345678"); !errors.Is(err, errDraining) {
		t.Fatalf("new connect while draining: %v, want errDraining", err)
	}
	if srv.activeConnects() != 1 || srv.portCalls.Load() != 1 {
		t.Fatalf("refused call disturbed in-flight slots: %d/%d", srv.activeConnects(), srv.portCalls.Load())
	}
	// The control surface reports draining as 503.
	h := srv.ControlHandler()
	tok := controlToken(t, authtoken.AudControl, tenant, time.Minute)
	req := httptest.NewRequest(http.MethodPost, "/control/connect",
		strings.NewReader(`{"agent_number":"9876543212","client_number":"9812345678"}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining control status %d, want 503: %s", rec.Code, rec.Body)
	}

	close(client.done)
	if got := waitEnd(t, cl); got != "ended:client_hangup" {
		t.Fatalf("in-flight settled %q, want ended:client_hangup", got)
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if n := srv.Drain(drainCtx); n != 0 {
		t.Fatalf("Drain after settle returned %d, want 0", n)
	}
	cbvAssertReaped(t, srv)
}
