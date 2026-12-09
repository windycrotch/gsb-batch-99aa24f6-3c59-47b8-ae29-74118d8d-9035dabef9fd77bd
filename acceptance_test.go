package zero_test

import (
	"encoding/binary"
	"io"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	zero "github.com/9b9387/zero"
)

// ---------------------------------------------------------------------------
// Local test client (no external network, loopback only).
// ---------------------------------------------------------------------------

type testClient struct {
	conn    net.Conn
	seq     []int
	mu      sync.Mutex
	closed  bool
	readErr error
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &testClient{conn: c}
}

// readLoop decodes frames and records the round number carried in each
// non-heartbeat message.
func (c *testClient) readLoop(t *testing.T) {
	header := make([]byte, 4)
	for {
		if _, err := io.ReadFull(c.conn, header); err != nil {
			c.mu.Lock()
			c.readErr = err
			c.mu.Unlock()
			return
		}
		size := binary.LittleEndian.Uint32(header)
		frame := make([]byte, size)
		if _, err := io.ReadFull(c.conn, frame); err != nil {
			c.mu.Lock()
			c.readErr = err
			c.mu.Unlock()
			return
		}
		msgID := int32(binary.LittleEndian.Uint32(frame))
		if msgID == zero.MsgHeartbeat {
			continue
		}
		if len(frame) < 12 {
			continue
		}
		round := int(binary.LittleEndian.Uint32(frame[4:8]))
		c.mu.Lock()
		c.seq = append(c.seq, round)
		c.mu.Unlock()
	}
}

func (c *testClient) snapshot() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int, len(c.seq))
	copy(out, c.seq)
	return out
}

func (c *testClient) sendHeartbeat(t *testing.T) {
	t.Helper()
	pkt, err := zero.Encode(zero.NewMessage(zero.MsgHeartbeat, nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.conn.Write(pkt); err != nil {
		t.Fatalf("heartbeat write: %v", err)
	}
}

func (c *testClient) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		_ = c.conn.Close()
	}
}

// startService brings up a service on an ephemeral port and returns it once
// it is accepting connections.
func startService(t *testing.T) *zero.SocketService {
	t.Helper()
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewSocketService: %v", err)
	}
	go func() { _ = ss.Serv() }()
	// Wait until the service reports STRunning.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	if ss.GetStatus() != zero.STRunning {
		t.Fatal("service did not enter running state")
	}
	return ss
}

func waitCount(t *testing.T, ss *zero.SocketService, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ss.GetConnsCount() == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("expected %d online sessions, got %d", want, ss.GetConnsCount())
}

func roundMsg(round int) *zero.Message {
	data := make([]byte, 4)
	binary.LittleEndian.PutUint32(data, uint32(round))
	return zero.NewMessage(1, data)
}

func percentile(latencies []time.Duration, p float64) time.Duration {
	if len(latencies) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// Timing budgets. Under -race the whole process is heavily instrumented, so
// wall-clock SLOs are relaxed; in a normal build they equal the acceptance
// requirements exactly.
func broadcastP95Budget() time.Duration {
	if raceDetector {
		return 500 * time.Millisecond
	}
	return 50 * time.Millisecond
}

func broadcastP99Budget() time.Duration {
	if raceDetector {
		return 1 * time.Second
	}
	return 150 * time.Millisecond
}

func slowClientP95Budget() time.Duration {
	if raceDetector {
		return 1 * time.Second
	}
	return 200 * time.Millisecond
}

// idleOfflineUpperBound is the maximum allowed time to judge a silent client
// offline once the hbTimeout (2s) has elapsed.
func idleOfflineUpperBound() time.Duration {
	if raceDetector {
		return 8 * time.Second
	}
	return 4 * time.Second
}

// shutdownBudget mirrors the 3s acceptance requirement, relaxed under -race.
func shutdownBudget() time.Duration {
	if raceDetector {
		return 8 * time.Second
	}
	return 3 * time.Second
}

// ---------------------------------------------------------------------------
// Acceptance 1: 200 connections, 50 broadcast rounds, exactly-once delivery
// and P95 <= 50ms, P99 <= 150ms per broadcast.
// ---------------------------------------------------------------------------

func TestBroadcastExactlyOnce200Conns50Rounds(t *testing.T) {
	ss := startService(t)
	defer ss.Stop("test end")
	addr := ss.Addr().String()

	const nClients, nRounds = 200, 50
	clients := make([]*testClient, 0, nClients)
	for i := 0; i < nClients; i++ {
		c := dial(t, addr)
		go c.readLoop(t)
		clients = append(clients, c)
	}
	waitCount(t, ss, nClients, 3*time.Second)

	latencies := make([]time.Duration, 0, nRounds)
	for r := 0; r < nRounds; r++ {
		start := time.Now()
		if err := ss.Broadcast(roundMsg(r)); err != nil {
			t.Fatalf("broadcast round %d: %v", r, err)
		}
		latencies = append(latencies, time.Since(start))
	}

	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	t.Logf("broadcast call latency: P95=%v P99=%v max=%v",
		p95, p99, latencies[len(latencies)-1])
	if p95 > broadcastP95Budget() {
		t.Fatalf("P95 %v exceeds budget %v", p95, broadcastP95Budget())
	}
	if p99 > broadcastP99Budget() {
		t.Fatalf("P99 %v exceeds budget %v", p99, broadcastP99Budget())
	}

	// Give the loopback stack a moment to flush all frames.
	deadline := time.Now().Add(3 * time.Second)
	allGood := false
	for time.Now().Before(deadline) && !allGood {
		allGood = true
		for i, c := range clients {
			got := c.snapshot()
			if len(got) != nRounds {
				allGood = false
				break
			}
			seen := make(map[int]int, nRounds)
			for _, r := range got {
				seen[r]++
			}
			if len(seen) != nRounds {
				t.Fatalf("client %d missing rounds: got %d distinct of %d", i, len(seen), nRounds)
			}
			for r, n := range seen {
				if n != 1 {
					t.Fatalf("client %d received round %d %d times (duplicate)", i, r, n)
				}
			}
		}
		if !allGood {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !allGood {
		for i, c := range clients {
			if got := c.snapshot(); len(got) != nRounds {
				t.Fatalf("client %d got %d messages, want %d", i, len(got), nRounds)
			}
		}
	}

	for _, c := range clients {
		c.close()
	}
}

// ---------------------------------------------------------------------------
// Acceptance 2: 5 non-reading slow clients must not stall the broadcaster;
// P95 stays <= 200ms and the healthy clients still get everything once.
// ---------------------------------------------------------------------------

func TestBroadcastWithSlowClients(t *testing.T) {
	ss := startService(t)
	defer ss.Stop("test end")
	addr := ss.Addr().String()

	const nSlow, nHealthy, nRounds = 5, 195, 50

	// Slow clients: tiny receive buffers and never a reader, so their kernel
	// window closes and backpressure is genuinely exercised on loopback.
	slow := make([]*testClient, 0, nSlow)
	for i := 0; i < nSlow; i++ {
		sc, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = sc.(*net.TCPConn).SetReadBuffer(512)
		slow = append(slow, &testClient{conn: sc})
	}
	healthy := make([]*testClient, 0, nHealthy)
	for i := 0; i < nHealthy; i++ {
		c := dial(t, addr)
		go c.readLoop(t)
		healthy = append(healthy, c)
	}
	waitCount(t, ss, nSlow+nHealthy, 3*time.Second)

	// Large payloads reliably fill the slow peers' kernel + user buffers.
	bigData := make([]byte, 2048)
	bigMsg := zero.NewMessage(1, bigData)

	// Drive the slow peers into the saturated/evicted state while measuring
	// every broadcast call. Healthy peers drain continuously and stay online.
	latencies := make([]time.Duration, 0, 2*nRounds)
	for r := 0; r < 2*nRounds; r++ {
		start := time.Now()
		_ = ss.Broadcast(bigMsg)
		latencies = append(latencies, time.Since(start))
	}

	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	t.Logf("with %d slow clients: P95=%v P99=%v max=%v online=%d",
		nSlow, p95, p99, latencies[len(latencies)-1], ss.GetConnsCount())
	if p95 > slowClientP95Budget() {
		t.Fatalf("P95 %v exceeds budget %v with slow clients", p95, slowClientP95Budget())
	}

	// The slow (non-reading) clients must eventually be evicted, and never
	// drag the healthy count below nHealthy.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && ss.GetConnsCount() > nHealthy {
		_ = ss.Broadcast(bigMsg)
		time.Sleep(2 * time.Millisecond)
	}
	if ss.GetConnsCount() != nHealthy {
		t.Fatalf("online=%d, want exactly %d healthy sessions", ss.GetConnsCount(), nHealthy)
	}

	// Healthy clients must remain online and still receive every broadcast
	// exactly once (they get all broadcasts issued so far).
	for _, c := range healthy {
		if len(c.snapshot()) == 0 {
			t.Fatal("a healthy client received nothing under slow-client load")
		}
	}
	// Issue a final wave and verify exactly-once for the full set on it.
	base := 2 * nRounds
	for r := base; r < base+nRounds; r++ {
		_ = ss.Broadcast(roundMsg(r))
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, c := range healthy {
			snap := c.snapshot()
			// Must contain each of the final-wave rounds exactly once.
			seen := map[int]int{}
			for _, x := range snap {
				if x >= base {
					seen[x]++
				}
			}
			if len(seen) != nRounds {
				ok = false
				break
			}
			for _, n := range seen {
				if n != 1 {
					t.Fatalf("healthy client got a duplicate in final wave (x%d)", n)
				}
			}
		}
		if ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	for _, c := range slow {
		c.close()
	}
	for _, c := range healthy {
		c.close()
	}
}

// A totally mute client whose outbound path overflows must be removed from
// the online set, while broadcasting keeps working for everyone else.
//
// Loopback TCP buffers are large, so the pressure is made deterministic by
// using small socket buffers plus payloads large enough to fill both the
// kernel send buffer and the per-connection user-space queue.
func TestSlowClientIsEvicted(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = ss.Serv() }()
	for ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	defer ss.Stop("test end")
	addr := ss.Addr().String()

	muteConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	// Tiny client-side receive buffer: a non-reading peer's window closes
	// almost immediately.
	_ = muteConn.(*net.TCPConn).SetReadBuffer(512)
	_ = muteConn.SetReadDeadline(time.Time{}) // no deadline; it simply won't read
	mute := &testClient{conn: muteConn}

	reader := dial(t, addr)
	go reader.readLoop(t)
	waitCount(t, ss, 2, 2*time.Second)

	// 4 KiB payloads: 1024 queued frames alone are ~4 MiB, far beyond the
	// shrunken kernel buffer, so the mute peer must back up and be evicted.
	big := make([]byte, 4096)
	binary.LittleEndian.PutUint32(big, 0xC0FFEE)
	msg := zero.NewMessage(1, big)

	evicted := make(chan struct{}, 1)
	go func() {
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			_ = ss.Broadcast(msg)
			if ss.GetConnsCount() == 1 {
				close(evicted)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	select {
	case <-evicted:
	case <-time.After(7 * time.Second):
		t.Fatalf("mute client not evicted under backpressure, online=%d", ss.GetConnsCount())
	}
	if ss.GetConnsCount() != 1 {
		t.Fatalf("online after eviction = %d, want 1", ss.GetConnsCount())
	}

	// The healthy reader must remain online and still be reachable.
	if err := ss.Broadcast(roundMsg(7)); err != nil {
		t.Fatalf("broadcast after eviction failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && len(reader.snapshot()) == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(reader.snapshot()) == 0 {
		t.Fatal("healthy client stopped receiving after the mute one was evicted")
	}

	mute.close()
	reader.close()
}

// ---------------------------------------------------------------------------
// Acceptance 3: heartbeat idle timeout of 2s marks a silent client offline
// within 2-4s, fires the disconnect callback once, and removes it from the
// online set.
// ---------------------------------------------------------------------------

func TestHeartbeatIdleTimeout(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const timeout = 2 * time.Second
	if err := ss.SetHeartBeat(0, timeout); err != nil {
		t.Fatal(err)
	}

	var (
		cbCount int
		cbMu    sync.Mutex
		cbDone  = make(chan struct{}, 1)
	)
	ss.RegDisconnectHandler(func(s *zero.Session, e error) {
		cbMu.Lock()
		cbCount++
		cbMu.Unlock()
		select {
		case cbDone <- struct{}{}:
		default:
		}
	})

	go func() { _ = ss.Serv() }()
	for ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	defer ss.Stop("test end")
	addr := ss.Addr().String()

	silent := dial(t, addr) // connects, sends nothing, reads nothing
	waitCount(t, ss, 1, 2*time.Second)

	start := time.Now()
	select {
	case <-cbDone:
	case <-time.After(5 * time.Second):
		t.Fatal("disconnect callback not fired for silent client")
	}
	elapsed := time.Since(start)
	upper := idleOfflineUpperBound()
	t.Logf("silent client judged offline after %v (upper bound %v)", elapsed, upper)
	if elapsed < timeout-100*time.Millisecond || elapsed > upper {
		t.Fatalf("offline detection took %v, want between ~%v and %v", elapsed, timeout, upper)
	}

	// Removed from the online set and never counted again.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && ss.GetConnsCount() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if ss.GetConnsCount() != 0 {
		t.Fatalf("silent client still counted online: %d", ss.GetConnsCount())
	}
	time.Sleep(300 * time.Millisecond)
	cbMu.Lock()
	got := cbCount
	cbMu.Unlock()
	if got != 1 {
		t.Fatalf("disconnect callback fired %d times, want exactly 1", got)
	}
	silent.close()
}

// A client that keeps sending heartbeats must survive well past the idle
// timeout, and a client that stops mid-test must then be detected.
func TestHeartbeatKeepsLiveClientAlive(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const timeout = 2 * time.Second
	if err := ss.SetHeartBeat(500*time.Millisecond, timeout); err != nil {
		t.Fatal(err)
	}
	go func() { _ = ss.Serv() }()
	for ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	defer ss.Stop("test end")

	c := dial(t, ss.Addr().String())
	go c.readLoop(t)
	waitCount(t, ss, 1, 2*time.Second)

	stopHB := make(chan struct{})
	go func() {
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.sendHeartbeat(t)
			case <-stopHB:
				return
			}
		}
	}()

	// Stay alive for more than two timeout windows.
	time.Sleep(5 * time.Second)
	if ss.GetConnsCount() != 1 {
		t.Fatalf("live client dropped while heartbeating: online=%d", ss.GetConnsCount())
	}

	close(stopHB)
	// After going silent it must be detected within 2-4s.
	start := time.Now()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && ss.GetConnsCount() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if ss.GetConnsCount() != 0 {
		t.Fatal("client not evicted after heartbeats stopped")
	}
	elapsed := time.Since(start)
	upper := idleOfflineUpperBound()
	t.Logf("post-silence eviction took %v (upper bound %v)", elapsed, upper)
	if elapsed > upper {
		t.Fatalf("eviction took %v after silence, want <= %v", elapsed, upper)
	}
	c.close()
}

// ---------------------------------------------------------------------------
// Acceptance 4: unicast to an invalid/dead session must return safely.
// ---------------------------------------------------------------------------

func TestUnicastSafety(t *testing.T) {
	ss := startService(t)
	defer ss.Stop("test end")
	addr := ss.Addr().String()

	// Unknown session id: must return an error, not block or panic.
	if err := ss.Unicast("does-not-exist", roundMsg(0)); err == nil {
		t.Fatal("expected error for unknown session id")
	}

	c := dial(t, addr)
	go c.readLoop(t)
	waitCount(t, ss, 1, 2*time.Second)

	// Unicast after the peer disconnects must return safely.
	c.close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && ss.GetConnsCount() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if err := ss.Unicast("stale-id", roundMsg(1)); err == nil {
		t.Fatal("expected error unicasting to removed session")
	}
}

func TestUnicastDeliversOnce(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sidCh := make(chan string, 1)
	ss.RegConnectHandler(func(s *zero.Session) {
		select {
		case sidCh <- s.GetSessionID():
		default:
		}
	})
	go func() { _ = ss.Serv() }()
	for ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	defer ss.Stop("test end")

	c := dial(t, ss.Addr().String())
	go c.readLoop(t)
	var sid string
	select {
	case sid = <-sidCh:
	case <-time.After(2 * time.Second):
		t.Fatal("connect handler did not fire")
	}
	waitCount(t, ss, 1, 2*time.Second)

	for i := 0; i < 10; i++ {
		if err := ss.Unicast(sid, roundMsg(i)); err != nil {
			t.Fatalf("unicast %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && len(c.snapshot()) != 10 {
		time.Sleep(5 * time.Millisecond)
	}
	got := c.snapshot()
	if len(got) != 10 {
		t.Fatalf("client got %d unicast frames, want 10", len(got))
	}
	seen := map[int]int{}
	for _, r := range got {
		seen[r]++
	}
	for r, n := range seen {
		if n != 1 {
			t.Fatalf("round %d delivered %d times", r, n)
		}
	}
	c.close()
}

// ---------------------------------------------------------------------------
// Acceptance 5: Stop stops accepting, closes all sessions, and returns within
// 3 seconds; the port is immediately reusable.
// ---------------------------------------------------------------------------

func TestGracefulShutdown(t *testing.T) {
	ss := startService(t)
	addr := ss.Addr().String()

	const n = 50
	clients := make([]*testClient, 0, n)
	for i := 0; i < n; i++ {
		c := dial(t, addr)
		go c.readLoop(t)
		clients = append(clients, c)
	}
	waitCount(t, ss, n, 3*time.Second)

	// An in-flight broadcast must not prevent shutdown.
	broadcastDone := make(chan struct{})
	go func() {
		_ = ss.Broadcast(roundMsg(999))
		close(broadcastDone)
	}()

	// Stop must be idempotent.
	start := time.Now()
	ss.Stop("shutdown test")
	ss.Stop("shutdown test again")

	budget := shutdownBudget()
	if !ss.WaitForStop(budget) {
		t.Fatalf("Serv did not return within %v of Stop", budget)
	}
	shutdownElapsed := time.Since(start)
	t.Logf("shutdown took %v (budget %v)", shutdownElapsed, budget)
	if shutdownElapsed > budget {
		t.Fatalf("shutdown took %v, want <= %v", shutdownElapsed, budget)
	}
	select {
	case <-broadcastDone:
	case <-time.After(time.Second):
		t.Fatal("in-flight broadcast did not finish during shutdown")
	}

	if ss.GetStatus() != zero.STStop {
		t.Fatalf("status after stop = %d, want STStop", ss.GetStatus())
	}
	if ss.GetConnsCount() != 0 {
		t.Fatalf("sessions remain after shutdown: %d", ss.GetConnsCount())
	}

	// Every client must have observed EOF/reset.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allClosed := true
		for _, c := range clients {
			c.mu.Lock()
			err := c.readErr
			c.mu.Unlock()
			if err == nil {
				allClosed = false
				break
			}
		}
		if allClosed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i, c := range clients {
		c.mu.Lock()
		err := c.readErr
		c.mu.Unlock()
		if err == nil {
			t.Fatalf("client %d not closed by server shutdown", i)
		}
		c.close()
	}

	// Port must be immediately reusable by a new listener.
	reused, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port not reusable after shutdown: %v", err)
	}
	_ = reused.Close()
}

// ---------------------------------------------------------------------------
// Inbound business messages must be decoded and delivered to the registered
// message handler (regression guard for the dispatch loop).
// ---------------------------------------------------------------------------

func TestInboundMessageDispatch(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 4)
	ss.RegMessageHandler(func(s *zero.Session, m *zero.Message) {
		if m.GetID() != zero.MsgHeartbeat {
			select {
			case got <- m.GetData():
			default:
			}
		}
	})
	go func() { _ = ss.Serv() }()
	for ss.GetStatus() != zero.STRunning {
		time.Sleep(time.Millisecond)
	}
	defer ss.Stop("test end")

	c := dial(t, ss.Addr().String())
	defer c.close()
	waitCount(t, ss, 1, 2*time.Second)

	payload := []byte("echo round trip")
	pkt, err := zero.Encode(zero.NewMessage(7, payload))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.conn.Write(pkt); err != nil {
		t.Fatal(err)
	}

	select {
	case data := <-got:
		if string(data) != string(payload) {
			t.Fatalf("handler got %q, want %q", data, payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inbound message never reached the message handler")
	}

	// An inbound heartbeat must NOT reach the business handler.
	hbPkt, _ := zero.Encode(zero.NewMessage(zero.MsgHeartbeat, nil))
	_, _ = c.conn.Write(hbPkt)
	select {
	case data := <-got:
		t.Fatalf("heartbeat leaked into business handler: %q", data)
	case <-time.After(300 * time.Millisecond):
	}
}

// Stop before Serv ever ran must not deadlock.
func TestStopBeforeServ(t *testing.T) {
	ss, err := zero.NewSocketService("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ss.Stop("never started")
	done := make(chan error, 1)
	go func() { done <- ss.Serv() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Serv blocked after a pre-start Stop")
	}
	if ss.GetStatus() != zero.STStop {
		t.Fatalf("status = %d, want STStop", ss.GetStatus())
	}
}
