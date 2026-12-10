package matchmaking

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/catalinfl/adler"
)

// TestAccA6_LoadTwoHundredMixedConvergence drives 200 real WebSocket
// connections through a parallel enqueue phase followed by a burst disconnect
// of half the peers. It verifies the production budgets from the task:
//
//   - the 200-connection enqueue phase completes inside 5 seconds;
//   - every killed session is out of both queues and closed within 1 second of
//     the disconnect burst;
//   - the queue state is globally consistent (no session in both queues, no
//     queued session in a room, no closed room member);
//   - after tearing all connections down, the process goroutine count returns
//     near the pre-traffic baseline instead of growing monotonically.
func TestAccA6_LoadTwoHundredMixedConvergence(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}

	const total = 200
	const killed = total / 2

	h := newAccHarness(t,
		WithRoomSize(2),
		WithQueueLength(total),
		WithCommandBuffer(4096),
		// A short partial-room timeout with min size one lets the last live
		// singleton drain into a room after the disconnect storm, so the final
		// queue snapshot is empty while all structural invariants still apply.
		WithMinRoomSize(1),
		WithPartialRoomTimeout(100*time.Millisecond),
	)

	// Baseline goroutine count after the server and worker exist but before
	// traffic. Give runtime teardown from any prior test a moment to settle.
	time.Sleep(20 * time.Millisecond)
	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	peers := make([]*accPeer, total)
	sessions := make([]*adler.Session, total)
	enqueuedAt := make([]time.Time, total)
	var addErrs sync.Mutex
	var addErrList []error

	dialStart := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("a6-load-%d", idx)
			peer, session := h.connect(id)
			if err := h.mm.AddToQueue(session); err != nil {
				addErrs.Lock()
				addErrList = append(addErrList, fmt.Errorf("AddToQueue[%d]: %w", idx, err))
				addErrs.Unlock()
			}
			peers[idx] = peer
			sessions[idx] = session
			enqueuedAt[idx] = time.Now()
		}(i)
	}
	wg.Wait()
	connectElapsed := time.Since(dialStart)
	if len(addErrList) > 0 {
		t.Fatalf("enqueue errors: %v", addErrList[0])
	}
	if connectElapsed > 5*time.Second {
		t.Fatalf("200-connection enqueue phase took %v (>5s)", connectElapsed)
	}

	// Burst-disconnect the even-indexed half.
	burstStart := time.Now()
	for i := 0; i < killed; i++ {
		peers[i*2].kill()
	}

	// Convergence within one second of the burst for every dead session.
	converged := false
	deadline := burstStart.Add(time.Second)
	var finalStats Stats
	for time.Now().Before(deadline) {
		finalStats = h.mm.Stats()
		deadCleared := true
		for i := 0; i < killed; i++ {
			idx := i * 2
			inMain, inWait := h.queueMembership(sessions[idx])
			if inMain || inWait || !sessions[idx].IsClosed() {
				deadCleared = false
				break
			}
		}
		if deadCleared && h.disconnects.Load() >= killed {
			converged = true
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	convergeElapsed := time.Since(burstStart)
	if !converged {
		t.Fatalf("dead sessions did not converge within 1s (elapsed=%v stats=%+v disconnects=%d)",
			convergeElapsed, finalStats, h.disconnects.Load())
	}
	if convergeElapsed > time.Second {
		t.Fatalf("convergence took %v (>1s)", convergeElapsed)
	}

	// Let the partial-room drain finish so live survivors settle into rooms.
	h.waitStats(2*time.Second, func(st Stats) bool { return st.Queued == 0 && st.Waiting == 0 })

	// Global state invariants across all 200 sessions.
	for i := 0; i < total; i++ {
		inMain, inWait := h.queueMembership(sessions[i])
		if inMain && inWait {
			t.Fatalf("session %d tracked in both queues", i)
		}
		inQueue := inMain || inWait
		inRoom := sessions[i].Room() != nil
		if inQueue && inRoom {
			t.Fatalf("session %d is both queued and in a room", i)
		}
		if i%2 == 0 && inQueue {
			t.Fatalf("killed session %d still occupies a queue", i)
		}
	}
	for _, room := range h.a.Rooms() {
		for _, member := range room.Sessions() {
			if member.IsClosed() {
				t.Fatalf("room %s contains closed member", room.Name())
			}
			if member.Room() != room {
				t.Fatalf("room %s member pointer mismatch", room.Name())
			}
		}
	}
	// Every surviving (odd) session should now belong to a room thanks to the
	// full-room pairing plus the partial-room timeout drain.
	for i := 1; i < total; i += 2 {
		if sessions[i].Room() == nil {
			t.Fatalf("live session %d ended neither queued nor in a room; stats=%+v", i, h.mm.Stats())
		}
	}

	t.Logf("A6 load: connect/enqueue=%v converge=%v stats=%+v goroutinesBase=%d",
		connectElapsed, convergeElapsed, h.mm.Stats(), baselineGoroutines)

	// Tear down every remaining connection and shut the matchmaker/server down.
	for i := 1; i < total; i += 2 {
		peers[i].kill()
	}
	if !h.waitDisconnects(total, 3*time.Second) {
		t.Fatalf("only %d/%d disconnect callbacks during teardown", h.disconnects.Load(), total)
	}
	h.close()

	// Goroutine count must return to the baseline neighborhood.
	deadlineGC := time.Now().Add(3 * time.Second)
	goroutines := runtime.NumGoroutine()
	for time.Now().Before(deadlineGC) {
		runtime.GC()
		goroutines = runtime.NumGoroutine()
		if goroutines <= baselineGoroutines+16 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if goroutines > baselineGoroutines+80 {
		t.Fatalf("goroutines grew from %d to %d after the 200-connection load (leak)",
			baselineGoroutines, goroutines)
	}
	t.Logf("A6 goroutines after teardown: %d (baseline %d)", goroutines, baselineGoroutines)
}

// TestAccA7_MatchEventLatencyBudget measures real end-to-end MatchFound
// latency (from accepted AddToQueue to the client parsing the frame) under a
// steady multi-pair load and enforces P95 <= 200ms and P99 <= 500ms.
func TestAccA7_MatchEventLatencyBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("latency test")
	}

	const clients = 80 // 40 room-size-2 matches
	h := newAccHarness(t,
		WithRoomSize(2),
		WithQueueLength(clients),
		WithCommandBuffer(4096),
	)

	peers := make([]*accPeer, clients)
	sessions := make([]*adler.Session, clients)
	enqueueNS := make([]int64, clients)

	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("a7-lat-%d", idx)
			peer, session := h.connect(id)
			if err := h.mm.AddToQueue(session); err != nil {
				t.Errorf("AddToQueue[%d]: %v", idx, err)
				return
			}
			peers[idx] = peer
			sessions[idx] = session
			enqueueNS[idx] = time.Now().UnixNano()
		}(i)
	}
	wg.Wait()

	defer func() {
		for _, p := range peers {
			if p != nil {
				p.kill()
			}
		}
	}()

	// Wait for every client to receive its MatchFound frame.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		matched := 0
		for _, p := range peers {
			if p != nil && p.rec.matchNS.Load() != 0 {
				matched++
			}
		}
		if matched == clients {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	latencies := make([]time.Duration, 0, clients)
	for i, p := range peers {
		if p == nil {
			continue
		}
		matchNS := p.rec.matchNS.Load()
		if matchNS == 0 {
			t.Fatalf("client %d never received MatchFound", i)
		}
		latencies = append(latencies, time.Duration(matchNS-enqueueNS[i]))
	}
	if len(latencies) != clients {
		t.Fatalf("collected %d latencies want %d", len(latencies), clients)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[len(latencies)*99/100]
	p50 := latencies[len(latencies)*50/100]
	t.Logf("A7 match latency: n=%d p50=%v p95=%v p99=%v max=%v",
		len(latencies), p50, p95, p99, latencies[len(latencies)-1])

	if p95 > 200*time.Millisecond {
		t.Fatalf("match event P95=%v exceeds 200ms budget", p95)
	}
	if p99 > 500*time.Millisecond {
		t.Fatalf("match event P99=%v exceeds 500ms budget", p99)
	}

	// At scale the room/session/event consistency still holds: 40 rooms of 2.
	rooms := h.a.Rooms()
	if len(rooms) != clients/2 {
		t.Fatalf("created %d rooms want %d", len(rooms), clients/2)
	}
	for _, room := range rooms {
		if room.Len() != 2 {
			t.Fatalf("room %s size=%d want 2", room.Name(), room.Len())
		}
		for _, member := range room.Sessions() {
			if member.Room() != room {
				t.Fatalf("member room pointer mismatch in %s", room.Name())
			}
			if status, ok := h.mm.Status(member); !ok || status != queueStatusPlaying {
				t.Fatalf("member status=%q ok=%v want playing", status, ok)
			}
		}
	}
}
