package main

import (
	"fmt"
	"time"

	"github.com/user/pggate/internal/testpg"
)

// checkLeak polls for up to 5s after the load ends until checked-out pool
// connections report zero and established backend connections are within
// the configured pool capacity.
func checkLeak(metricsAddr string, primary *testpg.Server, replicas []*testpg.Server, primarySize, replicaSize int) leakResult {
	capacity := primarySize + len(replicas)*replicaSize
	res := leakResult{PoolCapacity: capacity}
	deadline := time.Now().Add(5 * time.Second)
	start := time.Now()
	var lastActive float64
	var lastMock int64
	settledAt := time.Time{}

	for time.Now().Before(deadline) {
		m, err := scrapeMetrics(metricsAddr)
		if err == nil {
			lastActive = sumMetric(m, "pggate_pool_active_connections")
		}
		lastMock = primary.Stats().ActiveConns
		for _, r := range replicas {
			lastMock += r.Stats().ActiveConns
		}
		if lastActive == 0 && lastMock <= int64(capacity) {
			settledAt = time.Now()
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	res.ProxyActiveAfter = lastActive
	res.MockActiveAfter = lastMock
	if !settledAt.IsZero() {
		res.SettledWithin5s = true
		res.SettleSeconds = settledAt.Sub(start).Seconds()
	} else {
		res.SettleSeconds = 5
	}
	return res
}

func sumMetric(m map[string]map[string]float64, name string) float64 {
	var sum float64
	for _, v := range m[name] {
		sum += v
	}
	return sum
}

// waitBackendHealth polls the health gauge until it equals want or timeout.
func waitBackendHealth(metricsAddr, role, addr string, want float64, timeout time.Duration) (time.Duration, bool) {
	deadline := time.Now().Add(timeout)
	start := time.Now()
	for time.Now().Before(deadline) {
		m, err := scrapeMetrics(metricsAddr)
		if err == nil {
			if v, ok := metricForBackend(m, "pggate_backend_healthy", role, addr); ok && v == want {
				return time.Since(start), true
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(start), false
}

// queryCounter returns the pggate_backend_queries_total value for a backend.
func queryCounter(metricsAddr, role, addr string) (float64, bool) {
	m, err := scrapeMetrics(metricsAddr)
	if err != nil {
		return 0, false
	}
	return metricForBackend(m, "pggate_backend_queries_total", role, addr)
}

func killPhase(metricsAddr, proxyAddr string, primary *testpg.Server, replicas []*testpg.Server, killed *testpg.Server) killResult {
	kr := killResult{KilledAddr: killed.Addr()}
	step := func(format string, a ...any) {
		fmt.Printf("[kill %s] %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, a...))
	}

	pBefore := primary.Stats()
	var survivorBefore int64
	for _, r := range replicas {
		if r == killed {
			continue
		}
		s := r.Stats()
		survivorBefore += s.Read
	}

	// Continuous read-only flood during the failover window.
	type floodOut struct {
		rep *FloodReport
	}
	floodCh := make(chan floodOut, 1)
	go func() {
		rep, _ := runReadFlood(proxyAddr, 100, 14*time.Second, 5*time.Second)
		floodCh <- floodOut{rep}
	}()

	// Let the flood ramp so there is in-flight traffic when the replica dies.
	time.Sleep(1500 * time.Millisecond)
	step("flood ramped; killing replica %s", killed.Addr())

	killedStatsAtKill := killed.Stats()
	kr.KilledReadAtKill = killedStatsAtKill.Read
	counterOK := false
	if _, ok := queryCounterStable(metricsAddr, "replica", killed.Addr()); ok {
		counterOK = true
	}

	killed.Kill()
	step("replica killed; polling health gauge")

	// Convergence: health gauge must flip to 0 within 3s.
	after, healthy := waitBackendHealth(metricsAddr, "replica", killed.Addr(), 0, 3*time.Second)
	kr.HealthUnhealthyAfterS = after.Seconds()
	kr.ConvergedWithin3s = healthy && after <= 3*time.Second
	step("health gauge unhealthy after %.3fs (healthy=%v)", after.Seconds(), healthy)

	// Let in-flight attempts at the crash instant settle, then prove that
	// NEW requests are no longer dispatched to the killed replica: snapshot the
	// per-backend query counter, run a deterministic sequential read burst
	// through the proxy while the replica is still down, and re-read.
	time.Sleep(500 * time.Millisecond)
	c1, ok1 := queryCounterStable(metricsAddr, "replica", killed.Addr())

	burst := dialPGMust(proxyAddr)
	var burstErrs int64
	if burst != nil {
		for i := 0; i < 30; i++ {
			if _, err := burst.Query("SELECT 1", 5*time.Second); err != nil {
				burstErrs++
			}
		}
		burst.Close()
	} else {
		burstErrs = 30
	}
	kr.PostBurstErrors = burstErrs

	c2, ok2 := queryCounterStable(metricsAddr, "replica", killed.Addr())
	if counterOK && ok1 && ok2 {
		delta := int64(c2 - c1)
		if delta < 0 {
			delta = 0 // scrape/reset artifact guard
		}
		kr.QueriesToKilledAfter3 = delta
		kr.NoRoutingAfter3s = delta == 0 && burstErrs == 0
	} else {
		// Metrics instrument unavailable/unreadable: fall back to the
		// health-gate convergence plus the error-free burst.
		kr.QueriesToKilledAfter3 = -1
		kr.NoRoutingAfter3s = kr.ConvergedWithin3s && burstErrs == 0
	}
	step("post-convergence burst errors=%d; new dispatches to killed replica=%d (noRouting=%v)",
		burstErrs, kr.QueriesToKilledAfter3, kr.NoRoutingAfter3s)

	// Wait for the background flood to finish (bounded; self-terminates at 14s).
	select {
	case fo := <-floodCh:
		kr.Flood = fo.rep
	case <-time.After(30 * time.Second):
		step("WARNING: flood did not finish within 30s")
	}
	if kr.Flood != nil {
		step("flood done: queries=%d errors=%d p95=%.2f p99=%.2f",
			kr.Flood.Queries, kr.Flood.Errors, kr.Flood.P95MS, kr.Flood.P99MS)
	}

	pAfter := primary.Stats()
	kr.PrimaryReadDelta = pAfter.Read - pBefore.Read
	var survivorAfter int64
	for _, r := range replicas {
		if r == killed {
			continue
		}
		s := r.Stats()
		survivorAfter += s.Read
	}
	kr.SurvivorReadDelta = survivorAfter - survivorBefore
	kr.KilledReadAtEnd = killed.Stats().Read
	return kr
}

// dialPGMust dials a PG client and returns nil on failure (caller counts).
func dialPGMust(addr string) *pgClient {
	cl, err := dialPG(addr, 5*time.Second)
	if err != nil {
		return nil
	}
	return cl
}

// queryCounterStable reads a backend counter with retries so a transient
// scrape failure (or a busy metrics endpoint) cannot produce a bogus delta.
func queryCounterStable(metricsAddr, role, addr string) (float64, bool) {
	for i := 0; i < 6; i++ {
		if v, ok := queryCounter(metricsAddr, role, addr); ok {
			return v, true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return 0, false
}

func recoveryPhase(metricsAddr, proxyAddr string, revived *testpg.Server) recoveryResult {
	rr := recoveryResult{}
	fmt.Printf("[recovery %s] reviving %s\n", time.Now().Format("15:04:05.000"), revived.Addr())
	before := revived.Stats().Read

	if err := revived.Revive(); err != nil {
		fmt.Println("[recovery] revive failed:", err)
		rr.RecoveredWithin10s = false
		return rr
	}
	after, ok := waitBackendHealth(metricsAddr, "replica", revived.Addr(), 1, 10*time.Second)
	rr.RevivedHealthyAfterS = after.Seconds()
	rr.RecoveredWithin10s = ok && after <= 10*time.Second
	fmt.Printf("[recovery] gauge=1 after %.3fs (ok=%v)\n", after.Seconds(), ok)

	// Traffic should resume: a short read flood must land on the revived
	// replica.
	rep, _ := runReadFlood(proxyAddr, 50, 4*time.Second, 5*time.Second)
	_ = rep
	time.Sleep(300 * time.Millisecond)
	rr.ReplicaReadDelta = revived.Stats().Read - before
	rr.ReceivesTraffic = rr.ReplicaReadDelta > 0
	fmt.Printf("[recovery] resumed-read delta=%d receives=%v\n", rr.ReplicaReadDelta, rr.ReceivesTraffic)
	return rr
}

// pinningPhase verifies session-variable pinning and transaction pinning with
// a dedicated sequential client, using per-window mock counter deltas.
func pinningPhase(proxyAddr string, primary *testpg.Server, replicas []*testpg.Server) pinningResult {
	pr := pinningResult{}
	cl, err := dialPG(proxyAddr, 10*time.Second)
	if err != nil {
		fmt.Println("[pin] dial failed:", err)
		return pr
	}
	defer cl.Close()

	snap := func() map[string]testpg.Stats {
		m := map[string]testpg.Stats{primary.Name(): primary.Stats()}
		for _, r := range replicas {
			m[r.Name()] = r.Stats()
		}
		return m
	}
	readDelta := func(before, after map[string]testpg.Stats, field func(testpg.Stats) int64) (primaryDelta int64, replicaDelta int64) {
		pd := field(after[primary.Name()]) - field(before[primary.Name()])
		var rd int64
		for _, r := range replicas {
			rd += field(after[r.Name()]) - field(before[r.Name()])
		}
		return pd, rd
	}
	readField := func(s testpg.Stats) int64 { return s.Read }
	setField := func(s testpg.Stats) int64 { return s.Set }
	resetField := func(s testpg.Stats) int64 { return s.Reset }
	beginField := func(s testpg.Stats) int64 { return s.Begin }
	writeField := func(s testpg.Stats) int64 { return s.Write }
	commitField := func(s testpg.Stats) int64 { return s.Commit }
	_ = beginField
	_ = writeField
	_ = commitField

	// Snapshot primary connection sequences for same-conn diffing.
	seqBefore := primary.ConnectionSequences()

	// --- SET: session variable takes effect -> pinned to primary ---
	b0 := snap()
	if _, err := cl.Query("SET search_path TO app", 5*time.Second); err != nil {
		fmt.Println("[pin] SET error:", err)
	}
	b1 := snap()
	pSet, _ := readDelta(b0, b1, setField)
	pr.SetOnPrimary = pSet >= 1

	// 20 reads while variables are active: all must stay on primary.
	b2 := snap()
	for i := 0; i < 20; i++ {
		if _, err := cl.Query(fmt.Sprintf("SELECT %d", i), 5*time.Second); err != nil {
			fmt.Println("[pin] pinned SELECT error:", err)
		}
	}
	b3 := snap()
	pr.PinnedReadsOnPrimary, pr.PinnedReadsOnReplica = readDelta(b2, b3, readField)

	// --- RESET: variables no longer effective ---
	b4 := snap()
	if _, err := cl.Query("RESET search_path", 5*time.Second); err != nil {
		if _, err2 := cl.Query("RESET ALL", 5*time.Second); err2 != nil {
			fmt.Println("[pin] RESET error:", err, err2)
		}
	}
	b5 := snap()
	pReset, _ := readDelta(b4, b5, resetField)
	pr.ResetOnPrimary = pReset >= 1

	// 20 reads after RESET: must go to replicas again.
	b6 := snap()
	for i := 0; i < 20; i++ {
		if _, err := cl.Query(fmt.Sprintf("SELECT %d", 100+i), 5*time.Second); err != nil {
			fmt.Println("[pin] post-reset SELECT error:", err)
		}
	}
	b7 := snap()
	_, pr.AfterResetReadsOnReplica = readDelta(b6, b7, readField)

	// --- Transaction pinning: SELECT inside txn stays on primary ---
	b8 := snap()
	_, _ = cl.Query("BEGIN", 5*time.Second)
	_, _ = cl.Query("SELECT 1", 5*time.Second) // read inside transaction
	_, _ = cl.Query("INSERT INTO t (id) VALUES (1)", 5*time.Second)
	_, _ = cl.Query("COMMIT", 5*time.Second)
	_, _ = cl.Query("SELECT 1", 5*time.Second) // after commit -> replica
	b9 := snap()
	pd, rd := readDelta(b8, b9, readField)
	// Window contains two SELECTs: one in-txn (primary) and one post-commit
	// (replica). Primary read delta should be exactly 1 and replica exactly 1.
	pr.TxnReadOnPrimary = pd
	pr.PostCommitReadOnReplica = rd

	// --- Same-connection invariant via sequence diff ---
	seqAfter := primary.ConnectionSequences()
	pr.TxnSameConn = sequencesContainTxnTriple(seqBefore, seqAfter)

	// Brief yield so metrics settle.
	time.Sleep(200 * time.Millisecond)
	return pr
}

// sequencesContainTxnTriple checks that some primary connection's appended
// event sequence contains the contiguous transaction pattern
// begin -> read -> write -> commit produced by the pinning client. It also
// verifies that no connection sequence has an unclosed transaction depth.
func sequencesContainTxnTriple(before, after map[uint64][]string) bool {
	foundTriple := false
	for id, afterSeq := range after {
		beforeLen := len(before[id])
		appended := afterSeq[beforeLen:]
		for i := 0; i+3 < len(appended); i++ {
			if appended[i] == testpg.KindBegin &&
				appended[i+1] == testpg.KindRead &&
				appended[i+2] == testpg.KindWrite &&
				appended[i+3] == testpg.KindCommit {
				foundTriple = true
			}
		}
		// Every begin on this connection must be closed by commit/rollback
		// within the recorded sequence (proxy pins txn to one conn and only
		// returns it after the terminator).
		depth := 0
		for _, k := range afterSeq {
			switch k {
			case testpg.KindBegin:
				depth++
			case testpg.KindCommit, testpg.KindRollback:
				if depth > 0 {
					depth--
				}
			}
		}
		if depth != 0 {
			return false
		}
	}
	return foundTriple
}
