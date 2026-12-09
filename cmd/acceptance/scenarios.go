package main

import (
	"fmt"
	"os"
	"sync"
	"time"
)

// burstVisitors fires n concurrent HTTP visitors at the relay and returns
// their results in request-index order.
func burstVisitors(rp *relayProcess, sub, idPrefix string, n int) []visitorResult {
	results := make([]visitorResult, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		id := fmt.Sprintf("%s-%03d", idPrefix, i)
		go func() {
			defer wg.Done()
			results[i] = visitorGet(rp.publicPort, sub+".localhost", "/"+id, id, 15*time.Second)
		}()
	}
	wg.Wait()
	return results
}

// assertBurst checks every visitor succeeded with its echoed id body.
func assertBurst(rep *reporter, label string, results []visitorResult) (ok int) {
	for _, res := range results {
		if res.err != nil {
			rep.Check(false, "%s: visitor %s error: %v", label, res.id, res.err)
			continue
		}
		if res.status != 200 {
			rep.Check(false, "%s: visitor %s status=%d", label, res.id, res.status)
			continue
		}
		if res.body != res.id {
			rep.Check(false, "%s: visitor %s got body %q (cross-session/cross-channel mix-up)", label, res.id, res.body)
			continue
		}
		ok++
	}
	rep.Check(ok == len(results), "%s: %d/%d visitors returned 200 with correct echoed body", label, ok, len(results))
	return ok
}

// waitUnroutable polls the public plane until the subdomain answers 502
// (routing removed). Returns true on success.
func waitUnroutable(rp *relayProcess, sub string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		res := visitorGet(rp.publicPort, sub+".localhost", "/probe", "probe", 2*time.Second)
		if res.err == nil && res.status == 502 {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func dumpLogOnFailure(rep *reporter, before int, rp *relayProcess) {
	if rep.FailureCount() > before {
		rp.dumpLog(os.Stdout, 8000)
	}
}

// ---------------------------------------------------------------------------
// functional: active disconnect + fast same-subdomain reconnect
// ---------------------------------------------------------------------------

func runFunctional(bin string, quota int, rep *reporter) {
	rep.Section("functional: active disconnect / reconnect convergence")
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "3s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	defer func() { _ = rp.Kill() }()
	rep.Log("relay log: %s", rp.logPath)

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "func-demo"
	const cycles = 5
	recoveries := 0

	for c := 0; c < cycles; c++ {
		label := fmt.Sprintf("cycle%d", c)

		t, err := startMockTenant(rp.controlAddr(), sub, quota, 500*time.Millisecond, backend)
		if err != nil {
			rep.Failf("%s: register tenant: %v", label, err)
			return
		}
		if !waitParked(t, quota, 3*time.Second, rep, label+" initial pool") {
			t.close()
			return
		}

		// Healthy traffic before the disconnect.
		pre := burstVisitors(rp, sub, fmt.Sprintf("f%da", c), 10)
		assertBurst(rep, label+" pre-disconnect", pre)

		// Let replacement data channels settle back to a full parked pool.
		if !waitParked(t, quota, 3*time.Second, rep, label+" settled pool") {
			t.close()
			return
		}

		closeAt := time.Now()
		t.closeControl()

		// The subdomain must immediately be unroutable (502, not 504).
		unrouteOK := waitUnroutable(rp, sub, 1*time.Second)
		rep.Check(unrouteOK, "%s: subdomain unroutable (502) within 1s of control close (elapsed %v)",
			label, time.Since(closeAt))

		// Every queued data channel must be closed by the relay.
		closedOK := waitAtomicGauge(&t.idleClosed, int64(quota), 3*time.Second)
		rep.Check(closedOK, "%s: all %d queued data channels closed after disconnect (observed %d)",
			label, quota, t.idleClosed.Load())

		t.close()

		// Reconnect within 2s with the same subdomain and regain full quota.
		reconStart := time.Now()
		t2, err := startMockTenant(rp.controlAddr(), sub, quota, 500*time.Millisecond, backend)
		if err != nil {
			rep.Failf("%s: reconnect registration: %v", label, err)
			return
		}
		poolOK := waitParked(t2, quota, 2*time.Second, rep, label+" reconnect pool")
		reconLat := time.Since(reconStart)
		rep.Check(poolOK && reconLat <= 2*time.Second,
			"%s: reconnect regained full quota %d in %v (budget 2s)", label, quota, reconLat)

		if poolOK {
			post := burstVisitors(rp, sub, fmt.Sprintf("f%db", c), 10)
			assertBurst(rep, label+" post-reconnect", post)
			recoveries++
		}

		t2.close()
		if !waitUnroutable(rp, sub, 2*time.Second) {
			rep.Check(false, "%s: new generation left a routable zombie after teardown", label)
		}
	}

	rep.Check(recoveries == cycles, "functional recovery success %d/%d cycles", recoveries, cycles)
	dumpLogOnFailure(rep, before, rp)
}

// ---------------------------------------------------------------------------
// heartbeat: idle timeout takes the same convergence path
// ---------------------------------------------------------------------------

func runHeartbeat(bin string, quota int, rep *reporter) {
	rep.Section("heartbeat: silent (sleep) control connection timeout")
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "1s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	defer func() { _ = rp.Kill() }()
	rep.Log("relay log: %s (control-timeout=1s)", rp.logPath)

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "hb-demo"

	// Heartbeat interval 0 => the client goes completely silent after
	// registration, reproducing a laptop that slept (no FIN, no PING).
	t, err := startMockTenant(rp.controlAddr(), sub, quota, 0, backend)
	if err != nil {
		rep.Failf("register silent tenant: %v", err)
		return
	}
	if !waitParked(t, quota, 3*time.Second, rep, "silent tenant pool") {
		t.close()
		return
	}

	pre := burstVisitors(rp, sub, "hb-pre", 10)
	assertBurst(rep, "heartbeat pre-silence", pre)
	if !waitParked(t, quota, 3*time.Second, rep, "silent tenant settled pool") {
		t.close()
		return
	}

	silenceAt := time.Now()

	// Wait for the idle deadline (1s) plus convergence; the public plane must
	// stop routing and the queued channels must close via the SAME path as
	// active disconnect.
	unrouteOK := waitUnroutable(rp, sub, 4*time.Second)
	detectLat := time.Since(silenceAt)
	rep.Check(unrouteOK, "heartbeat timeout removed subdomain from routing (detected after %v)", detectLat)
	rep.Check(detectLat < 4*time.Second, "heartbeat convergence completed within 4s (timeout=1s)")

	closedOK := waitAtomicGauge(&t.idleClosed, int64(quota), 4*time.Second)
	rep.Check(closedOK, "heartbeat convergence closed all %d queued channels (observed %d)",
		quota, t.idleClosed.Load())
	t.close()

	// Wake and reconnect within the 2s window with heartbeats resumed.
	reconStart := time.Now()
	t2, err := startMockTenant(rp.controlAddr(), sub, quota, 200*time.Millisecond, backend)
	if err != nil {
		rep.Failf("post-heartbeat reconnect: %v", err)
		return
	}
	poolOK := waitParked(t2, quota, 2*time.Second, rep, "heartbeat recovery pool")
	reconLat := time.Since(reconStart)
	rep.Check(poolOK && reconLat <= 2*time.Second,
		"post-timeout reconnect regained quota %d in %v (<2s)", quota, reconLat)

	if poolOK {
		post := burstVisitors(rp, sub, "hb-post", 20)
		assertBurst(rep, "heartbeat recovered traffic", post)
	}

	t2.close()
	_ = waitUnroutable(rp, sub, 2*time.Second)
	dumpLogOnFailure(rep, before, rp)
}

// ---------------------------------------------------------------------------
// contention: 200 concurrent visitors, quota 10, latency budgets
// ---------------------------------------------------------------------------

func runContention(bin string, visitors, quota int, rep *reporter) {
	rep.Section(fmt.Sprintf("contention: %d concurrent visitors / quota %d", visitors, quota))
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "10s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	defer func() { _ = rp.Kill() }()
	rep.Log("relay log: %s", rp.logPath)

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "load-demo"
	t, err := startMockTenant(rp.controlAddr(), sub, quota, time.Second, backend)
	if err != nil {
		rep.Failf("register load tenant: %v", err)
		return
	}
	defer t.close()
	if !waitParked(t, quota, 5*time.Second, rep, "load tenant pool") {
		return
	}

	// Warmup so connection pools / caches are warm.
	warm := burstVisitors(rp, sub, "warm", 20)
	assertBurst(rep, "warmup", warm)
	if !waitParked(t, quota, 5*time.Second, rep, "load pool after warmup") {
		return
	}

	start := time.Now()
	results := burstVisitors(rp, sub, "req", visitors)
	wall := time.Since(start)

	lats := make([]time.Duration, 0, visitors)
	ok := 0
	for _, r := range results {
		if r.err == nil && r.status == 200 && r.body == r.id {
			ok++
			lats = append(lats, r.lat)
		} else if r.err != nil {
			rep.Check(false, "load visitor %s: %v", r.id, r.err)
		} else {
			rep.Check(false, "load visitor %s: status=%d body=%q", r.id, r.status, r.body)
		}
	}

	p50, p95, p99 := percentiles(lats)
	rep.Log("wave wall time=%v; successful=%d/%d; P50=%v P95=%v P99=%v; backend peak concurrency=%d (quota=%d)",
		wall, ok, visitors, p50, p95, p99, backend.maxFlight.Load(), quota)

	rep.Check(ok == visitors, "all %d concurrent visitors succeeded with unique correct bodies", visitors)
	rep.Check(p95 <= 200*time.Millisecond, "P95 end-to-end latency %v <= 200ms", p95)
	rep.Check(p99 <= 500*time.Millisecond, "P99 end-to-end latency %v <= 500ms", p99)
	rep.Check(backend.maxFlight.Load() <= int64(quota),
		"backend peak concurrency %d <= quota %d (no channel shared by two visitors)",
		backend.maxFlight.Load(), quota)
	rep.Check(t.handled.Load() >= int64(visitors), "mock tenant forwarded %d requests", t.handled.Load())

	dumpLogOnFailure(rep, before, rp)
}

// ---------------------------------------------------------------------------
// endurance: 50 register/disconnect/reconnect loops + memory + zombies
// ---------------------------------------------------------------------------

func runEndurance(bin string, rounds, quota int, rep *reporter) {
	rep.Section(fmt.Sprintf("endurance: %d register/disconnect/reconnect loops", rounds))
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "3s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	defer func() { _ = rp.Kill() }()
	rep.Log("relay pid=%d log=%s", rp.pid, rp.logPath)

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "endure-demo"
	var baselineRSS, finalRSS int64
	successRounds := 0
	reconnectLatMax := time.Duration(0)

	for round := 0; round < rounds; round++ {
		label := fmt.Sprintf("round%02d", round)

		reconStart := time.Now()
		t, err := startMockTenant(rp.controlAddr(), sub, quota, 500*time.Millisecond, backend)
		if err != nil {
			rep.Failf("%s: register: %v", label, err)
			return
		}
		poolOK := waitParked(t, quota, 3*time.Second, rep, label+" pool")
		reconLat := time.Since(reconStart)
		if reconLat > reconnectLatMax {
			reconnectLatMax = reconLat
		}

		if poolOK {
			res := burstVisitors(rp, sub, fmt.Sprintf("e%02d", round), 5)
			good := 0
			for _, r := range res {
				if r.err == nil && r.status == 200 && r.body == r.id {
					good++
				}
			}
			if good == 5 {
				successRounds++
			} else {
				rep.Check(false, "%s: only %d/5 traffic requests succeeded", label, good)
			}
		}

		if !waitParked(t, quota, 3*time.Second, rep, label+" settled") {
			t.close()
			return
		}

		t.closeControl()
		if !waitAtomicGauge(&t.idleClosed, int64(quota), 3*time.Second) {
			rep.Check(false, "%s: not all queued channels closed (observed %d)", label, t.idleClosed.Load())
		}
		if !waitUnroutable(rp, sub, 1*time.Second) {
			rep.Check(false, "%s: subdomain still routable after disconnect", label)
		}
		t.close()
		_ = waitUnroutable(rp, sub, 2*time.Second)

		// First-round resident-set baseline after the first full cycle.
		if round == 0 {
			time.Sleep(300 * time.Millisecond)
			baselineRSS = rp.sampleRSSKB(3, 100*time.Millisecond)
			rep.Log("first-round baseline resident RSS = %d KiB", baselineRSS)
		}
	}

	// Let deferred closes / GC / scavenging settle before the final sample.
	time.Sleep(1500 * time.Millisecond)
	finalRSS = rp.sampleRSSKB(5, 200*time.Millisecond)
	growthKB := finalRSS - baselineRSS
	rep.Log("after %d rounds: resident RSS max = %d KiB; growth vs baseline = %d KiB (max reconnect ready latency %v)",
		rounds, finalRSS, growthKB, reconnectLatMax)

	rep.Check(successRounds == rounds, "recovery success %d/%d rounds (100%% required)", successRounds, rounds)
	rep.Check(reconnectLatMax <= 2*time.Second, "max register+quota-ready latency %v <= 2s", reconnectLatMax)
	rep.Check(growthKB <= 8192, "resident memory growth %d KiB <= 8192 KiB (8 MiB)", growthKB)

	// No zombie subdomain may remain routable.
	zombie := waitUnroutable(rp, sub, 1500*time.Millisecond)
	rep.Check(zombie, "no zombie subdomain %q remains routable after %d loops", sub, rounds)

	dumpLogOnFailure(rep, before, rp)
}

// ---------------------------------------------------------------------------
// shutdown: termination signal closes listeners and in-flight connections
// ---------------------------------------------------------------------------

func runShutdown(bin string, quota int, rep *reporter) {
	rep.Section("shutdown: termination signal cleanup")
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "5s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	// Intentionally do NOT rp.Kill in a defer: signalGraceful owns exit.

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "shutdown-demo"
	t, err := startMockTenant(rp.controlAddr(), sub, quota, 500*time.Millisecond, backend)
	if err != nil {
		rep.Failf("register tenant: %v", err)
		_ = rp.Kill()
		return
	}
	if !waitParked(t, quota, 3*time.Second, rep, "shutdown tenant pool") {
		t.close()
		_ = rp.Kill()
		return
	}
	rep.Log("relay pid=%d with %d parked channels; sending graceful shutdown signal", rp.pid, quota)

	exitErr := rp.signalGraceful(8 * time.Second)
	rep.Check(exitErr == nil, "relay process exited cleanly after termination signal (wait err=%v)", exitErr)

	// Listeners must be closed: both ports refuse new connections.
	time.Sleep(200 * time.Millisecond)
	ctrlClosed := !portDialable(rp.controlPort)
	pubClosed := !portDialable(rp.publicPort)
	rep.Check(ctrlClosed, "control listener closed after shutdown")
	rep.Check(pubClosed, "public listener closed after shutdown")

	// Established client connections (parked data channels) must be cleaned
	// up: the mock workers observe closure.
	connsCleaned := waitAtomicGauge(&t.idleClosed, int64(quota), 3*time.Second)
	rep.Check(connsCleaned, "all %d in-flight/parked connections cleaned during shutdown (observed closures %d)",
		quota, t.idleClosed.Load())

	t.close()
	dumpLogOnFailure(rep, before, rp)
}
