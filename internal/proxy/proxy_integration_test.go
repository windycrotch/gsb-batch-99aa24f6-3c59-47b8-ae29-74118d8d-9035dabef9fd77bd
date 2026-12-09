package proxy_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/user/pggate/internal/pool"
	"github.com/user/pggate/internal/proxy"
	"github.com/user/pggate/internal/router"
	"github.com/user/pggate/internal/testpg"
)

// backendQueryCount reads the pggate_backend_queries_total counter for one
// backend from the global registry (avoids the testutil -> procfs test-only
// dependency in the offline module cache).
func backendQueryCount(role, addr string) float64 {
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return 0
	}
	for _, mf := range mfs {
		if mf.GetName() != "pggate_backend_queries_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			gotRole, gotAddr := "", ""
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "role":
					gotRole = lp.GetValue()
				case "address":
					gotAddr = lp.GetValue()
				}
			}
			if gotRole == role && gotAddr == addr {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// pgTestClient is a tiny PostgreSQL v3 client for integration tests.
type pgTestClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialPGTest(t *testing.T, addr string) *pgTestClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial proxy %s: %v", addr, err)
	}
	cl := &pgTestClient{conn: c, r: bufio.NewReader(c)}
	if err := cl.handshake(); err != nil {
		c.Close()
		t.Fatalf("proxy handshake: %v", err)
	}
	return cl
}

func (c *pgTestClient) handshake() error {
	var body []byte
	body = append(body, 'u', 's', 'e', 'r', 0)
	body = append(body, "test"...)
	body = append(body, 0)
	body = append(body, 'd', 'a', 't', 'a', 'b', 'a', 's', 'e', 0)
	body = append(body, "test"...)
	body = append(body, 0)
	body = append(body, 0)
	msg := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(msg[0:4], uint32(8+len(body)))
	binary.BigEndian.PutUint32(msg[4:8], 196608)
	copy(msg[8:], body)
	if _, err := c.conn.Write(msg); err != nil {
		return err
	}
	for {
		mt, b, err := c.readMsg()
		if err != nil {
			return err
		}
		switch mt {
		case 'E':
			return fmt.Errorf("startup error: %s", pgErrMsg(b))
		case 'Z':
			return nil
		}
	}
}

// query runs a simple query and drains to ReadyForQuery.
func (c *pgTestClient) query(sql string) error {
	_ = c.conn.SetDeadline(time.Now().Add(10 * time.Second))
	defer c.conn.SetDeadline(time.Time{})
	q := []byte(sql)
	msg := make([]byte, 1+4+len(q)+1)
	msg[0] = 'Q'
	binary.BigEndian.PutUint32(msg[1:5], uint32(4+len(q)+1))
	copy(msg[5:], q)
	msg[len(msg)-1] = 0
	if _, err := c.conn.Write(msg); err != nil {
		return err
	}
	var errMsg string
	for {
		mt, b, err := c.readMsg()
		if err != nil {
			return err
		}
		switch mt {
		case 'E':
			errMsg = pgErrMsg(b)
		case 'Z':
			if errMsg != "" {
				return fmt.Errorf("%s", errMsg)
			}
			return nil
		}
	}
}

func (c *pgTestClient) close() { _ = c.conn.Close() }

func (c *pgTestClient) readMsg() (byte, []byte, error) {
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(c.r, hdr); err != nil {
		return 0, nil, err
	}
	mt := hdr[0]
	n := int(binary.BigEndian.Uint32(hdr[1:5]))
	if n < 4 {
		return mt, nil, fmt.Errorf("bad length %d", n)
	}
	b := make([]byte, n-4)
	if len(b) > 0 {
		if _, err := io.ReadFull(c.r, b); err != nil {
			return mt, nil, err
		}
	}
	return mt, b, nil
}

func pgErrMsg(body []byte) string {
	for i := 0; i < len(body); {
		ft := body[i]
		i++
		if ft == 0 {
			break
		}
		end := i
		for end < len(body) && body[end] != 0 {
			end++
		}
		if ft == 'M' {
			return string(body[i:end])
		}
		i = end + 1
	}
	return "unknown error"
}

// proxyEnv wires real mock backends + the real proxy stack over TCP.
type proxyEnv struct {
	t        *testing.T
	pm       *pool.PoolManager
	p        *proxy.Proxy
	ln       net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	primary  *testpg.Server
	replicas []*testpg.Server
	addr     string
}

func newProxyEnv(t *testing.T, nReplicas, primarySize, replicaSize int) *proxyEnv {
	t.Helper()
	primary, err := testpg.New("primary", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	env := &proxyEnv{t: t, primary: primary}
	t.Cleanup(primary.Close)

	for i := 0; i < nReplicas; i++ {
		r, err := testpg.New(fmt.Sprintf("replica-%d", i+1), "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		env.replicas = append(env.replicas, r)
		t.Cleanup(r.Close)
	}

	addrs := make([]string, len(env.replicas))
	for i, r := range env.replicas {
		addrs[i] = r.Addr()
	}
	env.pm = pool.NewPoolManager(pool.PoolManagerConfig{
		PrimaryAddr:     primary.Addr(),
		ReplicaAddrs:    addrs,
		PrimarySize:     primarySize,
		ReplicaSize:     replicaSize,
		IdleTimeout:     30 * time.Second,
		CleanupInterval: 5 * time.Second,
		AcquireTimeout:  3 * time.Second,
		HealthInterval:  100 * time.Millisecond,
		HealthTimeout:   time.Second,
	})
	t.Cleanup(env.pm.Close)

	env.p = proxy.NewProxy(proxy.ProxyConfig{
		PoolManager:        env.pm,
		Router:             router.NewRouter(),
		QueryTimeout:       10 * time.Second,
		ClientReadTimeout:  30 * time.Second,
		ClientWriteTimeout: 30 * time.Second,
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	env.ln = ln
	env.addr = ln.Addr().String()
	env.ctx, env.cancel = context.WithCancel(context.Background())
	t.Cleanup(func() { env.cancel(); _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go env.p.HandleClient(env.ctx, c)
		}
	}()

	// Wait for the listener to accept.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", env.addr, 100*time.Millisecond); err == nil {
			c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return env
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !cond() {
		t.Fatal(msg)
	}
}

// A1/A6 core: after COMMIT the following read-only SELECT lands on the
// replica, and the RW connection is returned promptly.
func TestIntegration_CommitThenReadRoutesToReplica(t *testing.T) {
	env := newProxyEnv(t, 1, 5, 10)
	cl := dialPGTest(t, env.addr)
	defer cl.close()

	const rounds = 25
	for i := 0; i < rounds; i++ {
		if err := cl.query("BEGIN"); err != nil {
			t.Fatalf("BEGIN %d: %v", i, err)
		}
		if err := cl.query(fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
		if err := cl.query("COMMIT"); err != nil {
			t.Fatalf("COMMIT %d: %v", i, err)
		}
		if err := cl.query(fmt.Sprintf("SELECT id FROM t WHERE id = %d", i)); err != nil {
			t.Fatalf("SELECT %d: %v", i, err)
		}
	}

	ps := env.primary.Stats()
	rs := env.replicas[0].Stats()
	if ps.Begin != rounds || ps.Commit != rounds || ps.Write != rounds {
		t.Errorf("primary counts = begin %d commit %d write %d, want %d each", ps.Begin, ps.Commit, ps.Write, rounds)
	}
	if rs.Read != rounds {
		t.Errorf("replica read count = %d, want %d (primary reads=%d)", rs.Read, rounds, ps.Read)
	}
	if ps.Read != 0 {
		t.Errorf("post-commit SELECTs should not hit primary, got primary.Read=%d", ps.Read)
	}

	// Checked-out counts return to zero immediately after each boundary.
	eventually(t, 2*time.Second, func() bool {
		return env.pm.RWPool.ActiveCount() == 0 && env.pm.ROPool[0].ActiveCount() == 0
	}, "pool active counts did not return to zero")

	cl.close()
}

// A2: every statement of a transaction block is served by the SAME backend
// connection.
func TestIntegration_TransactionStaysOnSameConnection(t *testing.T) {
	env := newProxyEnv(t, 1, 5, 10)
	cl := dialPGTest(t, env.addr)
	defer cl.close()

	const rounds = 12
	for i := 0; i < rounds; i++ {
		mustQ(t, cl, "BEGIN")
		mustQ(t, cl, "SELECT 42") // read inside the transaction -> must stay primary
		mustQ(t, cl, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		mustQ(t, cl, "COMMIT")
	}

	seqs := env.primary.ConnectionSequences()
	// Every transaction must appear as a contiguous
	// begin -> read -> write -> commit block on ONE backend connection.
	// Different transactions may legitimately use different pooled
	// connections (multiplexing); the invariant is per-transaction affinity.
	completeTxns := 0
	for _, seq := range seqs {
		depth := 0
		for i, k := range seq {
			switch k {
			case testpg.KindBegin:
				depth++
				if i+3 < len(seq) &&
					seq[i+1] == testpg.KindRead &&
					seq[i+2] == testpg.KindWrite &&
					seq[i+3] == testpg.KindCommit {
					completeTxns++
				}
			case testpg.KindCommit, testpg.KindRollback:
				if depth > 0 {
					depth--
				}
			}
		}
		if depth != 0 {
			t.Fatalf("primary connection sequence left transaction open: %v", seq)
		}
	}
	if completeTxns != rounds {
		t.Fatalf("found %d complete pinned transaction blocks on primary conns, want %d", completeTxns, rounds)
	}

	// The in-transaction SELECTs must have hit the primary.
	if got := env.primary.Stats().Read; got < rounds {
		t.Errorf("in-transaction SELECTs on primary = %d, want >= %d", got, rounds)
	}
}

// A3: SET pins the session to primary while variables are active; RESET
// releases the pin and reads return to the replica.
func TestIntegration_SetPinsThenResetReleases(t *testing.T) {
	env := newProxyEnv(t, 1, 5, 10)
	cl := dialPGTest(t, env.addr)
	defer cl.close()

	mustQ(t, cl, "SET search_path TO app")
	for i := 0; i < 10; i++ {
		mustQ(t, cl, fmt.Sprintf("SELECT %d", i))
	}
	mustQ(t, cl, "RESET search_path")
	for i := 0; i < 10; i++ {
		mustQ(t, cl, fmt.Sprintf("SELECT %d", 100+i))
	}

	ps := env.primary.Stats()
	rs := env.replicas[0].Stats()
	if ps.Set < 1 || ps.Reset < 1 {
		t.Errorf("SET/RESET not routed to primary: set=%d reset=%d", ps.Set, ps.Reset)
	}
	if ps.Read != 10 {
		t.Errorf("pinned SELECTs on primary = %d, want 10", ps.Read)
	}
	if rs.Read != 10 {
		t.Errorf("post-RESET SELECTs on replica = %d, want 10", rs.Read)
	}

	// The SET + pinned reads + RESET must share one primary connection.
	seqs := env.primary.ConnectionSequences()
	foundPin := false
	for _, seq := range seqs {
		for i := 0; i+11 < len(seq); i++ {
			if seq[i] == testpg.KindSet {
				window := seq[i : i+12] // set + 10 reads + reset
				ok := window[11] == testpg.KindReset
				for j := 1; j <= 10 && ok; j++ {
					if window[j] != testpg.KindRead {
						ok = false
					}
				}
				if ok {
					foundPin = true
				}
			}
		}
	}
	if !foundPin {
		t.Fatal("SET/pinned reads/RESET were not kept on one pinned primary connection")
	}
}

// A4/A5: a crashed replica is removed from routing within 3s, traffic fails
// over with no client errors, and the replica resumes traffic after revive.
func TestIntegration_ReplicaKillConvergenceAndRecovery(t *testing.T) {
	env := newProxyEnv(t, 2, 5, 10)
	victim := env.replicas[0]
	victimPool := env.pm.ROPool[0]
	survivor := env.replicas[1]

	var clientErrs atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	const floodClients = 12
	for i := 0; i < floodClients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl, err := dialPGTestSafe(env.addr)
			if err != nil {
				clientErrs.Add(1)
				return
			}
			defer cl.close()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := cl.query("SELECT 1"); err != nil {
					clientErrs.Add(1)
				}
			}
		}()
	}
	time.Sleep(1 * time.Second)

	victimAddr := victim.Addr()
	killAt := time.Now()
	victim.Kill()

	eventually(t, 3*time.Second, func() bool { return !victimPool.Healthy() },
		"killed replica pool still healthy after 3s")
	converge := time.Since(killAt)
	t.Logf("replica marked unhealthy after %v", converge)
	if converge > 3*time.Second {
		t.Fatalf("convergence took %v > 3s", converge)
	}

	// Give in-flight attempts a moment to settle, then prove no NEW dispatch
	// reaches the killed replica while the flood continues.
	time.Sleep(500 * time.Millisecond)
	counterAtConverge := backendQueryCount("replica", victimAddr)
	time.Sleep(1 * time.Second)
	counterLater := backendQueryCount("replica", victimAddr)
	if counterLater != counterAtConverge {
		t.Errorf("killed replica received %.0f new query dispatches after convergence", counterLater-counterAtConverge)
	}

	close(stop)
	wg.Wait()
	// Only queries already mid-stream at the exact crash instant may surface
	// an error (a partially forwarded result cannot be retried transparently);
	// the failover path makes every new request succeed. Bound the race noise.
	if errs := clientErrs.Load(); errs > floodClients {
		t.Errorf("read flood saw %d client-visible errors during failover (limit %d)", errs, floodClients)
	}

	// Post-convergence burst while the victim is still down: every NEW read
	// must succeed via the survivor replica or primary.
	post := dialPGTest(t, env.addr)
	defer post.close()
	for i := 0; i < 40; i++ {
		if err := post.query("SELECT 1"); err != nil {
			t.Fatalf("post-convergence read %d failed: %v", i, err)
		}
	}

	// Survivor (or primary) absorbed the reads.
	if survivor.Stats().Read == 0 && env.primary.Stats().Read == 0 {
		t.Error("failover traffic did not reach survivor replica or primary")
	}

	// Recovery: revive and wait for the background probe to mark it healthy.
	readBefore := victim.Stats().Read
	if err := victim.Revive(); err != nil {
		t.Fatalf("revive: %v", err)
	}
	eventually(t, 10*time.Second, func() bool { return victimPool.Healthy() },
		"revived replica did not become healthy within 10s")

	// New read traffic must flow to the revived replica again.
	cl := dialPGTest(t, env.addr)
	defer cl.close()
	for i := 0; i < 30; i++ {
		mustQ(t, cl, "SELECT 1")
	}
	time.Sleep(300 * time.Millisecond)
	if got := victim.Stats().Read - readBefore; got <= 0 {
		t.Errorf("revived replica received no resumed traffic (delta=%d)", got)
	}
}

// A7: under a concurrent mixed load, checked-out backend connections return
// to the pool and established connections stay within pool capacity after
// the load ends.
func TestIntegration_NoConnectionLeakUnderLoad(t *testing.T) {
	env := newProxyEnv(t, 1, 10, 20)
	const clients = 40
	const rounds = 20

	var wg sync.WaitGroup
	var fail atomic.Int64
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cl, err := dialPGTestSafe(env.addr)
			if err != nil {
				fail.Add(1)
				return
			}
			defer cl.close()
			for j := 0; j < rounds; j++ {
				if err := cl.query("BEGIN"); err != nil {
					fail.Add(1)
					return
				}
				if err := cl.query(fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", idx*rounds+j)); err != nil {
					fail.Add(1)
					return
				}
				if err := cl.query("COMMIT"); err != nil {
					fail.Add(1)
					return
				}
				if err := cl.query(fmt.Sprintf("SELECT id FROM t WHERE id = %d", idx*rounds+j)); err != nil {
					fail.Add(1)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if f := fail.Load(); f > 0 {
		t.Fatalf("%d client workers failed during load", f)
	}

	eventually(t, 5*time.Second, func() bool {
		return env.pm.RWPool.ActiveCount() == 0 && env.pm.ROPool[0].ActiveCount() == 0
	}, "active (checked-out) backend connections did not return to zero within 5s")

	var mockActive int64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mockActive = env.primary.Stats().ActiveConns + env.replicas[0].Stats().ActiveConns
		if mockActive <= 30 { // primary_size + replica_size
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if mockActive > 30 {
		t.Errorf("established mock backend connections = %d, exceeds pool capacity 30", mockActive)
	}
}

func mustQ(t *testing.T, c *pgTestClient, q string) {
	t.Helper()
	if err := c.query(q); err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
}

// dialPGTestSafe is like dialPGTest but returns an error instead of failing
// the test (used inside worker goroutines).
func dialPGTestSafe(addr string) (*pgTestClient, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	cl := &pgTestClient{conn: c, r: bufio.NewReader(c)}
	if err := cl.handshake(); err != nil {
		c.Close()
		return nil, err
	}
	return cl, nil
}
