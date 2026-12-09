package test

/**
 * drain_test.go - integration tests for graceful backend draining
 * and connection stats accounting
 */

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/server/tcp"
	"github.com/yyyar/gobetween/stats"
)

/* ---------- helpers ---------- */

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

/* startEchoBackend starts a tcp echo server, returns its address */
func startEchoBackend(t *testing.T) (string, func()) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				io.Copy(c, c)
				c.Close()
			}(conn)
		}
	}()

	return l.Addr().String(), func() { l.Close() }
}

/* discoveryServer serves mutable json discovery response */
type discoveryServer struct {
	backends atomic.Value // []string of "host:port"
	server   *httptest.Server
}

func newDiscoveryServer(backends []string) *discoveryServer {
	d := &discoveryServer{}
	d.backends.Store(backends)
	d.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		list := d.backends.Load().([]string)
		out := "["
		for i, b := range list {
			host, port, err := net.SplitHostPort(b)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if i > 0 {
				out += ","
			}
			out += fmt.Sprintf(`{"host":"%s","port":"%s"}`, host, port)
		}
		out += "]"
		w.Write([]byte(out))
	}))
	return d
}

func (d *discoveryServer) Set(backends []string) {
	d.backends.Store(backends)
}

func (d *discoveryServer) Close() {
	d.server.Close()
}

func strptr(s string) *string { return &s }

func makeServerConfig(bind, discoveryEndpoint, drainTimeout string) config.Server {
	maxConnections := 0
	return config.Server{
		Bind:     bind,
		Protocol: "tcp",
		Balance:  "weight",
		ConnectionOptions: config.ConnectionOptions{
			MaxConnections:           &maxConnections,
			ClientIdleTimeout:        strptr("0"),
			BackendIdleTimeout:       strptr("0"),
			BackendConnectionTimeout: strptr("0"),
			DrainTimeout:             strptr(drainTimeout),
		},
		Discovery: &config.DiscoveryConfig{
			Kind:          "json",
			Failpolicy:    "keeplast",
			Interval:      "300ms",
			Timeout:       "2s",
			JsonDiscoveryConfig: &config.JsonDiscoveryConfig{
				JsonEndpoint: discoveryEndpoint,
			},
		},
		Healthcheck: &config.HealthcheckConfig{
			Kind:     "none",
			Interval: "0",
			Timeout:  "0",
		},
	}
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, desc)
}

func getStats(name string) stats.Stats {
	s, _ := stats.GetStats(name).(stats.Stats)
	return s
}

/* echoRoundTrip writes data and expects it echoed back */
func echoRoundTrip(conn net.Conn, data []byte) error {
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := conn.Write(data); err != nil {
		return err
	}
	buf := make([]byte, len(data))
	_, err := io.ReadFull(conn, buf)
	if err != nil {
		return err
	}
	if string(buf) != string(data) {
		return fmt.Errorf("unexpected echo: %q", buf)
	}
	return nil
}

/* ---------- tests ---------- */

/**
 * Backend removed from discovery:
 * - no new connections are proxied to it (fast reject when none left)
 * - established connection keeps working until drain timeout
 * - after drain timeout connection is force-closed
 * - stats: active counts draining connection, zeroes and backend
 *   disappears after drain; total stays cumulative
 */
func TestBackendDrain(t *testing.T) {

	backendAddr, stopBackend := startEchoBackend(t)
	defer stopBackend()

	discovery := newDiscoveryServer([]string{backendAddr})
	defer discovery.Close()

	name := "test-drain"
	cfg := makeServerConfig(freeAddr(t), discovery.server.URL, "1s")

	server, err := tcp.New(name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()

	// wait for backend to be discovered
	waitFor(t, 5*time.Second, "backend discovered", func() bool {
		return len(getStats(name).Backends) == 1
	})

	// connect a client and check echo
	connA, err := net.Dial("tcp", cfg.Bind)
	if err != nil {
		t.Fatal(err)
	}
	defer connA.Close()

	if err := echoRoundTrip(connA, []byte("hello")); err != nil {
		t.Fatal("initial echo failed:", err)
	}

	waitFor(t, 5*time.Second, "active=1 total=1", func() bool {
		s := getStats(name)
		return s.ActiveConnections == 1 && s.TotalConnections == 1
	})

	// remove backend from discovery
	discovery.Set([]string{})

	// backend should become draining, connection should stay alive
	waitFor(t, 5*time.Second, "backend draining", func() bool {
		s := getStats(name)
		return len(s.Backends) == 1 && s.Backends[0].Stats.Draining
	})

	if err := echoRoundTrip(connA, []byte("still-alive")); err != nil {
		t.Fatal("connection to draining backend should keep working:", err)
	}

	// draining backend still counts as active
	if s := getStats(name); s.ActiveConnections != 1 {
		t.Fatal("draining backend should still count as active, got", s.ActiveConnections)
	}

	// new connections should be rejected fast (no backends available)
	connB, err := net.Dial("tcp", cfg.Bind)
	if err != nil {
		t.Fatal(err)
	}
	connB.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := connB.Write([]byte("x")); err == nil {
		one := make([]byte, 1)
		if _, err := connB.Read(one); err == nil {
			t.Fatal("new connection should be rejected when no backends available")
		}
	}
	connB.Close()

	// after drain timeout, connection is force-closed and stats converge
	waitFor(t, 10*time.Second, "backend drained and removed", func() bool {
		s := getStats(name)
		return len(s.Backends) == 0 && s.ActiveConnections == 0
	})

	// connection A should be closed by now
	connA.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := connA.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection should be force-closed after drain timeout")
	}

	// total connections is cumulative and must not decrease
	if s := getStats(name); s.TotalConnections != 1 {
		t.Fatal("total connections should stay 1, got", s.TotalConnections)
	}
}

/**
 * Deleting (stopping) the whole server:
 * - Stop() returns fast (drain happens in background)
 * - established connections keep working during drain
 * - connections are force-closed after drain timeout
 * - stats handler is removed after shutdown completes
 */
func TestServerStopDrainsConnections(t *testing.T) {

	backendAddr, stopBackend := startEchoBackend(t)
	defer stopBackend()

	discovery := newDiscoveryServer([]string{backendAddr})
	defer discovery.Close()

	name := "test-stop-drain"
	cfg := makeServerConfig(freeAddr(t), discovery.server.URL, "1s")

	server, err := tcp.New(name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, "backend discovered", func() bool {
		return len(getStats(name).Backends) == 1
	})

	conn, err := net.Dial("tcp", cfg.Bind)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := echoRoundTrip(conn, []byte("ping")); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, "active=1", func() bool {
		return getStats(name).ActiveConnections == 1
	})

	// Stop must return quickly, drain happens in background
	start := time.Now()
	server.Stop()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatal("Stop() blocked for", elapsed)
	}

	// connection still alive while draining
	if err := echoRoundTrip(conn, []byte("draining")); err != nil {
		t.Fatal("connection should survive during server drain:", err)
	}

	// new connections rejected fast (listener closed)
	if _, err := net.DialTimeout("tcp", cfg.Bind, 500*time.Millisecond); err == nil {
		t.Fatal("new connections should be rejected after server stop")
	}

	// after drain timeout, connection is force-closed
	waitFor(t, 10*time.Second, "connection force-closed after drain", func() bool {
		conn.SetDeadline(time.Now().Add(200*time.Millisecond))
		_, err := conn.Read(make([]byte, 1))
		if err == nil {
			return false
		}
		if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
			return false
		}
		return true
	})

	// stats handler is eventually removed
	waitFor(t, 10*time.Second, "stats handler removed", func() bool {
		return stats.GetStats(name) == nil
	})
}

/**
 * Stats convergence with multiple concurrent connections:
 * active connections always equal real alive proxied connections,
 * and stats converge shortly after drain ends.
 */
func TestStatsConvergence(t *testing.T) {

	backendAddr, stopBackend := startEchoBackend(t)
	defer stopBackend()

	discovery := newDiscoveryServer([]string{backendAddr})
	defer discovery.Close()

	name := "test-convergence"
	cfg := makeServerConfig(freeAddr(t), discovery.server.URL, "1s")

	server, err := tcp.New(name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()

	waitFor(t, 5*time.Second, "backend discovered", func() bool {
		return len(getStats(name).Backends) == 1
	})

	const clients = 20
	conns := make([]net.Conn, 0, clients)
	for i := 0; i < clients; i++ {
		c, err := net.Dial("tcp", cfg.Bind)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if err := echoRoundTrip(c, []byte("x")); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}

	waitFor(t, 5*time.Second, "active=20 total=20", func() bool {
		s := getStats(name)
		return s.ActiveConnections == clients && s.TotalConnections == clients
	})

	// close half of the clients, active count must follow
	for i := 0; i < clients/2; i++ {
		conns[i].Close()
	}

	waitFor(t, 5*time.Second, "active=10 after closing half", func() bool {
		s := getStats(name)
		return s.ActiveConnections == clients/2 && s.TotalConnections == clients
	})

	// remove the backend, remaining connections drain
	discovery.Set([]string{})

	waitFor(t, 10*time.Second, "stats converge to zero after drain", func() bool {
		s := getStats(name)
		return s.ActiveConnections == 0 && len(s.Backends) == 0
	})

	// total never decreases
	if s := getStats(name); s.TotalConnections != clients {
		t.Fatal("total connections should stay", clients, "got", s.TotalConnections)
	}
}
