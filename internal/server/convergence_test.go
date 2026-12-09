package server

// convergence_test.go verifies the tenant session convergence contract with
// real TCP listeners and real wire-protocol clients:
//
//   - active control disconnect removes routing immediately and closes every
//     queued (never leased) data channel;
//   - heartbeat/idle timeout takes the exact same convergence path;
//   - a same-subdomain reconnect within seconds gets a fresh full quota and
//     never reuses the previous generation's queued channels or secret;
//   - a data channel leased to an in-flight visitor stream is not closed by
//     retirement;
//   - 200 concurrent visitors over a quota-10 pool all succeed with no
//     channel double-use;
//   - Stop closes listeners and cleans up established connections.
//
// The longer 50-loop memory/RTT acceptance is driven by the standalone
// cmd/acceptance harness against the compiled relay binary.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// ---------------------------------------------------------------------------
// Test harness helpers
// ---------------------------------------------------------------------------

type convergenceHarness struct {
	t       *testing.T
	srv     *Server
	ctx     context.Context
	cancel  context.CancelFunc
	errCh   chan error
	stopOne sync.Once

	controlAddr string
	publicHost  string
	publicPort  int
}

func startConvergenceHarness(t *testing.T, mutate func(*Server)) *convergenceHarness {
	t.Helper()

	srv := NewServer("localhost", 0, 0)
	if mutate != nil {
		mutate(srv)
	}

	ctx, cancel := context.WithCancel(context.Background())
	h := &convergenceHarness{
		t:           t,
		srv:         srv,
		ctx:         ctx,
		cancel:      cancel,
		errCh:       make(chan error, 1),
		controlAddr: srv.ControlAddr(),
	}

	go func() { h.errCh <- srv.Start(ctx) }()

	select {
	case <-srv.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server readiness")
	}

	h.controlAddr = srv.ControlAddr()
	pubAddr := srv.PublicAddr()
	host, portStr, err := net.SplitHostPort(pubAddr)
	if err != nil {
		t.Fatalf("parse public addr %q: %v", pubAddr, err)
	}
	h.publicHost = host
	h.publicPort, err = strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse public port %q: %v", portStr, err)
	}

	t.Cleanup(h.stop)
	return h
}

func (h *convergenceHarness) stop() {
	h.stopOne.Do(func() {
		h.cancel()
		select {
		case err := <-h.errCh:
			if err != nil {
				h.t.Errorf("Server.Start returned unexpected error: %v", err)
			}
		case <-time.After(3 * time.Second):
			h.t.Error("timed out waiting for server shutdown")
		}
	})
}

// register opens a real control connection and completes the registration
// handshake, returning the response and the live control connection.
func (h *convergenceHarness) register(subdomain string) (protocol.TunnelResponse, net.Conn) {
	h.t.Helper()

	conn, err := net.DialTimeout("tcp", h.controlAddr, 2*time.Second)
	if err != nil {
		h.t.Fatalf("dial control plane %s: %v", h.controlAddr, err)
	}

	req := protocol.TunnelRequest{Type: protocol.TypeControl, Subdomain: subdomain}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		_ = conn.Close()
		h.t.Fatalf("encode registration: %v", err)
	}

	var resp protocol.TunnelResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		_ = conn.Close()
		h.t.Fatalf("decode registration response: %v", err)
	}
	if resp.Error != "" {
		_ = conn.Close()
		h.t.Fatalf("registration of %q rejected: %s", subdomain, resp.Error)
	}
	return resp, conn
}

// dialData opens a data-plane socket and performs the TypeData handshake.
// The returned connection is the client end of a candidate data channel; the
// server parks it in the tenant queue unless the generation is gone, the
// secret is wrong or the quota queue is full (in which case the server closes
// it).
func (h *convergenceHarness) dialData(subdomain, secret string) net.Conn {
	h.t.Helper()

	conn, err := net.DialTimeout("tcp", h.controlAddr, 2*time.Second)
	if err != nil {
		h.t.Fatalf("dial data plane: %v", err)
	}
	req := protocol.TunnelRequest{
		Type:          protocol.TypeData,
		Subdomain:     subdomain,
		SessionSecret: secret,
	}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		_ = conn.Close()
		h.t.Fatalf("encode data handshake: %v", err)
	}
	return conn
}

func (h *convergenceHarness) publicURL(path string) string {
	return fmt.Sprintf("http://127.0.0.1:%d%s", h.publicPort, path)
}

func (h *convergenceHarness) publicDo(host, method, path string, timeout time.Duration) (*http.Response, error) {
	h.t.Helper()
	req, err := http.NewRequest(method, h.publicURL(path), nil)
	if err != nil {
		return nil, err
	}
	req.Host = host
	client := &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DisableKeepAlives: true,
		},
	}
	return client.Do(req)
}

// currentClient returns the installed ClientConnection value for sub.
func (h *convergenceHarness) currentClient(sub string) ClientConnection {
	h.t.Helper()
	raw, ok := h.srv.tunnels.Load(sub)
	if !ok {
		h.t.Fatalf("subdomain %q not present in routing table", sub)
	}
	return raw.(ClientConnection)
}

func waitForMapGone(t *testing.T, srv *Server, sub string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, ok := srv.tunnels.Load(sub); !ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("subdomain %q still routable in map after %s", sub, timeout)
}

func waitForQueueLen(t *testing.T, srv *Server, sub string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got int
	for time.Now().Before(deadline) {
		if raw, ok := srv.tunnels.Load(sub); ok {
			got = len(raw.(ClientConnection).dataConns)
			if got == want {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queue length for %q = %d, want %d after %s", sub, got, want, timeout)
}

// connClosedError performs a blocking Read with timeout and returns nil if
// the peer closed the connection (EOF/reset). A deadline timeout means the
// connection is still open.
func connClosedError(c net.Conn, timeout time.Duration) error {
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 1)
	n, err := c.Read(buf)
	_ = c.SetReadDeadline(time.Time{})
	if err == nil {
		return fmt.Errorf("expected connection to be closed, but read %d bytes", n)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Errorf("connection still open after %s", timeout)
	}
	// Any other error (EOF, connection reset/aborted on Windows) means the
	// server closed the socket.
	return nil
}

// readForwardedRequest reads a forwarded HTTP request from the mock laptop
// side of a data connection until the header terminator.
func readForwardedRequest(c net.Conn) (requestLine string, headers []string, err error) {
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(c)

	line, err := br.ReadString('\n')
	if err != nil {
		return "", nil, fmt.Errorf("read request line from data conn: %w", err)
	}
	requestLine = strings.TrimRight(line, "\r\n")

	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return requestLine, headers, fmt.Errorf("read request headers: %w", err)
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			break
		}
		headers = append(headers, trimmed)
	}
	return requestLine, headers, nil
}

// writeHTTPResponse writes a minimal HTTP/1.1 response with a body and
// Connection: close.
func writeHTTPResponse(c net.Conn, status, contentType, body string) error {
	resp := fmt.Sprintf(
		"HTTP/1.1 %s\r\nContent-Type: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, contentType, len(body), body,
	)
	if _, err := c.Write([]byte(resp)); err != nil {
		return fmt.Errorf("write response: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Scenario 1: active disconnect converges routing + queued channels
// ---------------------------------------------------------------------------

func TestConvergence_ActiveDisconnect_ClosesQueueAndUnroutes(t *testing.T) {
	h := startConvergenceHarness(t, nil)

	const sub = "conv-active"
	resp, ctrl := h.register(sub)

	const quota = defaultDataConnBuffer
	dataConns := make([]net.Conn, quota)
	for i := range dataConns {
		dataConns[i] = h.dialData(sub, resp.SessionSecret)
	}
	waitForQueueLen(t, h.srv, sub, quota, 2*time.Second)

	// Disconnect the control connection (client closes its socket, FIN).
	disconnectedAt := time.Now()
	if err := ctrl.Close(); err != nil {
		t.Fatalf("close control: %v", err)
	}

	// Routing entry must disappear promptly.
	waitForMapGone(t, h.srv, sub, 2*time.Second)

	// Every queued-but-unused data channel must be closed by the relay.
	var wg sync.WaitGroup
	for i, c := range dataConns {
		wg.Add(1)
		go func(i int, c net.Conn) {
			defer wg.Done()
			if err := connClosedError(c, 2*time.Second); err != nil {
				t.Errorf("queued data conn #%d: %v", i, err)
			}
			_ = c.Close()
		}(i, c)
	}
	wg.Wait()

	// A fresh public request must not be routed: 502 immediately (not 504).
	probeDone := make(chan struct {
		status int
		err    error
		lat    time.Duration
	}, 1)
	go func() {
		start := time.Now()
		r, err := h.publicDo(sub+".localhost", http.MethodGet, "/", 3*time.Second)
		lat := time.Since(start)
		if err != nil {
			probeDone <- struct {
				status int
				err    error
				lat    time.Duration
			}{0, err, lat}
			return
		}
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		probeDone <- struct {
			status int
			err    error
			lat    time.Duration
		}{r.StatusCode, nil, lat}
	}()

	select {
	case res := <-probeDone:
		if res.err != nil {
			t.Fatalf("public probe after disconnect failed: %v", res.err)
		}
		if res.status != http.StatusBadGateway {
			t.Fatalf("after control disconnect expected 502, got %d (probe latency %v, since close %v)",
				res.status, res.lat, time.Since(disconnectedAt))
		}
		if res.lat > time.Second {
			t.Errorf("unrouted probe took %v; expected immediate 502", res.lat)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("public probe did not return after disconnect")
	}
}

// ---------------------------------------------------------------------------
// Scenario 2: heartbeat timeout uses the same convergence path
// ---------------------------------------------------------------------------

func TestConvergence_HeartbeatTimeout_SamePath(t *testing.T) {
	h := startConvergenceHarness(t, func(s *Server) {
		s.SetControlTimeout(150 * time.Millisecond)
	})

	const sub = "conv-heartbeat"
	resp, ctrl := h.register(sub)
	// The client sends no PING and keeps the socket open: simulates a
	// sleeping laptop whose control connection is silent.
	defer ctrl.Close()

	const parked = 5
	dataConns := make([]net.Conn, parked)
	for i := range dataConns {
		dataConns[i] = h.dialData(sub, resp.SessionSecret)
	}
	waitForQueueLen(t, h.srv, sub, parked, 2*time.Second)

	waitForMapGone(t, h.srv, sub, 3*time.Second)

	for i, c := range dataConns {
		if err := connClosedError(c, 2*time.Second); err != nil {
			t.Fatalf("heartbeat-era queued conn #%d: %v", i, err)
		}
		_ = c.Close()
	}

	// Reconnect within the 2s recovery window with the SAME subdomain.
	reconnectStart := time.Now()
	resp2, ctrl2 := h.register(sub)
	reconnectLatency := time.Since(reconnectStart)
	defer ctrl2.Close()
	if reconnectLatency > 2*time.Second {
		t.Fatalf("reconnect registration took %v (>2s)", reconnectLatency)
	}
	if resp2.SessionSecret == resp.SessionSecret {
		t.Fatal("reconnected session must receive a fresh session secret")
	}
	if resp2.MaxConnections != defaultDataConnBuffer {
		t.Errorf("fresh quota advertised = %d, want %d", resp2.MaxConnections, defaultDataConnBuffer)
	}

	// New generation gets a full fresh queue.
	newData := h.dialData(sub, resp2.SessionSecret)
	waitForQueueLen(t, h.srv, sub, 1, 2*time.Second)

	// A data socket carrying the OLD generation's secret must be rejected and
	// can never land in the new session's queue.
	staleData := h.dialData(sub, resp.SessionSecret)
	if err := connClosedError(staleData, 2*time.Second); err != nil {
		t.Fatalf("stale-secret data socket: %v", err)
	}
	_ = staleData.Close()

	// The recovered control session shares the short idle timeout; keep it
	// alive with PINGs while the recovery traffic runs (the old session is
	// the one that intentionally went silent and timed out).
	hbStop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(30 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-ticker.C:
				if _, err := ctrl2.Write([]byte("PING\n")); err != nil {
					return
				}
			}
		}
	}()
	defer close(hbStop)

	// Traffic over the new generation works end to end.
	marker := "heartbeat-recovered"
	go func() {
		if _, _, err := readForwardedRequest(newData); err != nil {
			t.Errorf("heartbeat recovery responder read: %v", err)
			return
		}
		if err := writeHTTPResponse(newData, "200 OK", "text/plain", marker); err != nil {
			t.Errorf("heartbeat recovery responder write: %v", err)
		}
		_ = newData.Close()
	}()

	r, err := h.publicDo(sub+".localhost", http.MethodGet, "/ok", 5*time.Second)
	if err != nil {
		t.Fatalf("request after heartbeat recovery: %v", err)
	}
	defer r.Body.Close()
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusOK || string(body) != marker {
		t.Fatalf("recovery traffic status=%d body=%q", r.StatusCode, body)
	}
}

// ---------------------------------------------------------------------------
// Scenario 3: fast reconnect generations never mix queues/secrets
// ---------------------------------------------------------------------------

func TestConvergence_ReconnectLoop_GenerationIsolation(t *testing.T) {
	h := startConvergenceHarness(t, nil)

	const sub = "conv-loop"
	const rounds = 20

	var previousSecret string
	for round := 0; round < rounds; round++ {
		resp, ctrl := h.register(sub)
		if round > 0 && resp.SessionSecret == previousSecret {
			t.Fatalf("round %d: session secret not rotated", round)
		}
		previousSecret = resp.SessionSecret

		const pool = 3
		dataConns := make([]net.Conn, pool)
		for i := range dataConns {
			dataConns[i] = h.dialData(sub, resp.SessionSecret)
		}
		waitForQueueLen(t, h.srv, sub, pool, 2*time.Second)

		// Serve one request through the first parked channel.
		marker := fmt.Sprintf("round-%02d", round)
		used := dataConns[0]
		respDone := make(chan struct{})
		go func() {
			defer close(respDone)
			if _, _, err := readForwardedRequest(used); err != nil {
				t.Errorf("round %d responder read: %v", round, err)
				return
			}
			if err := writeHTTPResponse(used, "200 OK", "text/plain", marker); err != nil {
				t.Errorf("round %d responder write: %v", round, err)
			}
			_ = used.Close()
		}()

		r, err := h.publicDo(sub+".localhost", http.MethodGet, "/", 5*time.Second)
		if err != nil {
			t.Fatalf("round %d visitor: %v", round, err)
		}
		body, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK || string(body) != marker {
			t.Fatalf("round %d: status=%d body=%q want %q", round, r.StatusCode, body, marker)
		}
		<-respDone

		// Active disconnect.
		if err := ctrl.Close(); err != nil {
			t.Fatalf("round %d close control: %v", round, err)
		}

		// The two unused queued channels must be closed by convergence.
		for i := 1; i < pool; i++ {
			if err := connClosedError(dataConns[i], 2*time.Second); err != nil {
				t.Fatalf("round %d unused conn %d: %v", round, i, err)
			}
			_ = dataConns[i].Close()
		}
		// The leased channel was closed by the proxy after the exchange.
		if err := connClosedError(used, 2*time.Second); err != nil {
			t.Fatalf("round %d leased conn: %v", round, err)
		}
		waitForMapGone(t, h.srv, sub, 2*time.Second)
		for i := 1; i < pool; i++ {
			_ = dataConns[i].Close()
		}

		// Reconnect immediately and re-register the same name; must regain a
		// full quota (advertised 10, fresh channel) within the 2s window.
		start := time.Now()
		resp2, ctrl2 := h.register(sub)
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("round %d reconnect took %v", round, d)
		}
		if resp2.Error != "" {
			t.Fatalf("round %d reconnect error: %s", round, resp2.Error)
		}
		if resp2.MaxConnections != defaultDataConnBuffer {
			t.Fatalf("round %d quota advertised %d", round, resp2.MaxConnections)
		}

		// Stale secret from the just-closed generation is rejected.
		stale := h.dialData(sub, resp.SessionSecret)
		if err := connClosedError(stale, 2*time.Second); err != nil {
			t.Fatalf("round %d stale secret: %v", round, err)
		}
		_ = stale.Close()

		// Leave the new generation live; close it at the top of the next
		// iteration via its own control connection below.
		_ = ctrl2.Close()
		waitForMapGone(t, h.srv, sub, 2*time.Second)
	}

	if _, ok := h.srv.tunnels.Load(sub); ok {
		t.Fatal("zombie subdomain remains after loop")
	}
}

// TestConvergence_RapidReconnectSupersede hammers the close->reregister
// race with no waiting between cycles; the supersede grace + generation CAS
// must make every registration succeed.
func TestConvergence_RapidReconnectSupersede(t *testing.T) {
	h := startConvergenceHarness(t, nil)
	const sub = "conv-rapid"

	for i := 0; i < 40; i++ {
		r1, c1 := h.register(sub)
		if r1.Error != "" {
			t.Fatalf("cycle %d first register: %s", i, r1.Error)
		}
		_ = c1.Close()

		r2, c2 := h.register(sub)
		if r2.Error != "" {
			t.Fatalf("cycle %d rapid reconnect rejected: %s", i, r2.Error)
		}
		if r2.SessionSecret == r1.SessionSecret {
			t.Fatalf("cycle %d secret not rotated on supersede", i)
		}
		_ = c2.Close()
	}

	waitForMapGone(t, h.srv, sub, 3*time.Second)

	// Final clean generation must serve traffic with a full pool.
	resp, ctrl := h.register(sub)
	defer ctrl.Close()
	c := h.dialData(sub, resp.SessionSecret)
	waitForQueueLen(t, h.srv, sub, 1, 2*time.Second)

	marker := "rapid-final"
	go func() {
		if _, _, err := readForwardedRequest(c); err != nil {
			t.Errorf("rapid final responder read: %v", err)
			return
		}
		if err := writeHTTPResponse(c, "200 OK", "text/plain", marker); err != nil {
			t.Errorf("rapid final responder write: %v", err)
		}
		_ = c.Close()
	}()
	r, err := h.publicDo(sub+".localhost", http.MethodGet, "/", 5*time.Second)
	if err != nil {
		t.Fatalf("final traffic: %v", err)
	}
	defer r.Body.Close()
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != 200 || string(body) != marker {
		t.Fatalf("final traffic status=%d body=%q", r.StatusCode, body)
	}
}

// ---------------------------------------------------------------------------
// Scenario 4: in-flight forwarding channels must survive quota reclamation
// ---------------------------------------------------------------------------

func TestConvergence_InFlightStreamNotClosedByRetirement(t *testing.T) {
	h := startConvergenceHarness(t, nil)
	const sub = "conv-stream"

	resp, ctrl := h.register(sub)
	defer ctrl.Close()

	dataClient := h.dialData(sub, resp.SessionSecret)
	defer dataClient.Close()
	waitForQueueLen(t, h.srv, sub, 1, 2*time.Second)

	// Raw public visitor driving a slow response.
	visitor, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(h.publicPort), 2*time.Second)
	if err != nil {
		t.Fatalf("dial visitor: %v", err)
	}
	defer visitor.Close()

	req := "GET /slow HTTP/1.1\r\nHost: " + sub + ".localhost\r\nConnection: close\r\n\r\n"
	if _, err := visitor.Write([]byte(req)); err != nil {
		t.Fatalf("visitor write: %v", err)
	}

	// Mock laptop reads the forwarded request and starts streaming the body
	// in two writes separated by the convergence event.
	requestLine, _, err := readForwardedRequest(dataClient)
	if err != nil {
		t.Fatalf("read forwarded request: %v", err)
	}
	if !strings.HasPrefix(requestLine, "GET /slow") {
		t.Fatalf("unexpected forwarded request line %q", requestLine)
	}

	header := "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n"
	if _, err := dataClient.Write([]byte(header + "hello")); err != nil {
		t.Fatalf("write first response part: %v", err)
	}

	// Now tear down the control plane while the stream is mid-flight.
	if err := ctrl.Close(); err != nil {
		t.Fatalf("close control: %v", err)
	}
	waitForMapGone(t, h.srv, sub, 2*time.Second)

	// A new visitor is immediately unroutable (502) even though the old
	// generation still has one active stream.
	probe, err := h.publicDo(sub+".localhost", http.MethodGet, "/", 2*time.Second)
	if err != nil {
		t.Fatalf("post-teardown probe: %v", err)
	}
	_, _ = io.Copy(io.Discard, probe.Body)
	probe.Body.Close()
	if probe.StatusCode != http.StatusBadGateway {
		t.Fatalf("new visitor after teardown: want 502, got %d", probe.StatusCode)
	}

	// The leased data channel must still be open and deliver the rest of the
	// response: quota reclamation only closes queued channels.
	if _, err := dataClient.Write([]byte("-world")); err != nil {
		t.Fatalf("in-flight data channel was closed by convergence: %v", err)
	}
	// The mock laptop has finished the response; closing its side propagates
	// EOF through the relay so the visitor's body read completes (same as the
	// real tunnel client closing the data socket after a proxied exchange).
	if err := dataClient.Close(); err != nil {
		t.Logf("close mock data side: %v", err)
	}

	_ = visitor.SetReadDeadline(time.Now().Add(5 * time.Second))
	raw, err := io.ReadAll(visitor)
	if err != nil {
		t.Fatalf("read full visitor response: %v", err)
	}
	if !strings.Contains(string(raw), "hello-world") {
		t.Fatalf("visitor did not receive complete stream; raw=%q", raw)
	}
}

// TestConvergence_WaitingVisitorFailsFastOnRetire covers the select branch
// where a visitor is blocked waiting for a channel when the tenant dies.
func TestConvergence_WaitingVisitorFailsFastOnRetire(t *testing.T) {
	h := startConvergenceHarness(t, nil)
	const sub = "conv-waiter"

	_, ctrl := h.register(sub)
	defer ctrl.Close()
	// No data channels parked: the next visitor blocks on the queue select.

	type probeResult struct {
		status int
		err    error
		lat    time.Duration
	}
	resultCh := make(chan probeResult, 1)
	go func() {
		start := time.Now()
		r, err := h.publicDo(sub+".localhost", http.MethodGet, "/", 5*time.Second)
		if err != nil {
			resultCh <- probeResult{err: err, lat: time.Since(start)}
			return
		}
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		resultCh <- probeResult{status: r.StatusCode, lat: time.Since(start)}
	}()

	// Let the visitor enter ServeHTTP and block on the empty queue.
	time.Sleep(300 * time.Millisecond)

	closeAt := time.Now()
	if err := ctrl.Close(); err != nil {
		t.Fatalf("close control: %v", err)
	}

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("waiting visitor returned error: %v", res.err)
		}
		if res.status != http.StatusBadGateway {
			t.Fatalf("waiting visitor got status %d, want 502", res.status)
		}
		if d := time.Since(closeAt); d > 2*time.Second {
			t.Fatalf("waiting visitor took %v to fail after convergence", d)
		}
		t.Logf("waiting visitor failed with 502 in %v (http client latency %v)", time.Since(closeAt), res.lat)
	case <-time.After(5 * time.Second):
		t.Fatal("waiting visitor did not fail fast after session retirement")
	}
}

// ---------------------------------------------------------------------------
// Scenario 5: 200 concurrent visitors over quota 10 — exclusive leases
// ---------------------------------------------------------------------------

// mockDataWorker runs one data connection at a time: handshake, read one
// forwarded request, answer with the request path (without leading slash) as
// the body, then replace the connection — mirroring the real tunnel client's
// pool replenishment.
func mockDataWorker(h *convergenceHarness, sub, secret string, wid int,
	active, maxActive *atomic.Int64, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-stop:
			return
		default:
		}

		c := h.dialData(sub, secret)

		handled := func() bool {
			requestLine, _, err := readForwardedRequest(c)
			if err != nil {
				return false // parked conn closed/rejected before a request
			}
			parts := strings.Split(requestLine, " ")
			if len(parts) < 2 {
				return false
			}
			id := strings.TrimPrefix(parts[1], "/")

			cur := active.Add(1)
			for {
				m := maxActive.Load()
				if cur <= m || maxActive.CompareAndSwap(m, cur) {
					break
				}
			}
			defer active.Add(-1)

			if err := writeHTTPResponse(c, "200 OK", "text/plain", id); err != nil {
				return false
			}
			return true
		}()

		_ = c.Close()

		if !handled {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
}

func TestConvergence_200ConcurrentVisitors_ExclusiveLease(t *testing.T) {
	h := startConvergenceHarness(t, func(s *Server) {
		s.SetDataWaitTimeout(15 * time.Second)
	})
	const sub = "conv-load"
	const quota = defaultDataConnBuffer
	const visitors = 200

	resp, ctrl := h.register(sub)
	defer ctrl.Close()

	var active, maxActive atomic.Int64
	var workerWG sync.WaitGroup
	stopWorkers := make(chan struct{})
	for w := 0; w < quota; w++ {
		workerWG.Add(1)
		go mockDataWorker(h, sub, resp.SessionSecret, w, &active, &maxActive, stopWorkers, &workerWG)
	}
	waitForQueueLen(t, h.srv, sub, quota, 3*time.Second)

	var visitorWG sync.WaitGroup
	errCh := make(chan error, visitors)
	bodyCh := make(chan string, visitors)
	start := time.Now()

	for i := 0; i < visitors; i++ {
		i := i
		id := fmt.Sprintf("req-%03d", i)
		visitorWG.Add(1)
		go func() {
			defer visitorWG.Done()
			r, err := h.publicDo(sub+".localhost", http.MethodGet, "/"+id, 20*time.Second)
			if err != nil {
				errCh <- fmt.Errorf("%s: %w", id, err)
				return
			}
			defer r.Body.Close()
			body, err := io.ReadAll(r.Body)
			if err != nil {
				errCh <- fmt.Errorf("%s read body: %w", id, err)
				return
			}
			if r.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("%s: status %d body %q", id, r.StatusCode, body)
				return
			}
			if string(body) != id {
				errCh <- fmt.Errorf("%s: mismatched body %q (cross-channel mix-up?)", id, body)
				return
			}
			bodyCh <- string(body)
		}()
	}

	visitorWG.Wait()
	close(errCh)
	close(bodyCh)

	failures := 0
	for e := range errCh {
		t.Error(e)
		failures++
	}
	successes := len(bodyCh)
	if successes != visitors {
		t.Errorf("successful visitors = %d, want %d (failures=%d)", successes, visitors, failures)
	}

	elapsed := time.Since(start)
	t.Logf("load: %d visitors in %v; mock backend max concurrency=%d (quota=%d)",
		visitors, elapsed, maxActive.Load(), quota)
	if maxActive.Load() > int64(quota) {
		t.Errorf("backend concurrency %d exceeded data-channel quota %d", maxActive.Load(), quota)
	}

	close(stopWorkers)
	_ = ctrl.Close()
	workerWG.Wait()
}

// ---------------------------------------------------------------------------
// Scenario 6: graceful Stop closes listeners and all established conns
// ---------------------------------------------------------------------------

func TestConvergence_GracefulStop_CleansListenersAndConnections(t *testing.T) {
	srv := NewServer("localhost", 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start(ctx) }()

	select {
	case <-srv.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("server not ready")
	}

	h := &convergenceHarness{t: t, srv: srv, ctx: ctx, cancel: cancel, errCh: errCh,
		controlAddr: srv.ControlAddr(), publicPort: 0}

	const sub = "conv-shutdown"
	resp, ctrl := h.register(sub)

	const parked = 5
	dataConns := make([]net.Conn, parked)
	for i := range dataConns {
		dataConns[i] = h.dialData(sub, resp.SessionSecret)
	}
	waitForQueueLen(t, srv, sub, parked, 2*time.Second)

	// Trigger the same shutdown path the SIGINT/SIGTERM handler uses.
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not stop within 3s")
	}

	select {
	case <-srv.Stopped():
	case <-time.After(time.Second):
		t.Fatal("Stopped() channel not closed")
	}

	// Every established client-side connection must have been cleaned up.
	if err := connClosedError(ctrl, 2*time.Second); err != nil {
		t.Errorf("control conn after Stop: %v", err)
	}
	_ = ctrl.Close()
	for i, c := range dataConns {
		if err := connClosedError(c, 2*time.Second); err != nil {
			t.Errorf("parked data conn #%d after Stop: %v", i, err)
		}
		_ = c.Close()
	}

	// The listener is closed: new control connections are refused.
	if c, err := net.DialTimeout("tcp", srv.ControlAddr(), time.Second); err == nil {
		_ = c.Close()
		t.Fatal("control listener still accepts connections after Stop")
	}

	// Stop must be idempotent.
	if err := srv.Stop(); err != nil {
		t.Errorf("second Stop returned error: %v", err)
	}
}
