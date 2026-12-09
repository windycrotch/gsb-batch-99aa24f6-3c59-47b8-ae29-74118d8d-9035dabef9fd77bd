package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// echoBackend is a minimal real local HTTP application that echoes the request
// path as the response body and tracks its peak concurrent handlers.
type echoBackend struct {
	listener  net.Listener
	srv       *http.Server
	inFlight  atomic.Int64
	maxFlight atomic.Int64
}

func startEchoBackend() (*echoBackend, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	b := &echoBackend{listener: ln}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		cur := b.inFlight.Add(1)
		for {
			m := b.maxFlight.Load()
			if cur <= m || b.maxFlight.CompareAndSwap(m, cur) {
				break
			}
		}
		defer b.inFlight.Add(-1)

		id := strings.TrimPrefix(r.URL.Path, "/")
		if id == "" {
			id = "root"
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, id)
	})

	b.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	// Each proxied data connection drives one backend exchange; disabling
	// keep-alives makes the backend close after the response so the relay's
	// bidirectional copies reach EOF deterministically.
	b.srv.SetKeepAlivesEnabled(false)

	go func() { _ = b.srv.Serve(ln) }()

	// Wait for the server socket to be accepting.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond); err == nil {
			_ = c.Close()
			return b, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil, fmt.Errorf("echo backend not ready")
}

func (b *echoBackend) port() int {
	return b.listener.Addr().(*net.TCPAddr).Port
}

func (b *echoBackend) addr() string {
	return b.listener.Addr().String()
}

func (b *echoBackend) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = b.srv.Shutdown(ctx)
	_ = b.listener.Close()
}

// mockTenant is a protocol-faithful TCP client for one registered
// generation: one control connection (with optional PING heartbeats) and a
// pool of quota data-connection workers, each of which handles one forwarded
// request by proxying it to the echo backend and then dials a replacement,
// mirroring internal/provider.SelfHosted.
type mockTenant struct {
	ctrlAddr          string
	sub               string
	secret            string
	heartbeatInterval time.Duration

	ctrlMu   sync.Mutex
	ctrl     net.Conn
	ctrlOnce sync.Once

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	backend    *echoBackend
	ownBackend bool

	parked     atomic.Int64 // data conns currently parked (blocked reading a request)
	idleClosed atomic.Int64 // parked conns whose first read failed (server reclaimed them)
	handled    atomic.Int64 // requests fully forwarded

	connsMu   sync.Mutex
	liveConns map[net.Conn]struct{}
}

func startMockTenant(ctrlAddr, sub string, quota int, heartbeatInterval time.Duration, backend *echoBackend) (*mockTenant, error) {
	ctrl, err := net.DialTimeout("tcp", ctrlAddr, 3*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial control: %w", err)
	}
	req := protocol.TunnelRequest{Type: protocol.TypeControl, Subdomain: sub}
	if err := json.NewEncoder(ctrl).Encode(req); err != nil {
		_ = ctrl.Close()
		return nil, err
	}
	var resp protocol.TunnelResponse
	if err := json.NewDecoder(ctrl).Decode(&resp); err != nil {
		_ = ctrl.Close()
		return nil, fmt.Errorf("decode registration: %w", err)
	}
	if resp.Error != "" {
		_ = ctrl.Close()
		return nil, fmt.Errorf("registration rejected: %s", resp.Error)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &mockTenant{
		ctrlAddr:          ctrlAddr,
		sub:               resp.Subdomain,
		secret:            resp.SessionSecret,
		heartbeatInterval: heartbeatInterval,
		ctrl:              ctrl,
		ctx:               ctx,
		cancel:            cancel,
		liveConns:         make(map[net.Conn]struct{}),
	}

	if backend == nil {
		b, err := startEchoBackend()
		if err != nil {
			cancel()
			_ = ctrl.Close()
			return nil, err
		}
		t.backend = b
		t.ownBackend = true
	} else {
		t.backend = backend
	}

	if heartbeatInterval > 0 {
		t.wg.Add(1)
		go t.heartbeatLoop()
	}
	for i := 0; i < quota; i++ {
		t.wg.Add(1)
		go t.dataWorker()
	}
	return t, nil
}

func (t *mockTenant) heartbeatLoop() {
	defer t.wg.Done()
	ticker := time.NewTicker(t.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			t.ctrlMu.Lock()
			conn := t.ctrl
			t.ctrlMu.Unlock()
			if conn == nil {
				return
			}
			if _, err := conn.Write([]byte("PING\n")); err != nil {
				return
			}
		}
	}
}

func (t *mockTenant) addConn(c net.Conn) {
	t.connsMu.Lock()
	t.liveConns[c] = struct{}{}
	t.connsMu.Unlock()
}

func (t *mockTenant) removeConn(c net.Conn) {
	t.connsMu.Lock()
	delete(t.liveConns, c)
	t.connsMu.Unlock()
}

// closeControl actively disconnects the control connection (FIN). Data
// connections are left open so the relay's queue convergence can be observed.
func (t *mockTenant) closeControl() {
	t.ctrlOnce.Do(func() {
		t.ctrlMu.Lock()
		conn := t.ctrl
		t.ctrl = nil
		t.ctrlMu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
	})
}

// close tears down the whole tenant: cancels workers, closes every data
// connection and the control connection, and stops an owned backend.
func (t *mockTenant) close() {
	t.cancel()
	t.closeControl()

	t.connsMu.Lock()
	conns := make([]net.Conn, 0, len(t.liveConns))
	for c := range t.liveConns {
		conns = append(conns, c)
	}
	t.connsMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}

	waitDone := make(chan struct{})
	go func() { t.wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
	}

	if t.ownBackend {
		t.backend.close()
	}
}

func (t *mockTenant) dialData() (net.Conn, error) {
	dialer := net.Dialer{Timeout: 3 * time.Second}
	c, err := dialer.DialContext(t.ctx, "tcp", t.ctrlAddr)
	if err != nil {
		return nil, err
	}
	req := protocol.TunnelRequest{
		Type:          protocol.TypeData,
		Subdomain:     t.sub,
		SessionSecret: t.secret,
	}
	if err := json.NewEncoder(c).Encode(req); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (t *mockTenant) dataWorker() {
	defer t.wg.Done()

	for {
		select {
		case <-t.ctx.Done():
			return
		default:
		}

		c, err := t.dialData()
		if err != nil {
			select {
			case <-t.ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		t.addConn(c)
		t.parked.Add(1)

		br := bufio.NewReaderSize(c, 16*1024)
		_, headerRaw, err := readRawRequestHeaders(br)
		t.parked.Add(-1)

		if err != nil {
			// The parked idle socket was closed by the relay (generation
			// convergence, stale secret or quota drop). This generation's
			// pool is gone; do not redial with the old session.
			t.idleClosed.Add(1)
			t.removeConn(c)
			_ = c.Close()
			return
		}

		t.handled.Add(1)
		t.proxyToBackend(c, br, headerRaw)
		t.removeConn(c)
		_ = c.Close()

		// One request per data connection, exactly like the real client's
		// handleDataConnection loop; replenish with a fresh socket.
	}
}

// readRawRequestHeaders reads the request line and header block from br and
// returns the request line (for logging/parsing) plus the exact raw header
// bytes including CRLF terminators so they can be forwarded verbatim.
func readRawRequestHeaders(br *bufio.Reader) (string, []byte, error) {
	var raw bytes.Buffer

	line, err := br.ReadString('\n')
	if err != nil {
		return "", nil, err
	}
	raw.WriteString(line)
	reqLine := strings.TrimRight(line, "\r\n")

	for {
		l, err := br.ReadString('\n')
		if err != nil {
			return reqLine, raw.Bytes(), err
		}
		raw.WriteString(l)
		if strings.TrimRight(l, "\r\n") == "" {
			break
		}
	}
	return reqLine, raw.Bytes(), nil
}

// proxyToBackend forwards the already-read raw request headers to the local
// echo backend, pipes any remaining request bytes and the response back to
// the tunnel data connection.
func (t *mockTenant) proxyToBackend(tunnel net.Conn, br *bufio.Reader, headerRaw []byte) {
	backendConn, err := net.DialTimeout("tcp", t.backend.addr(), 3*time.Second)
	if err != nil {
		_, _ = io.WriteString(tunnel, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		return
	}
	defer backendConn.Close()

	if _, err := backendConn.Write(headerRaw); err != nil {
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(backendConn, br)
		_ = backendConn.Close()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(tunnel, backendConn)
		_ = tunnel.Close()
	}()
	wg.Wait()
}

// waitParked polls until the tenant has exactly want parked data channels
// (all workers blocked waiting for a forwarded request).
func waitParked(t *mockTenant, want int, timeout time.Duration, rep *reporter, label string) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if int(t.parked.Load()) == want {
			// Settle briefly so the park send has fully happened.
			time.Sleep(80 * time.Millisecond)
			if int(t.parked.Load()) == want {
				return true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	rep.Check(false, "%s: only %d/%d data channels parked after %s", label, t.parked.Load(), want, timeout)
	return false
}

func waitAtomicGauge(g *atomic.Int64, want int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if g.Load() >= want {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return g.Load() >= want
}

// visitorResult is one measured public HTTP request.
type visitorResult struct {
	id     string
	status int
	body   string
	lat    time.Duration
	err    error
}

var sharedVisitorTransport = &http.Transport{
	DisableKeepAlives: true,
	MaxIdleConns:      0,
	DialContext:       (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
}

// visitorGet performs one real HTTP request through the relay's public port
// with the given Host header and path, measuring end-to-end latency.
func visitorGet(publicPort int, host, path, id string, timeout time.Duration) visitorResult {
	start := time.Now()
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d%s", publicPort, path), nil)
	if err != nil {
		return visitorResult{id: id, err: err, lat: time.Since(start)}
	}
	req.Host = host

	client := &http.Client{Timeout: timeout, Transport: sharedVisitorTransport}
	resp, err := client.Do(req)
	lat := time.Since(start)
	if err != nil {
		return visitorResult{id: id, err: err, lat: lat}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return visitorResult{id: id, status: resp.StatusCode, body: string(body), lat: lat}
}

func percentiles(lats []time.Duration) (p50, p95, p99 time.Duration) {
	sorted := make([]time.Duration, len(lats))
	copy(sorted, lats)
	sortDurations(sorted)
	n := len(sorted)
	idx := func(p float64) int {
		i := int(float64(n)*p + 0.999)
		if i < 1 {
			i = 1
		}
		if i > n {
			i = n
		}
		return i - 1
	}
	return sorted[idx(0.50)], sorted[idx(0.95)], sorted[idx(0.99)]
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}

func itoa(i int) string { return strconv.Itoa(i) }
