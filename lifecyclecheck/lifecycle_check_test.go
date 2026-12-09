package lifecyclecheck

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	browserv1 "github.com/alcounit/browser-controller/apis/browser/v1"
	browserclient "github.com/alcounit/browser-service/pkg/client/browser"
	"github.com/alcounit/browser-service/pkg/event"
	"github.com/alcounit/selenosis/v2/pkg/proxy"
	"github.com/alcounit/selenosis/v2/service"
	"github.com/go-chi/chi/v5"
	corev1 "k8s.io/api/core/v1"
)

const sidecarContainerName = "seleniferous"

const validCapsJSON = `{"desiredCapabilities":{"browserName":"chrome","browserVersion":"120"}}`

// streamCtxKey carries a per-request scripted event stream into the fake
// browser client through the request context (the service propagates the
// request context to Client.Events).
type streamCtxKey struct{}

// scriptedStream is an in-memory BrowserEventStream with buffered channels.
type scriptedStream struct {
	events chan *event.BrowserEvent
	errs   chan error
	once   sync.Once
}

func newScriptedStream() *scriptedStream {
	return &scriptedStream{
		events: make(chan *event.BrowserEvent, 8),
		errs:   make(chan error, 2),
	}
}

func (s *scriptedStream) Events() <-chan *event.BrowserEvent { return s.events }
func (s *scriptedStream) Errors() <-chan error               { return s.errs }

func (s *scriptedStream) Close() {
	s.once.Do(func() {
		close(s.events)
		close(s.errs)
	})
}

// trackingCluster is a concurrency-safe in-memory browser-service cluster
// implementing browserclient.Client. It records every create/delete and the
// name filter used for each event stream, enabling exact ownership and
// reclaim-count assertions.
type trackingCluster struct {
	mu          sync.Mutex
	browsers    map[string]*browserv1.Browser
	deleteCount map[string]int
	eventNames  []string
	created     []string
	streamName  map[*scriptedStream]string
	factory     func(name string) browserclient.EventStream
}

func newTrackingCluster() *trackingCluster {
	return &trackingCluster{
		browsers:    map[string]*browserv1.Browser{},
		deleteCount: map[string]int{},
		streamName:  map[*scriptedStream]string{},
	}
}

var _ browserclient.Client = (*trackingCluster)(nil)

func (c *trackingCluster) Create(_ context.Context, _ string, b *browserv1.Browser) (*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.browsers[b.GetName()] = b
	c.created = append(c.created, b.GetName())
	return b, nil
}

func (c *trackingCluster) Get(_ context.Context, _ string, name string) (*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.browsers[name], nil
}

func (c *trackingCluster) Delete(_ context.Context, _ string, name string) error {
	c.mu.Lock()
	c.deleteCount[name]++
	c.mu.Unlock()

	c.mu.Lock()
	delete(c.browsers, name)
	c.mu.Unlock()
	return nil
}

func (c *trackingCluster) List(_ context.Context, _ string) ([]*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*browserv1.Browser, 0, len(c.browsers))
	for _, b := range c.browsers {
		out = append(out, b)
	}
	return out, nil
}

func (c *trackingCluster) Events(ctx context.Context, _ string, opts ...event.EventsOption) (browserclient.EventStream, error) {
	values := url.Values{}
	for _, opt := range opts {
		opt(values)
	}
	name := values.Get("name")

	c.mu.Lock()
	c.eventNames = append(c.eventNames, name)
	factory := c.factory
	c.mu.Unlock()

	if s, ok := ctx.Value(streamCtxKey{}).(*scriptedStream); ok {
		c.mu.Lock()
		c.streamName[s] = name
		c.mu.Unlock()
		return s, nil
	}

	if factory != nil {
		return factory(name), nil
	}

	s := newScriptedStream()
	c.mu.Lock()
	c.streamName[s] = name
	c.mu.Unlock()
	return s, nil
}

func (c *trackingCluster) setFactory(f func(name string) browserclient.EventStream) {
	c.mu.Lock()
	c.factory = f
	c.mu.Unlock()
}

func (c *trackingCluster) nameForStream(s *scriptedStream) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streamName[s]
}

func (c *trackingCluster) has(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.browsers[name]
	return ok
}

func (c *trackingCluster) deletes(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deleteCount[name]
}

func (c *trackingCluster) remaining() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.browsers)
}

func (c *trackingCluster) createdCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.created)
}

func (c *trackingCluster) totalDeletes() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	for _, n := range c.deleteCount {
		total += n
	}
	return total
}

func (c *trackingCluster) eventNameSnapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.eventNames...)
}

func (c *trackingCluster) waitUntil(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fn()
}

func readyBrowser(podIP string) *browserv1.Browser {
	return &browserv1.Browser{
		Status: browserv1.BrowserStatus{
			Phase: "Running",
			PodIP: podIP,
			ContainerStatuses: []browserv1.ContainerStatus{{
				Name:  sidecarContainerName,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

func creatingBrowser(podIP string) *browserv1.Browser {
	return &browserv1.Browser{
		Status: browserv1.BrowserStatus{
			Phase: "Pending",
			PodIP: podIP,
			ContainerStatuses: []browserv1.ContainerStatus{{
				Name: sidecarContainerName,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"},
				},
			}},
		},
	}
}

// startFakeSidecar starts a loopback HTTP server that answers the session
// create call with a successful WebDriver payload. It returns the port the
// gateway should dial as the per-browser sidecar.
func startFakeSidecar(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"value":{"sessionId":"fake-session"}}`)
	}))
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		srv.Close()
		t.Fatalf("resolve sidecar port: %v", err)
	}
	t.Cleanup(srv.Close)
	return srv, port
}

// startStatus400Server starts a loopback server that rejects every request
// with 400, used to force a terminal WebSocket dial handshake failure.
func startStatus400Server(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	})}
	go func() { _ = srv.Serve(listener) }()

	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("resolve port: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = listener.Close()
	})
	return port
}

func percentile(durations []time.Duration, p float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestLifecycleLoad50ConcurrentConvergence reproduces the acceptance load:
// 50 concurrent session creations, ~30% (15) timing out or being canceled,
// the rest becoming ready and proxying to a shared fake sidecar. It verifies
// the latency budget for successes, zero residual resources for failed
// requests within 5s, intact resources for successes, exactly-once targeted
// deletion and bounded goroutine counts.
func TestLifecycleLoad50ConcurrentConvergence(t *testing.T) {
	const (
		total      = 50
		successN   = 35
		timeoutN   = 10
		cancelN    = 5
		wantFailed = timeoutN + cancelN
	)

	cluster := newTrackingCluster()
	_, sidecarPort := startFakeSidecar(t)

	svc := service.NewService(cluster, service.ServiceConfig{
		Namespace:            "ns",
		SidecarPort:          sidecarPort,
		BrowserStartTimeout:  200 * time.Millisecond,
		SessionCreateTimeout: 2 * time.Second,
		CleanupTimeout:       2 * time.Second,
	})

	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	type result struct {
		index   int
		kind    string
		stream  *scriptedStream
		code    int
		latency time.Duration
	}
	results := make(chan result, total)
	var wg sync.WaitGroup

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			kind := "success"
			switch {
			case i < successN:
				kind = "success"
			case i < successN+timeoutN:
				kind = "timeout"
			default:
				kind = "cancel"
			}

			st := newScriptedStream()

			ctx := context.Background()
			var cancel context.CancelFunc
			if kind == "cancel" {
				ctx, cancel = context.WithCancel(context.Background())
				time.AfterFunc(60*time.Millisecond, cancel)
				defer cancel()
			}

			req := httptest.NewRequest(http.MethodPost, "/wd/hub/session", strings.NewReader(validCapsJSON))
			req = req.WithContext(context.WithValue(ctx, streamCtxKey{}, st))
			rw := httptest.NewRecorder()

			switch kind {
			case "success":
				st.events <- &event.BrowserEvent{Browser: readyBrowser("127.0.0.1")}
			case "timeout":
				st.events <- &event.BrowserEvent{Browser: creatingBrowser("127.0.0.1")}
			}

			start := time.Now()
			svc.WebDriverNewSession(rw, req)
			latency := time.Since(start)

			results <- result{index: i, kind: kind, stream: st, code: rw.Code, latency: latency}
		}(i)
	}

	wg.Wait()
	close(results)

	var successLatencies []time.Duration
	failedNames := make(map[string]struct{})
	successNames := make(map[string]struct{})
	successCount, failedCount := 0, 0

	for r := range results {
		name := cluster.nameForStream(r.stream)
		if name == "" {
			t.Fatalf("request %d (%s): client never saw the name filter for its stream", r.index, r.kind)
		}

		switch r.kind {
		case "success":
			successCount++
			successNames[name] = struct{}{}
			successLatencies = append(successLatencies, r.latency)
			if r.code != http.StatusOK {
				t.Errorf("success request %d: expected HTTP 200, got %d", r.index, r.code)
			}
			if n := cluster.deletes(name); n != 0 {
				t.Errorf("successful session %s must survive; Delete calls=%d", name, n)
			}
		default:
			failedCount++
			failedNames[name] = struct{}{}
			if r.code != http.StatusInternalServerError {
				t.Errorf("%s request %d: expected HTTP 500, got %d", r.kind, r.index, r.code)
			}
		}
	}

	if successCount != successN || failedCount != wantFailed {
		t.Fatalf("outcome counts success=%d failed=%d, want success=%d failed=%d",
			successCount, failedCount, successN, wantFailed)
	}
	if cluster.createdCount() != total {
		t.Fatalf("created resources = %d, want %d (one per request)", cluster.createdCount(), total)
	}
	if len(failedNames) != wantFailed || len(successNames) != successN {
		t.Fatalf("name sets overlap or are incomplete: failed=%d success=%d", len(failedNames), len(successNames))
	}

	// The acceptance window: every canceled/timed-out resource gone with
	// exactly one targeted Delete, every successful resource still present
	// and never deleted, all within 5 seconds of the load ending.
	converged := cluster.waitUntil(5*time.Second, func() bool {
		if cluster.remaining() != successN {
			return false
		}
		for name := range failedNames {
			if cluster.has(name) || cluster.deletes(name) != 1 {
				return false
			}
		}
		for name := range successNames {
			if !cluster.has(name) || cluster.deletes(name) != 0 {
				return false
			}
		}
		return true
	})
	if !converged {
		t.Fatalf("lifecycle did not converge within 5s: remaining=%d (want %d)",
			cluster.remaining(), successN)
	}
	if got := cluster.totalDeletes(); got != wantFailed {
		t.Fatalf("total Delete calls = %d, want %d (no duplicate reclaim side effects)", got, wantFailed)
	}

	p95 := percentile(successLatencies, 0.95)
	p99 := percentile(successLatencies, 0.99)
	var max time.Duration
	for _, d := range successLatencies {
		if d > max {
			max = d
		}
	}
	t.Logf("success create latency: n=%d p50=%s p95=%s p99=%s max=%s",
		len(successLatencies), percentile(successLatencies, 0.50), p95, p99, max)

	if p95 > 2*time.Second {
		t.Errorf("P95 success create latency %s exceeds the 2s budget", p95)
	}
	if p99 > 4*time.Second {
		t.Errorf("P99 success create latency %s exceeds the 4s budget", p99)
	}

	// Goroutine hygiene: close pooled upstream connections so transport
	// read/write loops exit, then require the process goroutine count to
	// return close to its pre-load baseline rather than growing per request.
	if tr, ok := proxy.DefaultTransport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}

	goroutines := runtime.NumGoroutine()
	settled := cluster.waitUntil(5*time.Second, func() bool {
		goroutines = runtime.NumGoroutine()
		return goroutines <= baselineGoroutines+12
	})
	t.Logf("goroutines: baseline=%d after-load=%d settled=%v", baselineGoroutines, goroutines, settled)
	if !settled || goroutines > baselineGoroutines+20 {
		t.Errorf("goroutine count did not fall back after load: baseline=%d now=%d",
			baselineGoroutines, goroutines)
	}
}

// TestLifecycleRealHTTPServerCancelAndTimeout drives the real chi router over
// httptest with real HTTP clients, so client cancellation propagates through
// net/http exactly as in production. It sequences one cancel, one readiness
// timeout and one successful creation against one shared cluster.
func TestLifecycleRealHTTPServerCancelAndTimeout(t *testing.T) {
	cluster := newTrackingCluster()
	_, sidecarPort := startFakeSidecar(t)

	svc := service.NewService(cluster, service.ServiceConfig{
		Namespace:            "ns",
		SidecarPort:          sidecarPort,
		BrowserStartTimeout:  200 * time.Millisecond,
		SessionCreateTimeout: 2 * time.Second,
		CleanupTimeout:       2 * time.Second,
	})

	router := chi.NewRouter()
	router.Post("/wd/hub/session", svc.WebDriverNewSession)
	gateway := httptest.NewServer(router)
	defer gateway.Close()

	client := &http.Client{}
	postCaps := func(ctx context.Context) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			gateway.URL+"/wd/hub/session", strings.NewReader(validCapsJSON))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		return client.Do(req)
	}

	// 1) Client cancels while the browser never becomes ready.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(60 * time.Millisecond)
		cancel()
	}()
	resp, err := postCaps(ctx)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected the canceled client request to fail")
	}
	cancel()

	if !cluster.waitUntil(5*time.Second, func() bool {
		names := cluster.eventNameSnapshot()
		return len(names) >= 1 && cluster.deletes(names[0]) == 1 && !cluster.has(names[0])
	}) {
		names := cluster.eventNameSnapshot()
		t.Fatalf("canceled request resource not reclaimed within 5s: names=%v remaining=%d",
			names, cluster.remaining())
	}

	// 2) Readiness deadline elapses while the client keeps waiting.
	resp, err = postCaps(context.Background())
	if err != nil {
		t.Fatalf("timeout request failed at transport level: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("timeout request status = %d, want 500 (body: %s)", resp.StatusCode, body)
	}
	if !cluster.waitUntil(5*time.Second, func() bool {
		names := cluster.eventNameSnapshot()
		return len(names) >= 2 && cluster.deletes(names[1]) == 1 && !cluster.has(names[1])
	}) {
		t.Fatalf("timed-out request resource not reclaimed within 5s: names=%v", cluster.eventNameSnapshot())
	}

	// 3) A ready browser plus working sidecar yields 200 and keeps the CR.
	cluster.setFactory(func(string) browserclient.EventStream {
		st := newScriptedStream()
		st.events <- &event.BrowserEvent{Browser: readyBrowser("127.0.0.1")}
		return st
	})

	resp, err = postCaps(context.Background())
	if err != nil {
		t.Fatalf("success request failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("success request status = %d, want 200 (body: %s)", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "fake-session") {
		t.Fatalf("expected proxied sidecar payload, got %s", body)
	}

	names := cluster.eventNameSnapshot()
	successName := names[2]
	if !cluster.has(successName) {
		t.Fatal("successful session Browser resource must remain in the cluster")
	}
	if n := cluster.deletes(successName); n != 0 {
		t.Fatalf("successful session resource must not be deleted, Delete calls=%d", n)
	}
	if cluster.remaining() != 1 {
		t.Fatalf("cluster remaining = %d, want exactly the successful session", cluster.remaining())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func refusedDialError() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
}

// TestLifecycleProxyDialFailureReclaimsSeleniumBrowser covers the second
// creation phase: the Browser is ready and the wait path succeeds, but the
// proxied session-create dial keeps failing until its deadline. The terminal
// proxy error must still reclaim that exact Browser.
func TestLifecycleProxyDialFailureReclaimsSeleniumBrowser(t *testing.T) {
	cluster := newTrackingCluster()
	st := newScriptedStream()
	st.events <- &event.BrowserEvent{Browser: readyBrowser("127.0.0.1")}

	prevTransport := proxy.DefaultTransport
	proxy.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, refusedDialError()
	})
	t.Cleanup(func() { proxy.DefaultTransport = prevTransport })

	svc := service.NewService(cluster, service.ServiceConfig{
		Namespace:            "ns",
		SidecarPort:          "4444",
		BrowserStartTimeout:  time.Second,
		SessionCreateTimeout: 250 * time.Millisecond,
		CleanupTimeout:       time.Second,
	})

	req := httptest.NewRequest(http.MethodPost, "/wd/hub/session", strings.NewReader(validCapsJSON))
	req = req.WithContext(context.WithValue(req.Context(), streamCtxKey{}, st))
	rw := httptest.NewRecorder()

	start := time.Now()
	svc.WebDriverNewSession(rw, req)
	elapsed := time.Since(start)

	if rw.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 after dial deadline, got %d (body %s)", rw.Code, rw.Body.String())
	}
	if elapsed > 3*time.Second {
		t.Fatalf("dial retry deadline did not bound the request: %v", elapsed)
	}

	name := cluster.nameForStream(st)
	if name == "" {
		t.Fatal("could not correlate the injected stream with its Browser name")
	}
	if cluster.has(name) {
		t.Fatal("Browser allocated for a session whose proxy dial failed must be reclaimed")
	}
	if n := cluster.deletes(name); n != 1 {
		t.Fatalf("expected exactly one reclaim Delete, got %d", n)
	}
}

// TestLifecycleDevToolsWebSocketDialFailureReclaimsBrowser verifies the WS
// creation path invokes the dial-failure reclaim hook and deletes only the
// Browser bound to that request.
func TestLifecycleDevToolsWebSocketDialFailureReclaimsBrowser(t *testing.T) {
	cluster := newTrackingCluster()
	port := startStatus400Server(t)

	st := newScriptedStream()
	st.events <- &event.BrowserEvent{Browser: readyBrowser("127.0.0.1")}

	svc := service.NewService(cluster, service.ServiceConfig{
		Namespace:           "ns",
		SidecarPort:         port,
		BrowserStartTimeout: time.Second,
		CleanupTimeout:      time.Second,
	})

	req := httptest.NewRequest(http.MethodGet, "/devtools/chrome/140.0?headless=false", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("name", "chrome")
	rctx.URLParams.Add("version", "140.0")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	req = req.WithContext(context.WithValue(req.Context(), streamCtxKey{}, st))
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")

	rw := httptest.NewRecorder()
	svc.DevToolsConnect(rw, req)

	if rw.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 for failed WS dial, got %d (body %s)", rw.Code, rw.Body.String())
	}

	name := cluster.nameForStream(st)
	if name == "" {
		t.Fatal("could not correlate the injected stream with its Browser name")
	}
	if cluster.has(name) {
		t.Fatal("Browser allocated for a failed DevTools WS dial must be reclaimed")
	}
	if n := cluster.deletes(name); n != 1 {
		t.Fatalf("expected exactly one reclaim Delete, got %d", n)
	}
}

// TestLifecycleRepeatedReclaimHasNoExtraSideEffects drives two independent
// failed creations against one shared cluster and re-issues reclaim semantics
// indirectly: each failed request must produce exactly one Delete and the two
// resources must be deleted by their own names only.
func TestLifecycleTwoConcurrentFailuresAreIsolated(t *testing.T) {
	cluster := newTrackingCluster()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			st := newScriptedStream()
			// Mix timeout-style and cancel-style failures.
			if i%2 == 0 {
				st.events <- &event.BrowserEvent{Browser: creatingBrowser("127.0.0.1")}
			}

			ctx, cancel := context.WithCancel(context.Background())
			if i%2 == 1 {
				time.AfterFunc(20*time.Millisecond, cancel)
			}
			defer cancel()

			svc := service.NewService(cluster, service.ServiceConfig{
				Namespace:           "ns",
				SidecarPort:         "4444",
				BrowserStartTimeout: 120 * time.Millisecond,
				CleanupTimeout:      time.Second,
			})

			req := httptest.NewRequest(http.MethodPost, "/wd/hub/session", strings.NewReader(validCapsJSON))
			req = req.WithContext(context.WithValue(ctx, streamCtxKey{}, st))
			rw := httptest.NewRecorder()

			svc.WebDriverNewSession(rw, req)

			if rw.Code != http.StatusInternalServerError {
				t.Errorf("request %d: expected 500, got %d", i, rw.Code)
			}
			name := cluster.nameForStream(st)
			if name != "" && cluster.has(name) {
				t.Errorf("request %d: its Browser %s survived failure", i, name)
			}
		}(i)
	}
	wg.Wait()

	if cluster.remaining() != 0 {
		t.Fatalf("all 20 failed resources must be gone, remaining=%d", cluster.remaining())
	}
	if got := cluster.totalDeletes(); got != 20 {
		t.Fatalf("expected exactly 20 targeted Deletes (one per request), got %d", got)
	}
}
