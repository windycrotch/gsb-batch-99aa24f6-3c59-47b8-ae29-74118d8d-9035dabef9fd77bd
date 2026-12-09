package app

// End-to-end coordination tests through the real HTTP entry points: the admin
// API (cookie auth, JSON handlers, Engine wiring) and the OpenAI-compatible
// gateway (streaming adapter, token auth, Engine). The upstream is a scripted
// fake 1C server with a barrier so the admin operation can be held while user
// requests queue.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

const (
	coordHTTPToken   = "coord-http-token"
	coordHTTPKey     = "coord-http-upstream-key"
	coordHTTPSession = "http-coord-session"
	coordHTTPDialog  = "http-dialog-coord"
)

type coordHTTPUpstream struct {
	t *testing.T

	mu     sync.Mutex
	order  []string
	active int
	peak   int

	compactCalls atomic.Int64
	msgCalls     atomic.Int64

	compactStarted chan struct{}
	compactRelease chan struct{}
	once           sync.Once
}

func (u *coordHTTPUpstream) handler(w http.ResponseWriter, r *http.Request) {
	u.mu.Lock()
	u.active++
	if u.active > u.peak {
		u.peak = u.active
	}
	u.mu.Unlock()
	defer func() {
		u.mu.Lock()
		u.active--
		u.mu.Unlock()
	}()
	conv := strings.TrimPrefix(r.URL.Path, "/conversations/")
	if i := strings.IndexByte(conv, '/'); i >= 0 {
		conv = conv[:i]
	}
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/context_tokens"):
		u.mu.Lock()
		u.order = append(u.order, "ctx:"+conv)
		u.mu.Unlock()
		count := 90_000
		if u.compactCalls.Load() > 0 {
			count = 36_000
		}
		fmt.Fprintf(w, `{"token_count":%d,"max_context_length":384000}`, count)

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/compact"):
		u.mu.Lock()
		u.order = append(u.order, "compact:"+conv)
		u.mu.Unlock()
		u.compactCalls.Add(1)
		if u.compactStarted != nil {
			select {
			case u.compactStarted <- struct{}{}:
			default:
			}
			<-u.compactRelease
		}
		fmt.Fprint(w, `{"success":true,"result":{"status":"compact_finished"}}`)

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages"):
		u.mu.Lock()
		u.order = append(u.order, "msg:"+conv)
		u.mu.Unlock()
		u.msgCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: "+`{"uuid":"http-answer-1","role":"assistant","finished":true,"content":{"content":"HTTP Готово"}}`+"\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

	default:
		u.t.Errorf("unexpected upstream: %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (u *coordHTTPUpstream) orderSnapshot() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.order...)
}

func (u *coordHTTPUpstream) peakInFlight() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.peak
}

func (u *coordHTTPUpstream) barrier() (<-chan struct{}, func()) {
	started := make(chan struct{})
	release := make(chan struct{})
	u.compactStarted = started
	u.compactRelease = release
	return started, func() { u.once.Do(func() { close(release) }) }
}

type coordHTTPEnv struct {
	t           *testing.T
	a           *App
	up          *coordHTTPUpstream
	adminSrv    *httptest.Server
	gwSrv       *httptest.Server
	admin       *http.Client
	gw          *http.Client
	tokenID     int64
	adminCookie *http.Cookie
}

func newCoordHTTPEnv(t *testing.T) *coordHTTPEnv {
	t.Helper()
	a, _ := newConfigTestApp(t)
	up := &coordHTTPUpstream{t: t}
	upSrv := httptest.NewServer(http.HandlerFunc(up.handler))
	t.Cleanup(upSrv.Close)
	if err := a.Cfg.Update(func(cfg *config.Config) error {
		cfg.UpstreamBase = upSrv.URL
		cfg.RequestTimeout = config.Duration(30 * time.Second)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	enc, err := a.Cipher.Encrypt(coordHTTPKey)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	keyID, err := a.Store.CreateKey(ctx, "coord-http", "hint", enc)
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := a.Store.CreateToken(ctx, store.Token{KeyID: keyID, Name: "coord-http", Enabled: true},
		secrets.HashToken(coordHTTPToken), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Store.SaveSession(ctx, store.Session{
		TokenID: tokenID, Protocol: "openai", SessionID: coordHTTPSession,
		Conversation: coordHTTPDialog, Parent: "http-parent",
	}); err != nil {
		t.Fatal(err)
	}

	adminSrv := httptest.NewServer(a.AdminHandler())
	gwSrv := httptest.NewServer(a.GatewayHandler())
	t.Cleanup(adminSrv.Close)
	t.Cleanup(gwSrv.Close)

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	admin := &http.Client{Jar: jar, Timeout: 30 * time.Second}
	loginReq, _ := http.NewRequest(http.MethodPost, adminSrv.URL+"/api/password",
		strings.NewReader(`{"password":"fixture-password"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("X-Requested-With", "test")
	resp, err := admin.Do(loginReq)
	if err != nil {
		t.Fatalf("admin login: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin login status %d", resp.StatusCode)
	}

	return &coordHTTPEnv{
		t: t, a: a, up: up, adminSrv: adminSrv, gwSrv: gwSrv,
		admin: admin, gw: &http.Client{Timeout: 30 * time.Second}, tokenID: tokenID,
	}
}

func (e *coordHTTPEnv) adminCompact(ctx context.Context) (int, string) {
	body := fmt.Sprintf(`{"token_id":%d,"protocol":"openai","session_id":%q,"conversation":%q,"instruction":""}`,
		e.tokenID, coordHTTPSession, coordHTTPDialog)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.adminSrv.URL+"/api/sessions/conversation/compact", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Requested-With", "test")
	resp, err := e.admin.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

// streamChat opens a streaming gateway request and returns once response headers
// arrived (for a queued request this happens via the queue ping stream start).
func (e *coordHTTPEnv) streamChat(ctx context.Context, question string) (*http.Response, error) {
	body := fmt.Sprintf(`{"model":"coord-model","stream":true,"messages":[{"role":"user","content":%q}]}`, question)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.gwSrv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+coordHTTPToken)
	req.Header.Set("X-Session-Id", coordHTTPSession)
	return e.gw.Do(req)
}

func (e *coordHTTPEnv) nonStreamChat(ctx context.Context, question string) (int, string) {
	body := fmt.Sprintf(`{"model":"coord-model","stream":false,"messages":[{"role":"user","content":%q}]}`, question)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.gwSrv.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+coordHTTPToken)
	req.Header.Set("X-Session-Id", coordHTTPSession)
	resp, err := e.gw.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

// End-to-end A5/A6 through real HTTP: admin compact holds the session inside
// the fake upstream; three streaming user requests queue (headers open via the
// queue ping); after release the admin succeeds with stats and every queued
// user stream completes with [DONE], in serialization order.
func TestCoordHTTPQueuedUsersRunAfterAdminCompact(t *testing.T) {
	env := newCoordHTTPEnv(t)
	started, release := env.up.barrier()
	defer release()

	adminDone := make(chan struct {
		code int
		body string
	}, 1)
	go func() {
		code, body := env.adminCompact(context.Background())
		adminDone <- struct {
			code int
			body string
		}{code, body}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("admin compact never reached upstream")
	}

	type streamResult struct {
		resp *http.Response
		err  error
	}
	headerCh := make(chan streamResult, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		go func(i int) {
			resp, err := env.streamChat(ctx, fmt.Sprintf("http queued question %d", i))
			headerCh <- streamResult{resp: resp, err: err}
		}(i)
	}
	var streams []*http.Response
	for i := 0; i < 3; i++ {
		select {
		case r := <-headerCh:
			if r.err != nil {
				t.Fatalf("stream %d headers: %v", i, r.err)
			}
			if r.resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(r.resp.Body)
				t.Fatalf("stream %d status %d: %s", i, r.resp.StatusCode, body)
			}
			streams = append(streams, r.resp)
		case <-time.After(5 * time.Second):
			t.Fatalf("queued stream %d did not open (queue callback missing)", i)
		}
	}
	// All three are queued behind the admin; give them a moment to settle.
	time.Sleep(150 * time.Millisecond)

	release()
	select {
	case res := <-adminDone:
		if res.code != http.StatusOK {
			t.Fatalf("admin compact HTTP %d: %s", res.code, res.body)
		}
		var compact map[string]any
		if err := json.Unmarshal([]byte(res.body), &compact); err != nil || compact["status"] != "compact_finished" {
			t.Fatalf("admin compact body: %s", res.body)
		}
		before, _ := compact["before"].(map[string]any)
		after, _ := compact["after"].(map[string]any)
		if before == nil || before["token_count"] != float64(90000) || after == nil || after["token_count"] != float64(36000) {
			t.Fatalf("compact stats mismatch: %s", res.body)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("admin compact HTTP call hung")
	}

	for i, resp := range streams {
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read stream %d: %v", i, err)
		}
		text := string(data)
		if !strings.Contains(text, "[DONE]") || !strings.Contains(text, "HTTP Готово") {
			t.Fatalf("queued stream %d did not complete with answer: %.400s", i, text)
		}
	}

	order := env.up.orderSnapshot()
	compactAt := -1
	msgFirst := -1
	for i, tag := range order {
		if strings.HasPrefix(tag, "compact:") && compactAt < 0 {
			compactAt = i
		}
		if strings.HasPrefix(tag, "msg:") && msgFirst < 0 {
			msgFirst = i
		}
	}
	if compactAt < 0 || msgFirst < 0 || compactAt > msgFirst {
		t.Fatalf("expected compact before user messages over HTTP, order=%v", order)
	}
	if peak := env.up.peakInFlight(); peak != 1 {
		t.Fatalf("upstream peak in-flight=%d, want 1", peak)
	}

	// The session must be usable again after the mixed burst.
	code, body := env.nonStreamChat(context.Background(), "after the burst")
	if code != http.StatusOK || !strings.Contains(body, "HTTP Готово") {
		t.Fatalf("post-burst chat: HTTP %d %s", code, body)
	}
}

// A5 over real HTTP: a streaming user request queued behind an admin op whose
// client disconnects (context cancel) unblocks promptly; the admin still
// succeeds and the session accepts a later request (no residual lock).
func TestCoordHTTPDisconnectedQueuedClientDoesNotStickLock(t *testing.T) {
	env := newCoordHTTPEnv(t)
	started, release := env.up.barrier()
	defer release()

	adminDone := make(chan int, 1)
	go func() {
		code, _ := env.adminCompact(context.Background())
		adminDone <- code
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("admin compact never reached upstream")
	}

	userCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resp, err := env.streamChat(userCtx, "will disconnect while queued")
	if err != nil {
		t.Fatalf("queued stream open: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("queued stream status %d", resp.StatusCode)
	}
	// The stream headers are the queue-start signal; disconnect now.
	cancel()
	_ = resp.Body.Close()

	release()
	select {
	case code := <-adminDone:
		if code != http.StatusOK {
			t.Fatalf("admin compact after disconnect: HTTP %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("admin compact hung")
	}

	// Give the canceled server-side request a moment to unwind, then prove the
	// session lock is free for new work.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		code, body := env.nonStreamChat(context.Background(), "after disconnect")
		if code == http.StatusOK && strings.Contains(body, "HTTP Готово") {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	code, body := env.nonStreamChat(context.Background(), "after disconnect retry")
	t.Fatalf("session not usable after queued disconnect: HTTP %d %s", code, body)
}
