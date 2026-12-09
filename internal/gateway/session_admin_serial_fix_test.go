package gateway

// Coordination tests for admin compact/rename/delete vs concurrent IDE user
// requests on the same session. These exercise the real Engine, real SQLite
// store and an in-process fake 1C upstream (no mocks of the production
// coordination path).

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"

	_ "modernc.org/sqlite"
)

const (
	coordFixTokenPlain = "coord-fix-token"
	coordFixKeyPlain   = "coord-fix-upstream-key"
	coordFixSession    = "coord-fix-session"
	coordFixDialog     = "dialog-coord-fix"
)

// coordFixUpstream is a scripted 1C API fake that records the exact order of
// upstream calls and tracks how many requests were in flight at once.
type coordFixUpstream struct {
	t   testing.TB
	srv *httptest.Server

	mu     sync.Mutex
	order  []string
	active int
	peak   int

	ctxCalls     atomic.Int64
	compactCalls atomic.Int64
	msgCalls     atomic.Int64
	titleCalls   atomic.Int64
	renameCalls  atomic.Int64
	deleteCalls  atomic.Int64

	deleteStatus   atomic.Int32 // 0 => 204
	renameStatus   atomic.Int32 // 0 => 204
	titleStatus    atomic.Int32 // 0 => 200
	compactStatus  atomic.Int32 // nonzero => HTTP status
	compactUnknown atomic.Bool

	compactStarted chan struct{}
	compactRelease chan struct{}
	barrierOnce    sync.Once
}

func (u *coordFixUpstream) serve(w http.ResponseWriter, r *http.Request) {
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

	conv := coordPathConversation(r.URL.Path)
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/context_tokens"):
		u.record("ctx:" + conv)
		u.ctxCalls.Add(1)
		count := 90_000
		if u.compactCalls.Load() > 0 {
			count = 36_000
		}
		fmt.Fprintf(w, `{"token_count":%d,"max_context_length":384000}`, count)

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/compact"):
		u.record("compact:" + conv)
		u.compactCalls.Add(1)
		if u.compactStarted != nil {
			select {
			case u.compactStarted <- struct{}{}:
			default:
			}
			<-u.compactRelease
		}
		if st := u.compactStatus.Load(); st != 0 {
			w.WriteHeader(int(st))
			fmt.Fprint(w, `{"error_type":"upstream_failure"}`)
			return
		}
		if u.compactUnknown.Load() {
			fmt.Fprint(w, `{"success":true,"result":{"status":"unexpected_status"}}`)
			return
		}
		fmt.Fprint(w, `{"success":true,"result":{"status":"compact_finished"}}`)

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages"):
		u.record("msg:" + conv)
		u.msgCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: "+coordFixFinishedPacket+"\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/title"):
		u.record("rename:" + conv)
		u.renameCalls.Add(1)
		if st := u.renameStatus.Load(); st != 0 {
			w.WriteHeader(int(st))
			fmt.Fprint(w, `{"error_type":"conflict"}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/title"):
		u.record("title-gen:" + conv)
		u.titleCalls.Add(1)
		if st := u.titleStatus.Load(); st != 0 {
			w.WriteHeader(int(st))
			fmt.Fprint(w, `{"error_type":"insufficient_context"}`)
			return
		}
		fmt.Fprint(w, `{"title":"Сгенерированное название"}`)

	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/conversations/"):
		u.record("delete:" + conv)
		u.deleteCalls.Add(1)
		st := u.deleteStatus.Load()
		if st == 0 {
			st = http.StatusNoContent
		}
		w.WriteHeader(int(st))
		if st == http.StatusNotFound {
			fmt.Fprint(w, `{"error_type":"resource_not_found","error":"диалог не найден"}`)
		}

	default:
		u.t.Errorf("unexpected upstream request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

const coordFixFinishedPacket = `{"uuid":"coord-answer-1","role":"assistant","finished":true,"content":{"content":"Готово"}}`

func coordPathConversation(path string) string {
	rest := strings.TrimPrefix(path, "/conversations/")
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

func (u *coordFixUpstream) record(tag string) {
	u.mu.Lock()
	u.order = append(u.order, tag)
	u.mu.Unlock()
}

func (u *coordFixUpstream) orderSnapshot() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return slices.Clone(u.order)
}

func (u *coordFixUpstream) peakInFlight() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.peak
}

// enableCompactBarrier makes the next compact call block inside the upstream
// handler until the returned release func is called.
func (u *coordFixUpstream) enableCompactBarrier() (<-chan struct{}, func()) {
	started := make(chan struct{})
	release := make(chan struct{})
	u.compactStarted = started
	u.compactRelease = release
	return started, func() {
		u.barrierOnce.Do(func() { close(release) })
	}
}

type coordFixEnv struct {
	t       testing.TB
	dir     string
	st      *store.Store
	cipher  *secrets.Cipher
	eng     *Engine
	up      *coordFixUpstream
	tokenID int64
	ref     SessionConversationRef
	lockKey string
}

func newCoordFixEnv(t testing.TB) *coordFixEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "coord.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cipher, err := secrets.NewCipher(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	enc, err := cipher.Encrypt(coordFixKeyPlain)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	keyID, err := st.CreateKey(ctx, "coord", "hint", enc)
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := st.CreateToken(ctx, store.Token{KeyID: keyID, Name: "coord", Enabled: true},
		secrets.HashToken(coordFixTokenPlain), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveSession(ctx, store.Session{
		TokenID: tokenID, Protocol: "openai", SessionID: coordFixSession,
		Conversation: coordFixDialog, Parent: "coord-parent",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveCheckpoint(ctx, store.Checkpoint{
		TokenID: tokenID, Protocol: "openai", SessionID: coordFixSession,
		Fingerprint: "coord-checkpoint", Conversation: coordFixDialog, Parent: "coord-parent",
	}); err != nil {
		t.Fatal(err)
	}
	up := &coordFixUpstream{t: t}
	up.srv = httptest.NewServer(http.HandlerFunc(up.serve))
	t.Cleanup(up.srv.Close)
	cfg := config.Default()
	cfg.RequestTimeout = config.Duration(30 * time.Second)
	eng := New(naparnik.New(up.srv.URL, 30*time.Second), st, cfg)
	eng.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	ref := SessionConversationRef{TokenID: tokenID, Protocol: "openai", SessionID: coordFixSession, Conversation: coordFixDialog}
	return &coordFixEnv{
		t: t, dir: dir, st: st, cipher: cipher, eng: eng, up: up,
		tokenID: tokenID, ref: ref, lockKey: sessionLockKey(tokenID, "openai", coordFixSession),
	}
}

func (e *coordFixEnv) userInput(text string) Input {
	return Input{
		Token:     store.Token{ID: e.tokenID},
		Key:       coordFixKeyPlain,
		Protocol:  "openai",
		SessionID: coordFixSession,
		Turns:     []Turn{{Role: RoleUser, Text: text}},
		Trace:     &store.RequestTrace{},
	}
}

func (e *coordFixEnv) getBinding(t *testing.T) store.Session {
	t.Helper()
	s, err := e.st.GetSession(context.Background(), e.tokenID, "openai", coordFixSession)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	return s
}

func waitCoordFixLockRefs(t *testing.T, e *Engine, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		l := e.locks[key]
		got := 0
		if l != nil {
			got = l.refs
		}
		e.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.mu.Lock()
	got := -1
	if l := e.locks[key]; l != nil {
		got = l.refs
	}
	e.mu.Unlock()
	t.Fatalf("lock %s refs never reached %d (last %d)", key, want, got)
}

func assertCoordFixLockTableEmpty(t *testing.T, e *Engine, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		_, present := e.locks[key]
		size := len(e.locks)
		e.mu.Unlock()
		if !present && size == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	t.Fatalf("session lock table not cleaned up: key present=%v, entries=%d", e.locks[key] != nil, len(e.locks))
}

func coordFixGatewayStatus(err error) int {
	return FromError(err).Status
}

// A1: compact returns before/after statistics for the same conversation, with
// the after measurement issued only after the compact call completes and the
// exact call order ctx-before -> compact -> ctx-after.
func TestCoordFixCompactStatsSameConversationAndOrder(t *testing.T) {
	env := newCoordFixEnv(t)
	res, err := env.eng.CompactSession(t.Context(), SessionCompactRequest{
		TokenID: env.tokenID, Protocol: "openai", SessionID: coordFixSession,
		Conversation: coordFixDialog, Instruction: "Сохрани решения",
	}, env.cipher)
	if err != nil {
		t.Fatalf("CompactSession: %v", err)
	}
	if res.Status != "compact_finished" {
		t.Fatalf("status = %q", res.Status)
	}
	if res.Before == nil || res.Before.TokenCount != 90_000 || res.Before.MaxContextLength != 384_000 {
		t.Fatalf("before stats: %+v", res.Before)
	}
	if res.After == nil || res.After.TokenCount != 36_000 || res.After.MaxContextLength != 384_000 {
		t.Fatalf("after stats: %+v", res.After)
	}
	wantOrder := []string{"ctx:" + coordFixDialog, "compact:" + coordFixDialog, "ctx:" + coordFixDialog}
	if got := env.up.orderSnapshot(); !slices.Equal(got, wantOrder) {
		t.Fatalf("upstream order = %v, want %v", got, wantOrder)
	}
	if env.up.ctxCalls.Load() != 2 || env.up.compactCalls.Load() != 1 {
		t.Fatalf("calls ctx=%d compact=%d", env.up.ctxCalls.Load(), env.up.compactCalls.Load())
	}
	binding := env.getBinding(t)
	if binding.Conversation != coordFixDialog || binding.Parent != "coord-parent" || binding.PendingJSON != "" {
		t.Fatalf("compact mutated local binding: %+v", binding)
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A2: an admin op whose card references a conversation the session has moved
// away from gets an explicit 409 and never reaches upstream.
func TestCoordFixConflictWhenBindingChangedWhileQueued(t *testing.T) {
	env := newCoordFixEnv(t)
	holder, err := env.eng.lockSession(context.Background(), env.lockKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a user request (or another writer) rewriting the binding while
	// the admin operation is waiting for the session lock.
	if err := env.st.SaveSession(context.Background(), store.Session{
		TokenID: env.tokenID, Protocol: "openai", SessionID: coordFixSession,
		Conversation: "dialog-rewritten-by-user",
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := env.eng.ChangeSessionConversation(context.Background(),
			SessionConversationChange{SessionConversationRef: env.ref, Title: "Новое название"},
			http.MethodPut, env.cipher)
		done <- err
	}()
	waitCoordFixLockRefs(t, env.eng, env.lockKey, 2)
	holder()
	select {
	case err := <-done:
		var ge *Error
		if !errors.As(err, &ge) || ge.Status != http.StatusConflict || ge.Code != "conversation_changed" {
			t.Fatalf("want conversation_changed 409, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued admin operation did not return after lock release")
	}
	if env.up.renameCalls.Load() != 0 {
		t.Fatal("rename reached upstream after binding drift")
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A3: upstream 404 on delete still clears the local binding and checkpoints;
// the Engine preserves the 404 so the HTTP layer can explain it.
func TestCoordFixDeleteUpstreamNotFoundClearsBinding(t *testing.T) {
	env := newCoordFixEnv(t)
	env.up.deleteStatus.Store(http.StatusNotFound)
	_, err := env.eng.ChangeSessionConversation(t.Context(),
		SessionConversationChange{SessionConversationRef: env.ref}, http.MethodDelete, env.cipher)
	if coordFixGatewayStatus(err) != http.StatusNotFound {
		t.Fatalf("want preserved 404, got %v", err)
	}
	if env.up.deleteCalls.Load() != 1 {
		t.Fatalf("delete calls = %d", env.up.deleteCalls.Load())
	}
	if _, err := env.st.GetSession(context.Background(), env.tokenID, "openai", coordFixSession); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("binding survived upstream 404: err=%v", err)
	}
	n, err := env.st.CountCheckpoints(context.Background(), env.tokenID, "openai", coordFixSession)
	if err != nil || n != 0 {
		t.Fatalf("checkpoints after delete: n=%d err=%v", n, err)
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A4: a transient local cleanup failure (a SQLite trigger aborts the delete)
// is reported as a retryable 503 with the binding intact; the next admin delete
// retries cleanup and succeeds even when upstream answers 404.
func TestCoordFixDeleteCleanupFailureRetriesOnNextAdminOp(t *testing.T) {
	env := newCoordFixEnv(t)
	dbPath := filepath.Join(env.dir, "coord.db")
	inj, err := sqlOpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	trigger := "coord_fix_block_delete"
	if _, err := inj.ExecContext(context.Background(),
		`CREATE TRIGGER `+trigger+` BEFORE DELETE ON sessions
		 BEGIN SELECT raise(ABORT, 'coord injected cleanup failure'); END;`); err != nil {
		t.Fatal(err)
	}
	defer inj.Close()

	// First delete: upstream confirms (204) but every local session delete is
	// aborted by the injected trigger.
	_, err = env.eng.ChangeSessionConversation(context.Background(),
		SessionConversationChange{SessionConversationRef: env.ref}, http.MethodDelete, env.cipher)
	var ge *Error
	if !errors.As(err, &ge) || ge.Code != "session_cleanup_failed" || ge.Status != http.StatusServiceUnavailable {
		t.Fatalf("first delete want 503 session_cleanup_failed, got %v", err)
	}
	if binding := env.getBinding(t); binding.Conversation != coordFixDialog {
		t.Fatalf("binding must remain after cleanup failure: %+v", binding)
	}

	// Storage recovers (trigger removed). The next admin delete retries the
	// local cleanup; upstream now reports the dialogue already gone (404).
	if _, err := inj.ExecContext(context.Background(), `DROP TRIGGER `+trigger); err != nil {
		t.Fatal(err)
	}
	env.up.deleteStatus.Store(http.StatusNotFound)
	_, err = env.eng.ChangeSessionConversation(context.Background(),
		SessionConversationChange{SessionConversationRef: env.ref}, http.MethodDelete, env.cipher)
	if coordFixGatewayStatus(err) != http.StatusNotFound {
		t.Fatalf("retry delete want preserved 404, got %v", err)
	}
	if _, err := env.st.GetSession(context.Background(), env.tokenID, "openai", coordFixSession); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("binding not cleared after successful retry: %v", err)
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A5: a user request queued behind an in-flight admin operation runs after the
// admin finishes instead of being dropped, and upstream ordering respects the
// session serialization.
func TestCoordFixQueuedUserContinuesAfterAdminCompletes(t *testing.T) {
	env := newCoordFixEnv(t)
	started, release := env.up.enableCompactBarrier()
	adminErr := make(chan error, 1)
	go func() {
		_, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher)
		adminErr <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("admin compact did not enter upstream")
	}

	queued := make(chan struct{}, 1)
	userDone := make(chan error, 1)
	in := env.userInput("вопрос во время сжатия")
	in.OnQueued = func() { queued <- struct{}{} }
	go func() {
		_, err := env.eng.Execute(context.Background(), in)
		userDone <- err
	}()
	select {
	case <-queued:
	case <-time.After(3 * time.Second):
		t.Fatal("user request did not enter the session queue")
	}
	waitCoordFixLockRefs(t, env.eng, env.lockKey, 2)
	select {
	case err := <-userDone:
		t.Fatalf("user completed before admin released the session: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	select {
	case err := <-adminErr:
		if err != nil {
			t.Fatalf("admin compact: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("admin compact hung after barrier release")
	}
	select {
	case err := <-userDone:
		if err != nil {
			t.Fatalf("queued user request did not continue: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued user request was dropped")
	}

	order := env.up.orderSnapshot()
	compactAt := indexCoordFixTag(order, "compact:"+coordFixDialog)
	msgAt := indexCoordFixTag(order, "msg:"+coordFixDialog)
	if compactAt < 0 || msgAt < 0 || compactAt > msgAt {
		t.Fatalf("expected compact before user message, order=%v", order)
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A5: a queued user request whose client disconnects (context canceled) exits
// promptly and drops its lock reference; the admin operation still completes
// and the lock table returns to empty.
func TestCoordFixQueuedUserCancelExitsAndReleasesLock(t *testing.T) {
	env := newCoordFixEnv(t)
	started, release := env.up.enableCompactBarrier()
	adminErr := make(chan error, 1)
	go func() {
		_, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher)
		adminErr <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("admin compact did not enter upstream")
	}

	userCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queued := make(chan struct{}, 1)
	userErr := make(chan error, 1)
	in := env.userInput("отмена в очереди")
	in.OnQueued = func() { queued <- struct{}{} }
	go func() {
		_, err := env.eng.Execute(userCtx, in)
		userErr <- err
	}()
	select {
	case <-queued:
	case <-time.After(3 * time.Second):
		t.Fatal("user request did not enter the session queue")
	}
	waitCoordFixLockRefs(t, env.eng, env.lockKey, 2)

	cancel()
	select {
	case err := <-userErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled queued request err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled queued request stayed in the queue")
	}
	// The canceled waiter released its reference; the admin still holds the lock.
	waitCoordFixLockRefs(t, env.eng, env.lockKey, 1)

	release()
	select {
	case err := <-adminErr:
		if err != nil {
			t.Fatalf("admin compact after cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("admin compact hung after barrier release")
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A8: an unknown compact outcome is a hard failure that returns no statistics;
// the local binding is untouched.
func TestCoordFixCompactUnknownStatusChangesNothing(t *testing.T) {
	env := newCoordFixEnv(t)
	env.up.compactUnknown.Store(true)
	res, err := env.eng.CompactSession(t.Context(), coordFixCompactReq(env), env.cipher)
	if coordFixGatewayStatus(err) != http.StatusBadGateway {
		t.Fatalf("want 502 compact_unknown, result=%+v err=%v", res, err)
	}
	var ge *Error
	if errors.As(err, &ge) && ge.Code != "compact_unknown" {
		t.Fatalf("want compact_unknown code, got %v", err)
	}
	binding := env.getBinding(t)
	if binding.Conversation != coordFixDialog || binding.PendingJSON != "" {
		t.Fatalf("unknown compact changed local state: %+v", binding)
	}
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A6 functional slice of the budget scenario: 20 concurrent requests on one
// session (15 user turns + 5 admin compacts). Everything succeeds, the fake
// upstream never sees two in-flight calls for the session, and the lock table
// returns to its pre-test size. Latencies are logged for the budget run.
func TestCoordFixMixedLoadSerializesAndClearsLocks(t *testing.T) {
	env := newCoordFixEnv(t)
	const users, admins = 15, 5
	var wg sync.WaitGroup
	errCh := make(chan error, users+admins)
	queueCh := make(chan int64, users)
	latCh := make(chan time.Duration, admins)
	start := time.Now()
	for i := 0; i < users; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := env.userInput(fmt.Sprintf("вопрос №%d", i))
			if _, err := env.eng.Execute(context.Background(), in); err != nil {
				errCh <- err
				return
			}
			queueCh <- in.Trace.QueueMS
		}(i)
	}
	for i := 0; i < admins; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			if _, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher); err != nil {
				errCh <- err
				return
			}
			latCh <- time.Since(t0)
		}()
	}
	wg.Wait()
	close(errCh)
	close(queueCh)
	close(latCh)
	for err := range errCh {
		t.Fatalf("concurrent session operation failed: %v", err)
	}
	if peak := env.up.peakInFlight(); peak != 1 {
		t.Fatalf("upstream peak in-flight = %d, want 1: session ops are not strictly serialized", peak)
	}
	var adminLat []time.Duration
	for d := range latCh {
		adminLat = append(adminLat, d)
	}
	var queues []int64
	for q := range queueCh {
		queues = append(queues, q)
	}
	t.Logf("mixed 20/5 load total=%s admin latencies=%v user queue_ms=%v",
		time.Since(start).Round(time.Millisecond), adminLat, queues)
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
}

// A7: 200 consecutive admin operations leave no lock-table entries and keep
// live heap growth well below the 32MB budget.
func TestCoordFix200AdminOperationsLockTableAndHeap(t *testing.T) {
	env := newCoordFixEnv(t)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 200; i++ {
		res, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher)
		if err != nil {
			t.Fatalf("admin op %d: %v", i, err)
		}
		if res.Before == nil || res.After == nil {
			t.Fatalf("admin op %d returned missing statistics", i)
		}
		if n := coordFixLockLen(env.eng); n != 0 {
			t.Fatalf("lock table has %d entries after op %d", n, i)
		}
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)
	heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	sysDelta := int64(after.Sys) - int64(before.Sys)
	t.Logf("200 admin ops: HeapAlloc %d -> %d (delta %.2f MB), Sys delta %.2f MB, locks=%d",
		before.HeapAlloc, after.HeapAlloc, coordFixMB(heapDelta), coordFixMB(sysDelta), coordFixLockLen(env.eng))
	if heapDelta > 32<<20 {
		t.Fatalf("live heap grew by %.2f MB after 200 ops (budget 32MB)", coordFixMB(heapDelta))
	}
}

// TestCoordFixPerformanceBudgetStrict runs the exact acceptance budget when
// NAPARNIK_COORD_BUDGET=1 is set: 20 concurrent requests (5 admin) with P95
// limits, plus the 200-operation memory/lock-table check. It is opt-in so the
// normal `go test ./...` stays fast and deterministic.
func TestCoordFixPerformanceBudgetStrict(t *testing.T) {
	if os.Getenv("NAPARNIK_COORD_BUDGET") == "" {
		t.Skip("set NAPARNIK_COORD_BUDGET=1 to run the strict P95/memory budget")
	}
	env := newCoordFixEnv(t)
	const users, admins = 15, 5
	var wg sync.WaitGroup
	adminLat := make([]time.Duration, 0, admins)
	userQueue := make([]int64, 0, users)
	var mu sync.Mutex
	for i := 0; i < users; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := env.userInput(fmt.Sprintf("budget question %d", i))
			if _, err := env.eng.Execute(context.Background(), in); err != nil {
				t.Errorf("user %d: %v", i, err)
				return
			}
			mu.Lock()
			userQueue = append(userQueue, in.Trace.QueueMS)
			mu.Unlock()
		}(i)
	}
	for i := 0; i < admins; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			if _, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher); err != nil {
				t.Errorf("admin %d: %v", i, err)
				return
			}
			mu.Lock()
			adminLat = append(adminLat, time.Since(t0))
			mu.Unlock()
		}()
	}
	wg.Wait()
	assertCoordFixLockTableEmpty(t, env.eng, env.lockKey)

	adminP95 := coordFixP95Durations(adminLat)
	queueP95MS := coordFixP95Int64(userQueue)
	t.Logf("BUDGET admin P95=%s (limit 800ms); user queue P95=%dms (limit 2000ms)", adminP95, queueP95MS)
	if adminP95 > 800*time.Millisecond {
		t.Fatalf("admin P95 %s exceeds 800ms", adminP95)
	}
	if queueP95MS > 2000 {
		t.Fatalf("user queue P95 %dms exceeds 2000ms", queueP95MS)
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 200; i++ {
		if _, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher); err != nil {
			t.Fatalf("memory op %d: %v", i, err)
		}
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if coordFixLockLen(env.eng) != 0 {
		t.Fatalf("lock table entries=%d after 200 ops", coordFixLockLen(env.eng))
	}
	t.Logf("BUDGET 200 ops heap growth=%.2f MB (limit 32MB), locks=%d", coordFixMB(growth), coordFixLockLen(env.eng))
	if growth > 32<<20 {
		t.Fatalf("heap growth %.2f MB exceeds 32MB", coordFixMB(growth))
	}
}

func BenchmarkCoordFixAdminCompact(b *testing.B) {
	env := newCoordFixEnv(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := env.eng.CompactSession(context.Background(), coordFixCompactReq(env), env.cipher); err != nil {
			b.Fatal(err)
		}
	}
}

func coordFixCompactReq(e *coordFixEnv) SessionCompactRequest {
	return SessionCompactRequest{
		TokenID: e.tokenID, Protocol: "openai", SessionID: coordFixSession,
		Conversation: coordFixDialog,
	}
}

func coordFixLockLen(e *Engine) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.locks)
}

func indexCoordFixTag(tags []string, want string) int {
	for i, tag := range tags {
		if tag == want {
			return i
		}
	}
	return -1
}

func coordFixP95Durations(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	idx := int(float64(len(sorted)-1) * 0.95)
	return sorted[idx]
}

func coordFixP95Int64(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	idx := int(float64(len(sorted)-1) * 0.95)
	return sorted[idx]
}

func coordFixMB(v int64) float64 { return float64(v) / float64(1<<20) }

// sqlOpenSQLite opens a auxiliary connection to the same test database so a
// test can install/drop a failure-injecting trigger. The sqlite driver is
// registered by the store package's blank import (and re-imported above).
func sqlOpenSQLite(dbPath string) (*sql.DB, error) {
	dsn := "file:" + filepath.ToSlash(dbPath) + "?_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}
