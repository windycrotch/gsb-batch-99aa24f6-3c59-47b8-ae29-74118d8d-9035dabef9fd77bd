package ui

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"freud/internal/auth"
	"freud/internal/config"
	"freud/internal/db"
	"freud/internal/engine"
	"freud/internal/maintenance"
	"freud/internal/service"
	"freud/internal/syncer"
	"freud/internal/workflow"
)

func TestUIServerRoutesAndSecurity(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatalf("mkdir flows: %v", err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatalf("mkdir includes: %v", err)
	}

	flowYAML := `name: demo-flow
cron: "*/15 * * * *"
tasks:
  - id: step1
    runtime: python
    script: print("step1")
  - id: step2
    runtime: js
    depends_on: [step1]
    script: console.log("step2")
`
	if err := os.WriteFile(filepath.Join(flowsDir, "demo.yaml"), []byte(flowYAML), 0o644); err != nil {
		t.Fatalf("write flow: %v", err)
	}
	if err := os.WriteFile(filepath.Join(includesDir, "helper.py"), []byte("def hello():\n    return 'world'\n"), 0o644); err != nil {
		t.Fatalf("write include: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "secret.txt"), []byte("TOP_SECRET"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}

	store, err := db.Open(filepath.Join(tmp, "test.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	defJSON := `{"name":"demo-flow","cron":"*/15 * * * *","tasks":[{"id":"step1","runtime":"python"},{"id":"step2","runtime":"js","depends_on":["step1"]}]}`
	if err := store.CreateRunWithDefinition(ctx, "run-001", "demo-flow", defJSON); err != nil {
		t.Fatalf("CreateRunWithDefinition: %v", err)
	}
	tr1, err := store.CreateTaskRunWithMeta(ctx, "run-001", "step1", "python", "python:3.13-slim")
	if err != nil {
		t.Fatalf("CreateTaskRunWithMeta: %v", err)
	}
	if err := store.FinishTaskRun(ctx, tr1, db.StatusSuccess, 0, "step1 ok"); err != nil {
		t.Fatalf("FinishTaskRun: %v", err)
	}
	if err := store.FinishRun(ctx, "run-001", db.StatusSuccess); err != nil {
		t.Fatalf("FinishRun: %v", err)
	}
	if err := store.CreateRunWithParent(ctx, "child-001", "child-flow", "", "run-001", "step2"); err != nil {
		t.Fatalf("CreateRunWithParent: %v", err)
	}
	if err := store.FinishRun(ctx, "child-001", db.StatusSuccess); err != nil {
		t.Fatalf("FinishRun child: %v", err)
	}

	srv, err := NewServer(store, Config{
		Addr:        ":4321",
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	routes := []struct {
		path    string
		contain string
	}{
		{"/", "Next Scheduled Runs"},
		{"/partials/dashboard", "demo-flow"},
		{"/flows", "demo.yaml"},
		{"/flows/demo.yaml", `<span class="tok-type">print</span>`},
		{"/executions", "run-001"},
		{"/partials/executions?status=SUCCESS", "run-001"},
		{"/executions/run-001", "step1 ok"},
		{"/executions/run-001", "Triggered Subflows"},
		{"/executions/child-001", "/executions/run-001"},
		{"/partials/executions/run-001", "Task Execution Timeline"},
		{"/includes", "helper.py"},
		{"/includes?file=helper.py", `<span class="tok-kw">def</span>`},
		{"/static/htmx.min.js", "htmx"},
		{"/static/alpine.min.js", "Alpine"},
		{"/static/app.css", "--accent"},
	}

	for _, rt := range routes {
		req := httptest.NewRequest(http.MethodGet, rt.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s returned %d: %s", rt.path, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), rt.contain) {
			t.Fatalf("GET %s body missing %q", rt.path, rt.contain)
		}
	}

	// Verify path traversal on /includes does not expose files outside includes/.
	req := httptest.NewRequest(http.MethodGet, "/includes?file=../secret.txt", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET traversal returned %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "TOP_SECRET") || !strings.Contains(body, "invalid file path") {
		t.Fatalf("expected traversal rejection without secret leak, got:\n%s", body)
	}
}

func TestBuildDAGLayout(t *testing.T) {
	dag := BuildDAGLayout([]DAGTaskInput{
		{ID: "a", Runtime: "python", Status: "SUCCESS"},
		{ID: "b", Runtime: "js", DependsOn: []string{"a"}, Status: "FAILED"},
		{ID: "c", Runtime: "shell", DependsOn: []string{"a"}, Status: "PENDING"},
		{ID: "d", Runtime: "python", DependsOn: []string{"b", "c"}, Status: "PENDING"},
	})
	if len(dag.Nodes) != 4 {
		t.Fatalf("expected 4 nodes, got %d", len(dag.Nodes))
	}
	if len(dag.Edges) != 4 {
		t.Fatalf("expected 4 edges, got %d", len(dag.Edges))
	}
	if dag.Width <= 0 || dag.Height <= 0 {
		t.Fatalf("invalid dimensions %dx%d", dag.Width, dag.Height)
	}
}

type mockAsyncRunner struct {
	store       *db.Store
	seq         int
	capturedEnv map[string]string
}

func (m *mockAsyncRunner) StartAsync(ctx context.Context, wf *workflow.Workflow) (string, <-chan error, error) {
	m.seq++
	m.capturedEnv = engine.RunEnvFromContext(ctx)
	runID := "ui-run-001"
	if m.seq > 1 {
		runID = fmt.Sprintf("ui-run-%03d", m.seq)
	}
	if err := m.store.CreateRunWithDefinition(ctx, runID, wf.Name, ""); err != nil {
		return "", nil, err
	}
	ch := make(chan error, 1)
	ch <- nil
	close(ch)
	return runID, ch, nil
}

func TestUIRunFlowNowAndRedirect(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatalf("mkdir flows: %v", err)
	}
	flowYAML := "name: manual-flow\ntasks:\n  - id: step1\n    runtime: python\n    script: print(1)\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "manual.yaml"), []byte(flowYAML), 0o644); err != nil {
		t.Fatalf("write flow: %v", err)
	}

	store, err := db.Open(filepath.Join(tmp, "test.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	srv, err := NewServer(store, Config{
		FlowsDir: flowsDir,
		Runner:   &mockAsyncRunner{store: store},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	// Flow detail page must render the Run Now button.
	detailReq := httptest.NewRequest(http.MethodGet, "/flows/manual.yaml", nil)
	detailRec := httptest.NewRecorder()
	h.ServeHTTP(detailRec, detailReq)
	if detailRec.Code != http.StatusOK || !strings.Contains(detailRec.Body.String(), `/flows/manual.yaml/run`) {
		t.Fatalf("expected Run Now form on flow detail, code=%d", detailRec.Code)
	}

	// POST /flows/manual.yaml/run must redirect 303 to /executions/<runID>.
	runReq := httptest.NewRequest(http.MethodPost, "/flows/manual.yaml/run", nil)
	runRec := httptest.NewRecorder()
	h.ServeHTTP(runRec, runReq)
	if runRec.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 See Other, got %d: %s", runRec.Code, runRec.Body.String())
	}
	loc := runRec.Header().Get("Location")
	if loc != "/executions/ui-run-001" {
		t.Fatalf("expected redirect to /executions/ui-run-001, got %q", loc)
	}

	srv.Wait()

	// Immediately following the redirect must return 200 OK.
	execReq := httptest.NewRequest(http.MethodGet, loc, nil)
	execRec := httptest.NewRecorder()
	h.ServeHTTP(execRec, execReq)
	if execRec.Code != http.StatusOK || !strings.Contains(execRec.Body.String(), "manual-flow") {
		t.Fatalf("expected 200 OK on %s, got %d", loc, execRec.Code)
	}
}

type mockKillRunner struct {
	store    *db.Store
	killedID string
}

func (m *mockKillRunner) StartAsync(_ context.Context, _ *workflow.Workflow) (string, <-chan error, error) {
	ch := make(chan error, 1)
	close(ch)
	return "unused", ch, nil
}

func (m *mockKillRunner) Kill(runID string) error {
	if runID != "run-live-1" {
		return engine.ErrRunNotActive
	}
	m.killedID = runID
	return m.store.FinishRun(context.Background(), runID, db.StatusKilled)
}

func TestUIKillExecution(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatalf("mkdir flows: %v", err)
	}

	store, err := db.Open(filepath.Join(tmp, "test.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	if err := store.CreateRun(context.Background(), "run-live-1", "kill-demo"); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	kr := &mockKillRunner{store: store}
	srv, err := NewServer(store, Config{
		FlowsDir: flowsDir,
		Runner:   kr,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	// Running execution detail page must show the Kill Run button.
	getReq := httptest.NewRequest(http.MethodGet, "/executions/run-live-1", nil)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), `/executions/run-live-1/kill`) {
		t.Fatalf("expected Kill Run button on running execution, code=%d", getRec.Code)
	}

	// HTMX POST /executions/{id}/kill should invoke Kill and render updated KILLED status.
	killReq := httptest.NewRequest(http.MethodPost, "/executions/run-live-1/kill", nil)
	killReq.Header.Set("HX-Request", "true")
	killRec := httptest.NewRecorder()
	h.ServeHTTP(killRec, killReq)
	if killRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from HTMX kill, got %d: %s", killRec.Code, killRec.Body.String())
	}
	if kr.killedID != "run-live-1" || !strings.Contains(killRec.Body.String(), "KILLED") {
		t.Fatalf("expected killedID=run-live-1 and KILLED badge, got killedID=%q body=%s", kr.killedID, killRec.Body.String())
	}

	// Filtering /executions by status=KILLED returns the killed run.
	listReq := httptest.NewRequest(http.MethodGet, "/executions?status=KILLED", nil)
	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK || !strings.Contains(listRec.Body.String(), "run-live-1") {
		t.Fatalf("expected run-live-1 in KILLED filter, code=%d", listRec.Code)
	}

	// Unknown execution ID returns 404.
	missingReq := httptest.NewRequest(http.MethodPost, "/executions/no-such-run/kill", nil)
	missingRec := httptest.NewRecorder()
	h.ServeHTTP(missingRec, missingReq)
	if missingRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown run kill, got %d", missingRec.Code)
	}
}

func TestUIAuthSetupLoginUsersAndAudit(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "auth.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	kr := &mockKillRunner{store: store}
	srv, err := NewServer(store, Config{
		Addr:        ":4321",
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		Runner:      kr,
		EnableAuth:  true,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	// 1. Before an admin exists, GET / redirects to /setup.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/setup" {
		t.Fatalf("expected 303 -> /setup, got %d %q", rec.Code, rec.Header().Get("Location"))
	}

	// 2. Complete initial setup at POST /setup -> creates admin and sets session cookie.
	setupForm := url.Values{
		"username":         {"admin"},
		"password":         {"supersecret12"},
		"confirm_password": {"supersecret12"},
	}
	req = httptest.NewRequest(http.MethodPost, "/setup", strings.NewReader(setupForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/" {
		t.Fatalf("expected 303 -> / after setup, got %d %q", rec.Code, rec.Header().Get("Location"))
	}
	var adminCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookieName {
			adminCookie = c
			break
		}
	}
	if adminCookie == nil || adminCookie.Value == "" {
		t.Fatal("expected session cookie after setup")
	}

	// 3. Unauthenticated requests now redirect to /login.
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("expected 303 -> /login when unauthenticated, got %d %q", rec.Code, rec.Header().Get("Location"))
	}

	// 4. Admin creates a regular user 'alice'.
	createUserForm := url.Values{
		"username": {"alice"},
		"password": {"alicepass123"},
	}
	req = httptest.NewRequest(http.MethodPost, "/users", strings.NewReader(createUserForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || !strings.HasPrefix(rec.Header().Get("Location"), "/audit") {
		t.Fatalf("expected 303 -> /audit after user creation, got %d %q", rec.Code, rec.Header().Get("Location"))
	}

	// 5. Log in as alice via POST /login.
	loginForm := url.Values{
		"username": {"alice"},
		"password": {"alicepass123"},
	}
	req = httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(loginForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/" {
		t.Fatalf("expected 303 -> / on alice login, got %d %q", rec.Code, rec.Header().Get("Location"))
	}
	var aliceCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookieName {
			aliceCookie = c
			break
		}
	}
	if aliceCookie == nil || aliceCookie.Value == "" {
		t.Fatal("expected session cookie for alice")
	}

	// 6. Regular user cannot create users (403 Forbidden), but can view /audit and kill runs.
	forbiddenForm := url.Values{"username": {"bob"}, "password": {"bobpass123"}}
	req = httptest.NewRequest(http.MethodPost, "/users", strings.NewReader(forbiddenForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(aliceCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin user creation, got %d", rec.Code)
	}

	ctx := context.Background()
	if err := store.CreateRunFull(ctx, "run-live-1", "demo-flow", "", "", "", "alice"); err != nil {
		t.Fatalf("CreateRunFull: %v", err)
	}

	// Alice kills the run -> recorded as FLOW_KILL in audit log.
	req = httptest.NewRequest(http.MethodPost, "/executions/run-live-1/kill", nil)
	req.AddCookie(aliceCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 after kill, got %d", rec.Code)
	}

	// Executions page shows TriggeredBy 'alice'.
	req = httptest.NewRequest(http.MethodGet, "/executions", nil)
	req.AddCookie(aliceCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "alice") {
		t.Fatalf("expected /executions to include triggered_by alice, code=%d", rec.Code)
	}

	// /audit page shows SETUP_ADMIN, USER_CREATED, LOGIN, and FLOW_KILL events.
	req = httptest.NewRequest(http.MethodGet, "/audit", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /audit, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"SETUP_ADMIN", "USER_CREATED", "LOGIN", "FLOW_KILL", "alice", "admin"} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected /audit page to contain %q", want)
		}
	}

	// Logout clears session.
	req = httptest.NewRequest(http.MethodPost, "/logout", nil)
	req.AddCookie(aliceCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("expected 303 -> /login after logout, got %d", rec.Code)
	}

	// Old alice cookie is no longer valid.
	req = httptest.NewRequest(http.MethodGet, "/flows", nil)
	req.AddCookie(aliceCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("expected invalidated session to redirect to /login, got %d", rec.Code)
	}
}

func TestRESTAPIAuthTokensAndEndpoints(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	flowYAML := `name: api-flow
cron: "*/10 * * * *"
tasks:
  - id: ping
    runtime: python
    script: print("ok")
`
	if err := os.WriteFile(filepath.Join(flowsDir, "api.yaml"), []byte(flowYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "restapi.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	kr := &mockKillRunner{store: store}
	srv, err := NewServer(store, Config{
		Addr:        ":4321",
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		Runner:      kr,
		EnableAuth:  true,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	// 1. /api/v1/health is public and reports setup_required=true before /setup.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/health", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"setup_required": true`) {
		t.Fatalf("unexpected health before setup: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// Protected API endpoints return 409 JSON (not HTML redirect) before initial admin exists.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/flows", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "/setup") {
		t.Fatalf("expected 409 JSON before setup, got %d %s", rec.Code, rec.Body.String())
	}

	// 2. Run /setup as admin and verify /api/v1/flows rejects unauthenticated calls with 401 JSON.
	setupForm := url.Values{
		"username":         {"admin"},
		"password":         {"adminpass12"},
		"confirm_password": {"adminpass12"},
	}
	req = httptest.NewRequest(http.MethodPost, "/setup", strings.NewReader(setupForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("setup failed: %d", rec.Code)
	}
	var adminCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookieName {
			adminCookie = c
			break
		}
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/flows", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("expected 401 JSON without credentials, got %d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}

	// 3. Create an admin API token via POST /api/v1/tokens (using session cookie).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/tokens", strings.NewReader(`{"name":"admin-cli","scope":"write"}`))
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 creating admin token, got %d: %s", rec.Code, rec.Body.String())
	}
	var tokResp struct {
		Token string       `json:"token"`
		Meta  apiTokenView `json:"meta"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tokResp); err != nil || !strings.HasPrefix(tokResp.Token, "frd_") {
		t.Fatalf("unexpected token response: err=%v body=%s", err, rec.Body.String())
	}

	// 4. Use Bearer token to create member 'ci' and check /api/v1/me, /api/v1/flows, /api/v1/flows/api.yaml.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/users", strings.NewReader(`{"username":"ci","password":"cipass123","is_admin":false}`))
	req.Header.Set("Authorization", "Bearer "+tokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 creating user via API, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/flows/api.yaml", nil)
	req.Header.Set("Authorization", "Bearer "+tokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"name": "api-flow"`) {
		t.Fatalf("expected 200 flow detail JSON, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. Log in as 'ci' via /login, create a UI token at POST /tokens, then trigger & kill a run via API.
	loginForm := url.Values{"username": {"ci"}, "password": {"cipass123"}}
	req = httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(loginForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var ciCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookieName {
			ciCookie = c
			break
		}
	}

	req = httptest.NewRequest(http.MethodPost, "/tokens", strings.NewReader(url.Values{"name": {"ci-runner"}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(ciCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "frd_") {
		t.Fatalf("expected /tokens to render one-time raw token, got %d", rec.Code)
	}

	// Create a second token via API for 'ci' so we can capture raw value cleanly in JSON.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/tokens", strings.NewReader(`{"name":"ci-json","scope":"write"}`))
	req.AddCookie(ciCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var ciTokResp struct {
		Token string       `json:"token"`
		Meta  apiTokenView `json:"meta"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ciTokResp); err != nil {
		t.Fatalf("parse ci token response: %v", err)
	}

	// Member cannot create users via API (403).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/users", strings.NewReader(`{"username":"bob","password":"bobpass123"}`))
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 creating user as non-admin via API, got %d", rec.Code)
	}

	// Trigger flow run as 'ci' via Bearer token.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/flows/api.yaml/run", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"triggered_by": "ci"`) {
		t.Fatalf("expected 202 run response triggered by ci, got %d: %s", rec.Code, rec.Body.String())
	}
	srv.Wait()

	// Seed active run 'run-live-1' and verify execution detail + kill via API.
	if err := store.CreateRunFull(context.Background(), "run-live-1", "api-flow", "", "", "", "ci"); err != nil {
		t.Fatal(err)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/executions/run-live-1", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"triggered_by": "ci"`) {
		t.Fatalf("expected 200 execution detail, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/executions/run-live-1/kill", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status": "KILLED"`) {
		t.Fatalf("expected 200 KILLED response, got %d: %s", rec.Code, rec.Body.String())
	}

	// Audit log endpoint includes source="api" and token metadata.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/audit?action=FLOW_RUN", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"source": "api"`) || !strings.Contains(rec.Body.String(), "token=ci-json") {
		t.Fatalf("expected API audit log entry, got %d: %s", rec.Code, rec.Body.String())
	}

	// Protected HTTP MCP endpoint (/mcp) requires auth, then executes tools as the token user.
	req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /mcp, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_flows","arguments":{}}}`))
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "api-flow") {
		t.Fatalf("expected 200 list_flows on authenticated /mcp, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api", nil)
	req.AddCookie(ciCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/api/v1/flows/{file}/run") || !strings.Contains(rec.Body.String(), "ci-runner") {
		t.Fatalf("expected /api page with endpoints and token list, got %d", rec.Code)
	}

	// Verify API pagination (offset & total & has_more) and Web UI pagination across >50 runs.
	for i := 0; i < 55; i++ {
		id := fmt.Sprintf("bulk-run-%03d", i)
		if err := store.CreateRunFull(context.Background(), id, "bulk-flow", "", "", "", "ci"); err != nil {
			t.Fatal(err)
		}
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/executions?q=bulk&limit=10&offset=50", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"total": 55`) || !strings.Contains(rec.Body.String(), `"has_more": false`) {
		t.Fatalf("unexpected paginated API executions response: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/executions?q=bulk&page=2", nil)
	req.AddCookie(ciCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Showing 51–55 of 55") || !strings.Contains(rec.Body.String(), "Page 2/2") {
		t.Fatalf("expected Web UI /executions page 2 summary, got code=%d body=%s", rec.Code, rec.Body.String())
	}

	// Revoking token immediately invalidates Bearer auth.
	req = httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/v1/tokens/%d", ciTokResp.Meta.ID), nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 revoking own token, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/me", nil)
	req.Header.Set("Authorization", "Bearer "+ciTokResp.Token)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after token revoked, got %d", rec.Code)
	}
}

func runGitCmdForTest(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Freud Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Freud Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func TestUIAndWebhookGitSync(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	tmp := t.TempDir()
	bareRepo := filepath.Join(tmp, "remote.git")
	workRepo := filepath.Join(tmp, "work")
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")

	runGitCmdForTest(t, tmp, "init", "--bare", bareRepo)
	runGitCmdForTest(t, tmp, "clone", bareRepo, workRepo)
	runGitCmdForTest(t, workRepo, "checkout", "-b", "main")
	if err := os.MkdirAll(filepath.Join(workRepo, "flows"), 0o755); err != nil {
		t.Fatal(err)
	}
	flowYAML := "name: synced-flow\ntasks:\n  - id: s1\n    runtime: python\n    script: print(1)\n"
	if err := os.WriteFile(filepath.Join(workRepo, "flows", "synced.yaml"), []byte(flowYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmdForTest(t, workRepo, "add", "-A")
	runGitCmdForTest(t, workRepo, "commit", "-m", "add synced flow")
	runGitCmdForTest(t, workRepo, "push", "-u", "origin", "main")

	store, err := db.Open(filepath.Join(tmp, "uisync.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cfg := config.Default()
	cfg.FlowsDir = flowsDir
	cfg.IncludesDir = includesDir
	cfg.Sync = config.SyncConfig{
		Enabled:       true,
		Repo:          bareRepo,
		Branch:        "main",
		Interval:      "10m",
		CacheDir:      filepath.Join(tmp, "cache"),
		FlowsPath:     config.StringList{"flows"},
		WebhookSecret: "hook-secret-123",
	}
	gitSyncer, err := syncer.New(store, cfg)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		EnableAuth:  false,
		Syncer:      gitSyncer,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// 1. /flows renders Git Sync card and Sync Now button.
	req := httptest.NewRequest(http.MethodGet, "/flows", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Git Sync") || !strings.Contains(rec.Body.String(), "/flows/sync") {
		t.Fatalf("expected Git Sync card on /flows, code=%d", rec.Code)
	}

	// 2. Reject invalid webhook signature with 401.
	req = httptest.NewRequest(http.MethodPost, "/webhooks/sync", strings.NewReader(`{"ref":"refs/heads/main"}`))
	req.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on bad webhook signature, got %d", rec.Code)
	}

	// 3. Non-target branch webhook is safely ignored with 200.
	otherBody := []byte(`{"ref":"refs/heads/feature"}`)
	macOther := hmac.New(sha256.New, []byte("hook-secret-123"))
	_, _ = macOther.Write(otherBody)
	req = httptest.NewRequest(http.MethodPost, "/webhooks/sync", strings.NewReader(string(otherBody)))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(macOther.Sum(nil)))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ignored": true`) {
		t.Fatalf("expected ignored response for non-target branch, code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Valid GitHub webhook pulls flow and creates a git-sync execution + audit entry.
	mainBody := []byte(`{"ref":"refs/heads/main"}`)
	macMain := hmac.New(sha256.New, []byte("hook-secret-123"))
	_, _ = macMain.Write(mainBody)
	req = httptest.NewRequest(http.MethodPost, "/webhooks/sync", strings.NewReader(string(mainBody)))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(macMain.Sum(nil)))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"changed": true`) || !strings.Contains(rec.Body.String(), `"synced.yaml"`) {
		t.Fatalf("expected webhook sync success, code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 5. GET /api/v1/flows/sync and POST /flows/sync work.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/flows/sync", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"webhook_enabled": true`) {
		t.Fatalf("unexpected /api/v1/flows/sync status: code=%d body=%s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/flows/sync", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || !strings.HasPrefix(rec.Header().Get("Location"), "/flows?sync_msg=") {
		t.Fatalf("expected redirect with sync_msg after POST /flows/sync, got %d %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestUIMaintenancePageAndAPI(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	wsDir := filepath.Join(tmp, "workspaces")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "maint_ui.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	adminHash, _ := auth.HashPassword("adminpass12")
	memberHash, _ := auth.HashPassword("memberpass12")
	_, _ = store.CreateUser(ctx, "admin", adminHash, true)
	_, _ = store.CreateUser(ctx, "member", memberHash, false)

	maintSvc, err := maintenance.New(store, wsDir, config.RetentionConfig{
		Interval:       "6h",
		RunsDays:       30,
		WorkspacesDays: 7,
		AuditDays:      90,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		EnableAuth:  true,
		Maintenance: maintSvc,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	loginAs := func(user, pass string) *http.Cookie {
		form := url.Values{"username": {user}, "password": {pass}}
		req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		for _, c := range rec.Result().Cookies() {
			if c.Name == sessionCookieName {
				return c
			}
		}
		t.Fatalf("missing session cookie for %s", user)
		return nil
	}

	adminCookie := loginAs("admin", "adminpass12")
	memberCookie := loginAs("member", "memberpass12")

	// Member can inspect storage stats on /maintenance and GET /api/v1/maintenance, but cannot mutate settings or run cleanup.
	req := httptest.NewRequest(http.MethodGet, "/maintenance", nil)
	req.AddCookie(memberCookie)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Retention Policy") {
		t.Fatalf("expected 200 on /maintenance for member, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/maintenance/settings", strings.NewReader(url.Values{"runs_days": {"10"}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(memberCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin saving retention policy, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/cleanup", nil)
	req.AddCookie(memberCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin POST /api/v1/maintenance/cleanup, got %d", rec.Code)
	}

	// Admin updates retention policy, runs cleanup, inspects JSON API, and resets to config defaults.
	saveForm := url.Values{
		"runs_days":       {"15"},
		"workspaces_days": {"3"},
		"audit_days":      {"45"},
		"vacuum_sqlite":   {"1"},
	}
	req = httptest.NewRequest(http.MethodPost, "/maintenance/settings", strings.NewReader(saveForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || !strings.HasPrefix(rec.Header().Get("Location"), "/maintenance?msg=") {
		t.Fatalf("expected redirect with flash after saving retention policy, got %d %q", rec.Code, rec.Header().Get("Location"))
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/maintenance", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"runs_days": 15`) || !strings.Contains(rec.Body.String(), `"using_ui_overrides": true`) {
		t.Fatalf("unexpected GET /api/v1/maintenance: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/cleanup", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"trigger": "api"`) {
		t.Fatalf("unexpected POST /api/v1/maintenance/cleanup: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/maintenance/reset", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 after reset, got %d", rec.Code)
	}
	pol, overridden, _ := maintSvc.ResolvePolicy(ctx)
	if overridden || pol.RunsDays != 30 {
		t.Fatalf("expected policy reverted to config default 30d, got pol=%+v overridden=%v", pol, overridden)
	}
}

func TestAgentContextIncludesAndSpecAPI(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(includesDir, "helper.py"), []byte("SECRET_KEY_USAGE = 'ok'\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "agent_api.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	eng := engine.New(store, nil, filepath.Join(tmp, "ws"))
	eng.SetEnv(map[string]string{
		"API_KEY":  "SUPER_SECRET_ENV_VALUE",
		"ENV_NAME": "production",
	})

	srv, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		EnableAuth:  false,
		Runner:      eng,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// 1. /api/v1/spec returns workflow specification (JSON & raw markdown).
	req := httptest.NewRequest(http.MethodGet, "/api/v1/spec", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Freud Workflow YAML Specification") {
		t.Fatalf("unexpected /api/v1/spec: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. /api/v1/context returns ONLY sorted env_keys names and NEVER values.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/context", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, `"API_KEY"`) || !strings.Contains(body, `"ENV_NAME"`) ||
		strings.Contains(body, "SUPER_SECRET_ENV_VALUE") || strings.Contains(body, "production") {
		t.Fatalf("unexpected or leaky /api/v1/context: code=%d body=%s", rec.Code, body)
	}

	// 3. /api/v1/includes and /api/v1/includes/{path...} list and read shared files safely.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/includes", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "helper.py") {
		t.Fatalf("unexpected /api/v1/includes: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/includes/helper.py", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "SECRET_KEY_USAGE") {
		t.Fatalf("unexpected /api/v1/includes/helper.py: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/includes/..%2Fagent_api.db", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on include traversal, got %d", rec.Code)
	}

	// 4. POST /api/v1/flows/validate checks drafts without creating files.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/flows/validate", strings.NewReader(`{"yaml":"name: check-flow\ntasks:\n  - id: s1\n    runtime: python\n    script: print(1)"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"valid": true`) {
		t.Fatalf("expected 200 valid flow draft, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/flows/validate", strings.NewReader(`{"yaml":"name: bad\ntasks: []"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), `"valid": false`) {
		t.Fatalf("expected 422 invalid flow draft, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestAgentMadnessAndTokenScopesAPI(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	baseYAML := "name: base\ntasks:\n  - id: s1\n    runtime: python\n    script: print(1)\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "base.yaml"), []byte(baseYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "madness_api.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	hash, err := auth.HashPassword("secret123")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUser(context.Background(), "alice", hash, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUser(context.Background(), "bob", hash, false); err != nil {
		t.Fatal(err)
	}

	issueToken := func(username, name, scope string) string {
		raw, prefix, h, err := auth.NewAPIToken()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CreateAPITokenWithScope(context.Background(), username, name, prefix, h, scope); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	aliceRead := issueToken("alice", "alice-read", auth.TokenScopeRead)
	aliceRun := issueToken("alice", "alice-run", auth.TokenScopeRun)
	aliceWrite := issueToken("alice", "alice-write", auth.TokenScopeWrite)
	bobWrite := issueToken("bob", "bob-write", auth.TokenScopeWrite)

	doReq := func(h http.Handler, method, target, token, body string) *httptest.ResponseRecorder {
		var rBody *strings.Reader
		if body != "" {
			rBody = strings.NewReader(body)
		} else {
			rBody = strings.NewReader("")
		}
		req := httptest.NewRequest(method, target, rBody)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. agent_madness=false by default: writes denied with 403.
	srvOff, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		EnableAuth:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := doReq(srvOff.Handler(), http.MethodGet, "/api/v1/context", aliceRead, "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"agent_madness": false`) || !strings.Contains(rec.Body.String(), `"writable_flows": false`) {
		t.Fatalf("unexpected context when agent_madness=false: %d %s", rec.Code, rec.Body.String())
	}
	for _, tc := range []struct{ m, p, b string }{
		{http.MethodPut, "/api/v1/flows/new.yaml", `{"yaml":"name: x\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)"}`},
		{http.MethodDelete, "/api/v1/flows/base.yaml", ""},
		{http.MethodPut, "/api/v1/includes/a.py", `{"content":"x=1"}`},
		{http.MethodDelete, "/api/v1/includes/a.py", ""},
	} {
		rec = doReq(srvOff.Handler(), tc.m, tc.p, aliceWrite, tc.b)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for %s %s with agent_madness=false, got %d: %s", tc.m, tc.p, rec.Code, rec.Body.String())
		}
	}

	// 2. Git sync enabled: writes blocked with 409 Conflict even when agent_madness=true.
	syncCfg := config.Default()
	syncCfg.FlowsDir = flowsDir
	syncCfg.IncludesDir = includesDir
	syncCfg.Sync = config.SyncConfig{
		Enabled: true,
		Repo:    filepath.Join(tmp, "repo.git"),
		Branch:  "main",
	}
	gitSyncer, err := syncer.New(store, syncCfg)
	if err != nil {
		t.Fatal(err)
	}
	srvSync, err := NewServer(store, Config{
		FlowsDir:     flowsDir,
		IncludesDir:  includesDir,
		EnableAuth:   true,
		AgentMadness: true,
		Syncer:       gitSyncer,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec = doReq(srvSync.Handler(), http.MethodPut, "/api/v1/flows/new.yaml", aliceWrite, `{"yaml":"name: x\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when git sync is active, got %d: %s", rec.Code, rec.Body.String())
	}
	rec = doReq(srvSync.Handler(), http.MethodPut, "/api/v1/includes/a.py", aliceWrite, `{"content":"x=1"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on include when git sync is active, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. agent_madness=true without Git sync: verify scopes, admin RBAC, REST + HTTP MCP CRUD, audit.
	runner := &mockAsyncRunner{store: store}
	srvOn, err := NewServer(store, Config{
		FlowsDir:     flowsDir,
		IncludesDir:  includesDir,
		EnableAuth:   true,
		AgentMadness: true,
		Runner:       runner,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srvOn.Wait)
	h := srvOn.Handler()

	// Scopes check:
	if rec := doReq(h, http.MethodGet, "/api/v1/tokens", aliceRead, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"scope": "read"`) {
		t.Fatalf("expected GET /api/v1/tokens with scope, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/run", aliceRead, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("expected read token blocked from /run with 403, got %d", rec.Code)
	}
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/run", aliceRun, ""); rec.Code != http.StatusAccepted {
		t.Fatalf("expected run token allowed on /run with 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodPost, "/api/v1/tokens", aliceRun, `{"name":"extra","scope":"read"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected run token blocked from creating tokens via API with 403, got %d", rec.Code)
	}
	if rec := doReq(h, http.MethodPut, "/api/v1/flows/x.yaml", aliceRun, `{"yaml":"name: x\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected run token blocked from PUT flow with 403, got %d", rec.Code)
	}
	if rec := doReq(h, http.MethodPost, "/api/v1/tokens", aliceWrite, `{"name":"scoped-check","scope":"read"}`); rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"scope": "read"`) {
		t.Fatalf("expected write token to issue read token, got %d: %s", rec.Code, rec.Body.String())
	}

	// Non-admin with write token must still get 403.
	if rec := doReq(h, http.MethodPut, "/api/v1/flows/bob.yaml", bobWrite, `{"yaml":"name: bob\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected non-admin write token 403, got %d: %s", rec.Code, rec.Body.String())
	}

	// Invalid YAML rejected with 400 and does not touch disk.
	if rec := doReq(h, http.MethodPut, "/api/v1/flows/bad.yaml", aliceWrite, `{"yaml":"name: bad\ntasks: []"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid YAML save, got %d: %s", rec.Code, rec.Body.String())
	}

	// Flow create -> update -> read -> delete
	flowPayload := `{"yaml":"name: created-via-api\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n"}`
	if rec := doReq(h, http.MethodPut, "/api/v1/flows/created.yaml", aliceWrite, flowPayload); rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on PUT flow create, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodPut, "/api/v1/flows/created.yaml", aliceWrite, flowPayload); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on PUT flow update, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/flows/created.yaml", aliceRead, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on GET created flow, got %d", rec.Code)
	}
	if rec := doReq(h, http.MethodDelete, "/api/v1/flows/created.yaml", aliceWrite, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on DELETE flow, got %d: %s", rec.Code, rec.Body.String())
	}

	// Include create -> update -> read -> delete
	if rec := doReq(h, http.MethodPut, "/api/v1/includes/sub/helper.py", aliceWrite, `{"content":"VAL = 1\n"}`); rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on PUT include create, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodPut, "/api/v1/includes/sub/helper.py", aliceWrite, `{"content":"VAL = 2\n"}`); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on PUT include update, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/includes/sub/helper.py", aliceRead, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "VAL = 2") {
		t.Fatalf("expected updated include content, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodDelete, "/api/v1/includes/sub/helper.py", aliceWrite, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on DELETE include, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/includes/sub/helper.py", aliceRead, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after DELETE include, got %d", rec.Code)
	}

	// HTTP /mcp honors scopes & agent_madness too.
	mcpSaveBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"save_include","arguments":{"path":"via_mcp.py","content":"X=1"}}}`
	compact := func(s string) string { return strings.ReplaceAll(s, " ", "") }
	rec = doReq(h, http.MethodPost, "/mcp", aliceRead, mcpSaveBody)
	if rec.Code != http.StatusOK || !strings.Contains(compact(rec.Body.String()), `"isError":true`) {
		t.Fatalf("expected HTTP MCP save_include with read token to return tool error, got %d: %s", rec.Code, rec.Body.String())
	}
	rec = doReq(h, http.MethodPost, "/mcp", aliceWrite, mcpSaveBody)
	if rec.Code != http.StatusOK || strings.Contains(compact(rec.Body.String()), `"isError":true`) {
		t.Fatalf("expected HTTP MCP save_include with admin write token to succeed, got %d: %s", rec.Code, rec.Body.String())
	}

	for _, action := range []string{"FLOW_SAVED", "FLOW_DELETED", "INCLUDE_SAVED", "INCLUDE_DELETED"} {
		logs, _, err := store.ListAuditLogsPage(context.Background(), db.AuditQuery{Action: action, Limit: 10})
		if err != nil || len(logs) == 0 {
			t.Fatalf("expected audit log entry for %s, err=%v len=%d", action, err, len(logs))
		}
	}

	// Per-run env via REST API and Dream UI /flows & /flows/{file}.
	// 1) Invalid key rejected with 400 in API.
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/run", aliceRun, `{"env":{"1BAD":"x"}}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid per-run env key, got %d: %s", rec.Code, rec.Body.String())
	}
	// 2) Valid per-run env passed via REST API: runner receives values, audit records only env_keys.
	rec = doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/run", aliceRun, `{"env":{"TARGET_DATE":"2026-11-20","API_TOK":"supersecret"}}`)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"API_TOK"`) || !strings.Contains(rec.Body.String(), `"TARGET_DATE"`) || strings.Contains(rec.Body.String(), "supersecret") {
		t.Fatalf("unexpected 202 response for per-run env API: %d %s", rec.Code, rec.Body.String())
	}
	if runner.capturedEnv["TARGET_DATE"] != "2026-11-20" || runner.capturedEnv["API_TOK"] != "supersecret" {
		t.Fatalf("runner did not receive API per-run env: %+v", runner.capturedEnv)
	}
	// 3) Dream UI /flows and /flows/base.yaml render manual parameter controls & accept form env_key/env_val.
	formBody := url.Values{
		"username": {"alice"},
		"password": {"secret123"},
	}
	loginReq := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(formBody.Encode()))
	loginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, loginReq)
	var aliceCookie *http.Cookie
	for _, c := range loginRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			aliceCookie = c
			break
		}
	}
	for _, p := range []string{"/flows", "/flows/base.yaml"} {
		pageReq := httptest.NewRequest(http.MethodGet, p, nil)
		pageReq.AddCookie(aliceCookie)
		pageRec := httptest.NewRecorder()
		h.ServeHTTP(pageRec, pageReq)
		if pageRec.Code != http.StatusOK || !strings.Contains(pageRec.Body.String(), `name="env_key"`) {
			t.Fatalf("expected per-run env form on %s, got %d", p, pageRec.Code)
		}
	}
	badForm := url.Values{"env_key": {"BAD-KEY"}, "env_val": {"x"}, "return_to": {"flows"}}
	uiBadReq := httptest.NewRequest(http.MethodPost, "/flows/base.yaml/run", strings.NewReader(badForm.Encode()))
	uiBadReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	uiBadReq.AddCookie(aliceCookie)
	uiBadRec := httptest.NewRecorder()
	h.ServeHTTP(uiBadRec, uiBadReq)
	if uiBadRec.Code != http.StatusSeeOther || !strings.Contains(uiBadRec.Header().Get("Location"), "/flows?err=") {
		t.Fatalf("expected redirect with err for invalid form env_key, got %d loc=%s", uiBadRec.Code, uiBadRec.Header().Get("Location"))
	}

	goodForm := url.Values{"env_key": {"RUN_DATE", "TOKEN"}, "env_val": {"2026-11-21", "ui-secret-val"}}
	uiRunReq := httptest.NewRequest(http.MethodPost, "/flows/base.yaml/run", strings.NewReader(goodForm.Encode()))
	uiRunReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	uiRunReq.AddCookie(aliceCookie)
	uiRunRec := httptest.NewRecorder()
	h.ServeHTTP(uiRunRec, uiRunReq)
	if uiRunRec.Code != http.StatusSeeOther || !strings.HasPrefix(uiRunRec.Header().Get("Location"), "/executions/") {
		t.Fatalf("expected 303 redirect to execution on UI manual run with env, got %d loc=%s", uiRunRec.Code, uiRunRec.Header().Get("Location"))
	}
	if runner.capturedEnv["RUN_DATE"] != "2026-11-21" || runner.capturedEnv["TOKEN"] != "ui-secret-val" {
		t.Fatalf("runner did not receive UI per-run env: %+v", runner.capturedEnv)
	}
	runLogs, _, err := store.ListAuditLogsPage(context.Background(), db.AuditQuery{Action: "FLOW_RUN", Limit: 5})
	if err != nil || len(runLogs) == 0 || !strings.Contains(runLogs[0].Details.String, "env_keys=RUN_DATE,TOKEN") || strings.Contains(runLogs[0].Details.String, "ui-secret-val") {
		t.Fatalf("unexpected FLOW_RUN audit details after UI env run: %+v err=%v", runLogs, err)
	}

	// Pause / resume flow toggle: disables cron schedule only, manual runs remain enabled.
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/pause", aliceRead, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read token on pause, got %d", rec.Code)
	}
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/pause", aliceRun, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"paused": true`) {
		t.Fatalf("expected 200 paused=true, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/flows", aliceRead, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"paused": true`) {
		t.Fatalf("expected paused=true in /api/v1/flows, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/flows/base.yaml", aliceRead, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"paused": true`) {
		t.Fatalf("expected paused=true in /api/v1/flows/base.yaml, got %d: %s", rec.Code, rec.Body.String())
	}
	// Manual run STILL succeeds while paused, and UI /flows + /flows/base.yaml reflect paused state.
	if rec := doReq(h, http.MethodPost, "/api/v1/flows/base.yaml/run", aliceRun, `{}`); rec.Code != http.StatusAccepted {
		t.Fatalf("expected manual run of paused flow to remain allowed (202), got %d: %s", rec.Code, rec.Body.String())
	}
	flowsReq := httptest.NewRequest(http.MethodGet, "/flows", nil)
	flowsReq.AddCookie(aliceCookie)
	flowsRec := httptest.NewRecorder()
	h.ServeHTTP(flowsRec, flowsReq)
	if flowsRec.Code != http.StatusOK || !strings.Contains(flowsRec.Body.String(), "PAUSED") || !strings.Contains(flowsRec.Body.String(), "Resume") {
		t.Fatalf("expected PAUSED badge and Resume button on /flows, got %d", flowsRec.Code)
	}
	detailReq := httptest.NewRequest(http.MethodGet, "/flows/base.yaml", nil)
	detailReq.AddCookie(aliceCookie)
	detailRec := httptest.NewRecorder()
	h.ServeHTTP(detailRec, detailReq)
	if detailRec.Code != http.StatusOK || !strings.Contains(detailRec.Body.String(), "Resume Schedule") {
		t.Fatalf("expected Resume Schedule button on /flows/base.yaml, got %d", detailRec.Code)
	}
	// Dream UI toggle form back to active.
	toggleForm := url.Values{"paused": {"false"}, "return_to": {"flows"}}
	toggleReq := httptest.NewRequest(http.MethodPost, "/flows/base.yaml/toggle", strings.NewReader(toggleForm.Encode()))
	toggleReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	toggleReq.AddCookie(aliceCookie)
	toggleRec := httptest.NewRecorder()
	h.ServeHTTP(toggleRec, toggleReq)
	if toggleRec.Code != http.StatusSeeOther || !strings.Contains(toggleRec.Header().Get("Location"), "/flows?msg=") {
		t.Fatalf("expected 303 redirect to /flows?msg=..., got %d loc=%s", toggleRec.Code, toggleRec.Header().Get("Location"))
	}
	if paused, err := store.IsFlowPaused(context.Background(), "base.yaml"); err != nil || paused {
		t.Fatalf("expected base.yaml unpaused after UI toggle, paused=%v err=%v", paused, err)
	}
	for _, action := range []string{"FLOW_PAUSED", "FLOW_RESUMED"} {
		logs, _, err := store.ListAuditLogsPage(context.Background(), db.AuditQuery{Action: action, Limit: 5})
		if err != nil || len(logs) == 0 {
			t.Fatalf("expected %s audit entry, err=%v count=%d", action, err, len(logs))
		}
	}

	// Verify task outputs appear on both Dream UI /executions/{id} and GET /api/v1/executions/{id}.
	if err := store.CreateRun(context.Background(), "run-with-outputs", "orders-flow"); err != nil {
		t.Fatal(err)
	}
	trOutID, err := store.CreateTaskRunWithMeta(context.Background(), "run-with-outputs", "extract", "python", "")
	if err != nil {
		t.Fatal(err)
	}
	outJSON := `{"vars":{"row_count":"1842"},"files":{"orders":"/workspace/data/orders.csv"}}`
	if err := store.FinishTaskRunWithOutputs(context.Background(), trOutID, db.StatusSuccess, 0, "done\n", outJSON); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(context.Background(), "run-with-outputs", db.StatusSuccess); err != nil {
		t.Fatal(err)
	}

	execPageReq := httptest.NewRequest(http.MethodGet, "/executions/run-with-outputs", nil)
	execPageReq.AddCookie(aliceCookie)
	execPageRec := httptest.NewRecorder()
	h.ServeHTTP(execPageRec, execPageReq)
	if execPageRec.Code != http.StatusOK || !strings.Contains(execPageRec.Body.String(), "row_count") ||
		!strings.Contains(execPageRec.Body.String(), "1842") ||
		!strings.Contains(execPageRec.Body.String(), "/workspace/data/orders.csv") {
		t.Fatalf("expected task outputs rendered on execution detail HTML, got code=%d", execPageRec.Code)
	}
	if rec := doReq(h, http.MethodGet, "/api/v1/executions/run-with-outputs", aliceRead, ""); rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), `"row_count": "1842"`) ||
		!strings.Contains(rec.Body.String(), `"/workspace/data/orders.csv"`) {
		t.Fatalf("expected task outputs in API execution JSON, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestAllowWebEditUI(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	baseYAML := "name: web-demo\ntasks:\n  - id: s1\n    runtime: python\n    script: print(1)\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "web.yaml"), []byte(baseYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(includesDir, "mod.py"), []byte("X = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "webedit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	adminHash, _ := auth.HashPassword("secret123")
	memberHash, _ := auth.HashPassword("secret123")
	if _, err := store.CreateUser(context.Background(), "admin", adminHash, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUser(context.Background(), "bob", memberHash, false); err != nil {
		t.Fatal(err)
	}

	loginAs := func(h http.Handler, username string) *http.Cookie {
		form := url.Values{"username": {username}, "password": {"secret123"}}
		req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		for _, c := range rec.Result().Cookies() {
			if c.Name == sessionCookieName {
				return c
			}
		}
		t.Fatalf("missing session cookie for %s", username)
		return nil
	}
	postForm := func(h http.Handler, path string, cookie *http.Cookie, vals url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(vals.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.AddCookie(cookie)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Default allow_web_edit=false -> Read-Only, POSTs return 403.
	srvOff, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
		EnableAuth:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	hOff := srvOff.Handler()
	adminCookie := loginAs(hOff, "admin")
	if rec := postForm(hOff, "/flows/web.yaml/save", adminCookie, url.Values{"yaml": {baseYAML}, "base_sha256": {service.ContentSHA256(baseYAML)}}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when allow_web_edit=false, got %d", rec.Code)
	}
	if rec := postForm(hOff, "/includes/save", adminCookie, url.Values{"path": {"mod.py"}, "content": {"X=2"}, "base_sha256": {service.ContentSHA256("X = 1\n")}}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for include save when allow_web_edit=false, got %d", rec.Code)
	}

	// 2. Git sync enabled -> blocked with 409 Conflict even when allow_web_edit=true.
	syncCfg := config.Default()
	syncCfg.FlowsDir = flowsDir
	syncCfg.IncludesDir = includesDir
	syncCfg.Sync = config.SyncConfig{Enabled: true, Repo: filepath.Join(tmp, "repo.git"), Branch: "main"}
	gs, err := syncer.New(store, syncCfg)
	if err != nil {
		t.Fatal(err)
	}
	srvSync, err := NewServer(store, Config{
		FlowsDir:     flowsDir,
		IncludesDir:  includesDir,
		EnableAuth:   true,
		AllowWebEdit: true,
		Syncer:       gs,
	})
	if err != nil {
		t.Fatal(err)
	}
	hSync := srvSync.Handler()
	if rec := postForm(hSync, "/flows/web.yaml/save", adminCookie, url.Values{"yaml": {baseYAML}, "base_sha256": {service.ContentSHA256(baseYAML)}}); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when git sync enabled, got %d", rec.Code)
	}

	// 3. allow_web_edit=true without Git sync: member forbidden, admin edits + conflict detection works.
	srvOn, err := NewServer(store, Config{
		FlowsDir:     flowsDir,
		IncludesDir:  includesDir,
		EnableAuth:   true,
		AllowWebEdit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	hOn := srvOn.Handler()
	bobCookie := loginAs(hOn, "bob")

	// Non-admin member cannot edit.
	if rec := postForm(hOn, "/flows/web.yaml/save", bobCookie, url.Values{"yaml": {baseYAML}, "base_sha256": {service.ContentSHA256(baseYAML)}}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin member on web edit, got %d", rec.Code)
	}
	if rec := postForm(hOn, "/includes/create", bobCookie, url.Values{"path": {"a.py"}, "content": {"x=1"}}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin member on include create, got %d", rec.Code)
	}

	// Admin creates a new flow -> CRLF normalized, audit logged.
	newFlowYAML := "name: created-ui\r\ntasks:\r\n  - id: s1\r\n    runtime: python\r\n    script: print('created')\r\n"
	rec := postForm(hOn, "/flows/create", adminCookie, url.Values{"file": {"created.yaml"}, "yaml": {newFlowYAML}})
	if rec.Code != http.StatusSeeOther || !strings.Contains(rec.Header().Get("Location"), "/flows/created.yaml") {
		t.Fatalf("expected redirect to created.yaml, got %d loc=%s", rec.Code, rec.Header().Get("Location"))
	}

	// Invalid YAML draft on save preserves draft text + error inline.
	sha1 := service.ContentSHA256(baseYAML)
	badSave := postForm(hOn, "/flows/web.yaml/save", adminCookie, url.Values{"yaml": {"name: broken\ntasks: []"}, "base_sha256": {sha1}})
	if badSave.Code != http.StatusOK || !strings.Contains(badSave.Body.String(), "must define at least one task") || !strings.Contains(badSave.Body.String(), "name: broken") {
		t.Fatalf("expected inline error preserving YAML draft, got %d", badSave.Code)
	}

	// Admin edits web.yaml cleanly; second concurrent user with stale SHA gets conflict without losing changes.
	userAYAML := "name: web-demo\ntasks:\n  - id: s1\n    runtime: python\n    script: print('userA')\n"
	okSave := postForm(hOn, "/flows/web.yaml/save", adminCookie, url.Values{"yaml": {userAYAML}, "base_sha256": {sha1}})
	if okSave.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 redirect on valid save, got %d", okSave.Code)
	}
	userBYAML := "name: web-demo\ntasks:\n  - id: s1\n    runtime: python\n    script: print('userB')\n"
	conflictSave := postForm(hOn, "/flows/web.yaml/save", adminCookie, url.Values{"yaml": {userBYAML}, "base_sha256": {sha1}})
	if conflictSave.Code != http.StatusOK || !strings.Contains(conflictSave.Body.String(), "modified by another user") || !strings.Contains(conflictSave.Body.String(), "userB") {
		t.Fatalf("expected conflict notice preserving userB draft, got %d", conflictSave.Code)
	}
	diskBytes, _ := os.ReadFile(filepath.Join(flowsDir, "web.yaml"))
	if !strings.Contains(string(diskBytes), "userA") || strings.Contains(string(diskBytes), "userB") {
		t.Fatalf("expected userA content preserved on disk after conflict, got %q", string(diskBytes))
	}

	// Admin deletes created.yaml.
	delRec := postForm(hOn, "/flows/created.yaml/delete", adminCookie, url.Values{})
	if delRec.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 after delete, got %d", delRec.Code)
	}

	// Includes: create, edit (with optimistic conflict check), and delete.
	incCreate := postForm(hOn, "/includes/create", adminCookie, url.Values{"path": {"sub/helper.sh"}, "content": {"#!/bin/sh\r\necho hi\r\n"}})
	if incCreate.Code != http.StatusSeeOther || !strings.Contains(incCreate.Header().Get("Location"), "sub%2Fhelper.sh") {
		t.Fatalf("expected 303 after include create, got %d loc=%s", incCreate.Code, incCreate.Header().Get("Location"))
	}
	incBytes, _ := os.ReadFile(filepath.Join(includesDir, "sub/helper.sh"))
	if strings.Contains(string(incBytes), "\r") {
		t.Fatalf("expected CRLF normalized in include on create")
	}
	incSHA := service.ContentSHA256(string(incBytes))
	incSave := postForm(hOn, "/includes/save", adminCookie, url.Values{"path": {"sub/helper.sh"}, "content": {"#!/bin/sh\necho v2\n"}, "base_sha256": {incSHA}})
	if incSave.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 after include save, got %d", incSave.Code)
	}
	incConflict := postForm(hOn, "/includes/save", adminCookie, url.Values{"path": {"sub/helper.sh"}, "content": {"#!/bin/sh\necho stale\n"}, "base_sha256": {incSHA}})
	if incConflict.Code != http.StatusOK || !strings.Contains(incConflict.Body.String(), "modified by another user") {
		t.Fatalf("expected conflict error on stale include SHA, got %d", incConflict.Code)
	}
	incDel := postForm(hOn, "/includes/delete", adminCookie, url.Values{"path": {"sub/helper.sh"}})
	if incDel.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 after include delete, got %d", incDel.Code)
	}

	for _, action := range []string{"FLOW_SAVED", "FLOW_DELETED", "INCLUDE_SAVED", "INCLUDE_DELETED"} {
		logs, _, err := store.ListAuditLogsPage(context.Background(), db.AuditQuery{Action: action, Limit: 5})
		if err != nil || len(logs) == 0 || logs[0].Source != "dream" {
			t.Fatalf("expected %s dream audit entry, err=%v logs=%+v", action, err, logs)
		}
	}
}
