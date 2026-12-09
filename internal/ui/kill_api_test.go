package ui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"freud/internal/db"
	"freud/internal/engine"
	"freud/internal/workflow"
)

// idempotentKillRunner models the engine's kill contract: the first kill of an
// active run aborts it, while repeat kills and kills after completion return
// ErrRunNotActive.
type idempotentKillRunner struct {
	store *db.Store

	mu    sync.Mutex
	calls int
}

func (m *idempotentKillRunner) StartAsync(context.Context, *workflow.Workflow) (string, <-chan error, error) {
	ch := make(chan error, 1)
	close(ch)
	return "unused", ch, nil
}

func (m *idempotentKillRunner) Kill(runID string) error {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()

	ctx := context.Background()
	applied, err := m.store.AbortRun(ctx, runID)
	if err != nil {
		return err
	}
	if !applied {
		return engine.ErrRunNotActive
	}
	return nil
}

func TestAPIKillIsIdempotentAndReportsInactive(t *testing.T) {
	tmp := t.TempDir()
	store, err := db.Open(filepath.Join(tmp, "kill-idem.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err := store.CreateRun(context.Background(), "run-active-1", "kill-me"); err != nil {
		t.Fatal(err)
	}

	kr := &idempotentKillRunner{store: store}
	srv, err := NewServer(store, Config{Runner: kr})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	post := func() (int, map[string]any) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/executions/run-active-1/kill", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body
	}

	// First kill transitions the run to KILLED and is reported as applied.
	code, body := post()
	if code != http.StatusOK {
		t.Fatalf("first kill expected 200, got %d", code)
	}
	if body["status"] != db.StatusKilled {
		t.Fatalf("first kill expected status KILLED, got %v", body["status"])
	}
	if body["active"] != true {
		t.Fatalf("first kill expected active=true, got %v", body["active"])
	}

	// Repeated kills must still return 200 with an explicit inactive result.
	for i := 0; i < 3; i++ {
		code, body = post()
		if code != http.StatusOK {
			t.Fatalf("repeat kill #%d expected 200, got %d", i, code)
		}
		if body["active"] != false {
			t.Fatalf("repeat kill #%d expected active=false, got %v", i, body["active"])
		}
		if body["status"] != db.StatusKilled {
			t.Fatalf("repeat kill #%d expected stable KILLED status, got %v", i, body["status"])
		}
	}

	// Kill after a run already finished SUCCESS is also a benign inactive result
	// and must not regress its status.
	if err := store.CreateRun(context.Background(), "run-done-1", "already-done"); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(context.Background(), "run-done-1", db.StatusSuccess); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/executions/run-done-1/kill", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("kill after completion expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var doneBody map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doneBody); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if doneBody["active"] != false {
		t.Fatalf("kill after completion expected active=false, got %v", doneBody["active"])
	}
	if doneBody["status"] != db.StatusSuccess {
		t.Fatalf("completed run must stay SUCCESS, got %v", doneBody["status"])
	}
}
