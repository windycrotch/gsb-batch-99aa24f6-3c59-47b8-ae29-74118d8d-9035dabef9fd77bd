package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/gateway"
	"naparnikadmin/internal/store"
)

func TestManualSessionCompactMeasuresLatestWithoutChangingBinding(t *testing.T) {
	a, _ := newConfigTestApp(t)
	var lookups, compacts atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-upstream" {
			t.Error("wrong key for session")
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/conversations/fixture-dialog/context_tokens":
			if r.URL.Query().Get("branch") != "latest" {
				t.Errorf("measurement used wrong branch: %s", r.URL.RawQuery)
			}
			lookups.Add(1)
			count := 90_000
			if compacts.Load() > 0 {
				count = 36_000
			}
			fmt.Fprintf(w, `{"token_count":%d,"max_context_length":384000}`, count)
		case r.Method == http.MethodPost && r.URL.Path == "/conversations/fixture-dialog/compact":
			var input struct{ Instruction string }
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input.Instruction != "Сохрани решения" || lookups.Load() != 1 {
				t.Errorf("unexpected compact request: %+v, %v, lookups %d", input, err, lookups.Load())
			}
			compacts.Add(1)
			fmt.Fprint(w, `{"success":true,"result":{"status":"compact_finished"}}`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()
	if err := a.Cfg.Update(func(cfg *config.Config) error { cfg.UpstreamBase = upstream.URL; return nil }); err != nil {
		t.Fatal(err)
	}
	enc, err := a.Cipher.Encrypt("fixture-upstream")
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := a.Store.CreateKey(t.Context(), "fixture", "hint", enc)
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := a.Store.CreateToken(t.Context(), store.Token{KeyID: keyID, Name: "fixture", Enabled: true}, "compact-fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	binding := store.Session{TokenID: tokenID, Protocol: "openai", SessionID: "session", Conversation: "fixture-dialog", Parent: "pinned-parent"}
	save := func() {
		t.Helper()
		if err := a.Store.SaveSession(t.Context(), binding); err != nil {
			t.Fatal(err)
		}
	}
	save()
	admin, cookie := settingsTestLogin(t, a)
	const route = "/api/sessions/conversation/compact"
	payload := func(conversation, instruction string) string {
		bytes, err := json.Marshal(gateway.SessionCompactRequest{TokenID: tokenID, Protocol: binding.Protocol,
			SessionID: binding.SessionID, Conversation: conversation, Instruction: instruction})
		if err != nil {
			t.Fatal(err)
		}
		return string(bytes)
	}
	body := payload(binding.Conversation, " Сохрани решения ")
	if w := settingsRequest(admin, http.MethodPost, route, body, nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous compact: %d %s", w.Code, w.Body)
	}
	if w := settingsRequest(admin, http.MethodPost, route, payload("stale-dialog", ""), cookie); w.Code != http.StatusConflict {
		t.Fatalf("stale binding: %d %s", w.Code, w.Body)
	}
	if w := settingsRequest(admin, http.MethodPost, route, payload(binding.Conversation, strings.Repeat("я", 1001)), cookie); w.Code != http.StatusBadRequest {
		t.Fatalf("oversized instruction: %d %s", w.Code, w.Body)
	}
	binding.PendingJSON = `{"interrupted":true}`
	save()
	if w := settingsRequest(admin, http.MethodPost, route, body, cookie); w.Code != http.StatusConflict {
		t.Fatalf("pending recovery: %d %s", w.Code, w.Body)
	}
	if lookups.Load() != 0 || compacts.Load() != 0 {
		t.Fatal("rejected action still called upstream")
	}
	binding.PendingJSON = ""
	save()
	w := settingsRequest(admin, http.MethodPost, route, body, cookie)
	var result gateway.SessionCompactResult
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Status != "compact_finished" ||
		result.Before == nil || result.Before.TokenCount != 90_000 || result.After == nil || result.After.TokenCount != 36_000 {
		t.Fatalf("compact result: %d %s", w.Code, w.Body)
	}
	if lookups.Load() != 2 || compacts.Load() != 1 {
		t.Fatalf("lookups %d compacts %d", lookups.Load(), compacts.Load())
	}
	current, err := a.Store.GetSession(t.Context(), tokenID, binding.Protocol, binding.SessionID)
	if err != nil || current.Parent != binding.Parent || current.Conversation != binding.Conversation || current.PendingJSON != "" {
		t.Fatalf("compact changed local binding: %+v, %v", current, err)
	}
}
