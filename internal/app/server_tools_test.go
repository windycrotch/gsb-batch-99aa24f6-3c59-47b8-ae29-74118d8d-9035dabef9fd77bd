package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

func TestServerToolRulesAndConversationDefaults(t *testing.T) {
	a, configPath := newConfigTestApp(t)
	admin, cookie := settingsTestLogin(t, a)
	assertAdmin := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := settingsRequest(admin, method, path, body, cookie)
		if w.Code != want {
			t.Fatalf("%s %s: HTTP %d %s", method, path, w.Code, w.Body)
		}
		return w
	}
	const tool = "server_fixture"
	const unknown = "discovered_fixture"
	created := make(chan config.ConversationDefaults, 3)
	decisions := make(chan []naparnik.ToolResult, 3)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/conversations":
			var defaults config.ConversationDefaults
			if err := json.NewDecoder(r.Body).Decode(&defaults); err != nil {
				t.Error(err)
			}
			created <- defaults
			fmt.Fprint(w, `{"uuid":"dialog"}`)
		case "/conversations/dialog/messages":
			var req struct {
				Role    string
				Content json.RawMessage
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			if req.Role == "tool" {
				var results []naparnik.ToolResult
				if err := json.Unmarshal(req.Content, &results); err != nil {
					t.Error(err)
				}
				decisions <- results
				if len(results) != 2 {
					t.Errorf("expected two decisions, got %v", results)
					return
				}
				fmt.Fprintf(w, "data: {\"uuid\":\"ack\",\"role\":\"tool\",\"finished\":true,\"content\":{\"tool_call_id\":\"call-two\",\"status\":%q}}\n\n", results[1].Status)
				fmt.Fprintf(w, "data: {\"uuid\":\"\",\"finished\":false,\"content\":null,\"content_delta\":{\"tool_call_id\":\"call-two\",\"name\":%q}}\n\n", unknown)
				fmt.Fprint(w, "data: {\"uuid\":\"result\",\"role\":\"tool\",\"finished\":true,\"content\":{\"tool_call_id\":\"call-two\",\"status\":\"ok\"}}\n\n")
				fmt.Fprint(w, "data: {\"uuid\":\"done\",\"role\":\"assistant\",\"finished\":true,\"content\":{\"content\":\"ready\"}}\n\n")
				return
			}
			packet := map[string]any{"uuid": "proposed", "role": "assistant", "finished": true, "content": naparnik.AssistantContent{
				ToolCalls: []naparnik.ToolCall{naparnik.NewToolCall("call-one", tool, "{}"), naparnik.NewToolCall("call-two", unknown, "{}")},
			}}
			data, _ := json.Marshal(packet)
			fmt.Fprintf(w, "data: %s\n\n", data)
		case "/conversations/dialog/context_tokens":
			if got := r.URL.Query().Get("branch"); got != "done" {
				t.Errorf("context for branch %q, want %q", got, "done")
			}
			fmt.Fprint(w, `{"token_count":12000,"max_context_length":384000}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(up.Close)
	if err := a.Cfg.Update(func(next *config.Config) error { next.UpstreamBase = up.URL; return nil }); err != nil {
		t.Fatal(err)
	}
	assertAdmin(http.MethodPut, "/api/settings", `{"conversation_defaults":{"ui_language":"invalid"}}`, http.StatusBadRequest)
	assertAdmin(http.MethodPut, "/api/settings", `{"conversation_defaults":{"ui_language":"en","programming_language":"java","script_language":"en"},"server_tool_rules":{"server_fixture":false}}`, http.StatusOK)
	wantDefaults := config.ConversationDefaults{UI: "en", Programming: "java", Comments: "en"}
	saved := loadTestConfig(t, configPath)
	if allowed, exists := saved.ServerToolRules[tool]; saved.Conversation != wantDefaults || !exists || allowed {
		t.Fatalf("saved configuration: %+v, %v", saved.Conversation, saved.ServerToolRules)
	}

	enc, err := a.Cipher.Encrypt("upstream-fixture")
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := a.Store.CreateKey(t.Context(), "Fixture", "hint", enc)
	if err != nil {
		t.Fatal(err)
	}
	const token = "server-tools-integration-fixture"
	if _, err := a.Store.CreateToken(t.Context(), store.Token{KeyID: keyID, Name: "fixture", Enabled: true}, secrets.HashToken(token), ""); err != nil {
		t.Fatal(err)
	}
	keyURL := fmt.Sprintf("/api/keys/%d", keyID)
	when := time.Now().In(time.Local).Format(time.DateOnly)
	for _, tc := range []struct{ name, rules, decision string }{
		{"inherit", "", "rejected"},
		{"allow override", `{"server_tool_rules":{"server_fixture":true}}`, "accepted"},
		{"clear override", `{"server_tool_rules":{}}`, "rejected"},
	} {
		if tc.name == "allow override" {
			assertAdmin(http.MethodPut, "/api/settings", `{"collect_server_tool_stats":true}`, http.StatusOK)
		}
		if tc.rules != "" {
			assertAdmin(http.MethodPatch, keyURL, tc.rules, http.StatusOK)
		}
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"messages":[{"role":"user","content":"fixture"}]}`))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("X-Session-ID", tc.name)
		w := httptest.NewRecorder()
		a.GatewayHandler().ServeHTTP(w, r)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ready") {
			t.Fatalf("%s: gateway HTTP %d %s", tc.name, w.Code, w.Body)
		}
		select {
		case got := <-created:
			if got != wantDefaults {
				t.Fatalf("conversation defaults: %+v", got)
			}
		default:
			t.Fatal("no conversation created")
		}
		select {
		case got := <-decisions:
			if len(got) != 2 || got[0].ToolCallID != "call-one" || got[0].Status != tc.decision ||
				got[1].ToolCallID != "call-two" || got[1].Status != "accepted" {
				t.Fatalf("%s: tool decisions: %+v", tc.name, got)
			}
		default:
			t.Fatal("no decision sent to upstream")
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		entries, total, err := a.Store.QueryLog(t.Context(), store.LogFilter{KeyID: keyID})
		if err != nil {
			t.Fatal(err)
		}
		if total == 3 {
			for _, entry := range entries {
				if entry.Trace == nil || len(entry.Trace.ServerTools) != 2 || entry.Trace.ServerTools[0].Name != tool {
					t.Fatalf("missing traced tools: %+v", entry.Trace)
				}
				measured := entry.Trace.BranchContext
				if measured == nil || measured.Branch != "done" || measured.TokenCount != 12000 || measured.MaxContextLength != 384000 || measured.MeasuredAt.IsZero() {
					t.Fatalf("journal branch context: %+v", measured)
				}
				first, second := entry.Trace.ServerTools[0], entry.Trace.ServerTools[1]
				if first.DurationMS != nil || first.ResultStatus != "" ||
					second.AcknowledgedMS == nil || second.ProgressMS == nil || second.DurationMS == nil || second.ReplyWaitMS == nil || second.ResultStatus != "ok" {
					t.Fatalf("tool timing: %+v, %+v", first, second)
				}
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected three journal entries, got %d", total)
		}
		time.Sleep(10 * time.Millisecond)
	}
	w := assertAdmin(http.MethodGet, "/api/sessions", "", http.StatusOK)
	var sessions []store.Session
	if err := json.Unmarshal(w.Body.Bytes(), &sessions); err != nil || len(sessions) != 3 {
		t.Fatalf("sessions: %s, %v", w.Body, err)
	}
	for _, session := range sessions {
		if got := session.BranchContext; got == nil || got.Branch != session.Parent || got.TokenCount != 12000 {
			t.Fatalf("session branch context: %+v", got)
		}
	}
	for _, query := range []string{"", fmt.Sprintf("?key_id=%d", keyID)} {
		w := assertAdmin(http.MethodGet, "/api/server-tools"+query, "", http.StatusOK)
		var names []string
		if err := json.Unmarshal(w.Body.Bytes(), &names); err != nil || !slices.Equal(names, []string{unknown, tool}) {
			t.Fatalf("observed tools: %v, %v", names, err)
		}
	}
	statsURL := "/api/server-tools/stats?days=2&until=" + when
	readStats := func(wantEnabled bool) {
		t.Helper()
		w := assertAdmin(http.MethodGet, statsURL, "", http.StatusOK)
		var data struct {
			Enabled bool
			Rows    []store.ServerToolDay
		}
		if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil || data.Enabled != wantEnabled || len(data.Rows) != 2 {
			t.Fatalf("daily stats: %s, %v", w.Body, err)
		}
		if data.Rows[0].Name != unknown || data.Rows[0].Allowed != 2 || data.Rows[0].Rejected != 0 ||
			data.Rows[1].Name != tool || data.Rows[1].Allowed != 1 || data.Rows[1].Rejected != 1 {
			t.Fatalf("daily counters: %+v", data.Rows)
		}
	}
	readStats(true)
	assertAdmin(http.MethodPut, "/api/settings", `{"collect_server_tool_stats":false}`, http.StatusOK)
	readStats(false)
	assertAdmin(http.MethodGet, "/api/server-tools/stats?days=90", "", http.StatusBadRequest)
	const purgeURL = "/api/server-tools/stats"
	if w := settingsRequest(admin, http.MethodDelete, purgeURL, "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous purge: HTTP %d", w.Code)
	}
	req := httptest.NewRequest(http.MethodDelete, purgeURL, nil)
	req.AddCookie(cookie)
	withoutHeader := httptest.NewRecorder()
	admin.ServeHTTP(withoutHeader, req)
	if withoutHeader.Code != http.StatusForbidden {
		t.Fatalf("purge without request header: HTTP %d", withoutHeader.Code)
	}
	readStats(false)
	w = assertAdmin(http.MethodDelete, purgeURL, "", http.StatusOK)
	if strings.TrimSpace(w.Body.String()) != `{"deleted":2}` {
		t.Fatalf("purge result: %s", w.Body)
	}
	w = assertAdmin(http.MethodGet, statsURL, "", http.StatusOK)
	if !strings.Contains(w.Body.String(), `"rows":[]`) || !strings.Contains(w.Body.String(), `"enabled":false`) {
		t.Fatalf("stats after purge: %s", w.Body)
	}
	if _, total, err := a.Store.QueryLog(t.Context(), store.LogFilter{KeyID: keyID}); err != nil || total != 3 {
		t.Fatalf("purging stats affected request journal: %d, %v", total, err)
	}
	w = assertAdmin(http.MethodDelete, purgeURL, "", http.StatusOK)
	if strings.TrimSpace(w.Body.String()) != `{"deleted":0}` {
		t.Fatalf("repeated purge result: %s", w.Body)
	}
}
