package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/store"
)

func TestDashboardUserAccess(t *testing.T) {
	a, _ := newConfigTestApp(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "{}")
	}))
	defer upstream.Close()
	if err := a.Cfg.Update(func(cfg *config.Config) error { cfg.UpstreamBase = upstream.URL; return nil }); err != nil {
		t.Fatal(err)
	}
	handler, root := settingsTestLogin(t, a)
	req := func(cookie *http.Cookie, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := settingsRequest(handler, method, path, body, cookie)
		if w.Code != status {
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, status, w.Body)
		}
		return w
	}
	responseID := func(w *httptest.ResponseRecorder) int64 {
		t.Helper()
		var result struct{ ID int64 }
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.ID == 0 {
			t.Fatalf("missing ID: %v, %s", err, w.Body)
		}
		return result.ID
	}
	login := func(name string) *http.Cookie {
		t.Helper()
		w := req(nil, "POST", "/api/login", fmt.Sprintf("{\"username\":%q,\"password\":\"fixture-password\"}", name), 200)
		return w.Result().Cookies()[0]
	}
	createUser := func(name, role string) int64 {
		t.Helper()
		return responseID(req(root, "POST", "/api/users",
			fmt.Sprintf("{\"username\":%q,\"role\":%q,\"password\":\"fixture-password\"}", name, role), 201))
	}
	aliceID := createUser("alice", "user")
	bobID := createUser("bob", "user")
	createUser("operator", "admin")
	alice, bob, operator := login("Alice"), login("bob"), login("operator")
	req(nil, "POST", "/api/login", "{\"password\":\"fixture-password\"}", 200)

	createKey := func(cookie *http.Cookie, name, key string) int64 {
		t.Helper()
		return responseID(req(cookie, "POST", "/api/keys",
			fmt.Sprintf("{\"name\":%q,\"key\":%q}", name, key), 200))
	}
	legacyKey := createKey(root, "existing", "admin-only-secret")
	aliceKey := createKey(alice, "alice-key", "alice-key-secret")
	bobKey := createKey(bob, "bob-key", "bob-key-secret")
	keyURL := func(id int64) string { return fmt.Sprintf("/api/keys/%d", id) }
	tokenURL := func(id int64) string { return fmt.Sprintf("/api/tokens/%d", id) }
	userURL := func(id int64) string { return fmt.Sprintf("/api/users/%d", id) }
	tokenBody := func(keyID int64) string { return fmt.Sprintf("{\"key_id\":%d}", keyID) }

	keys := req(alice, "GET", "/api/keys", "", 200).Body.String()
	if !strings.Contains(keys, "alice-key") || strings.Contains(keys, "bob-key") || strings.Contains(keys, "existing") {
		t.Fatalf("wrong key list: %s", keys)
	}
	req(operator, "GET", "/api/users", "", 200)
	req(alice, "POST", keyURL(aliceKey)+"/reveal", "", 200)
	req(alice, "PATCH", keyURL(aliceKey), "{\"name\":\"alice renamed\"}", 200)
	req(alice, "PATCH", keyURL(aliceKey), fmt.Sprintf("{\"owner_ids\":[%d]}", bobID), 403)
	req(alice, "PATCH", keyURL(aliceKey), "{\"server_tool_rules\":{\"tool\":true}}", 403)
	req(alice, "POST", "/api/keys", fmt.Sprintf("{\"name\":\"spoof\",\"key\":\"spoof\",\"owner_ids\":[%d]}", bobID), 403)
	for _, path := range []string{keyURL(bobKey), keyURL(bobKey) + "/reveal", keyURL(bobKey) + "/refresh"} {
		method := "POST"
		if path == keyURL(bobKey) {
			method = "DELETE"
		}
		req(alice, method, path, "", 404)
	}
	req(alice, "GET", keyURL(bobKey)+"/usage", "", 404)
	req(alice, "POST", "/api/tokens", tokenBody(bobKey), 404)
	aliceToken := responseID(req(alice, "POST", "/api/tokens", tokenBody(aliceKey), 200))
	bobToken := responseID(req(bob, "POST", "/api/tokens", tokenBody(bobKey), 200))
	if tokens := req(alice, "GET", fmt.Sprintf("/api/tokens?key_id=%d", bobKey), "", 200).Body.String(); strings.TrimSpace(tokens) != "[]" {
		t.Fatalf("foreign key filter returned tokens: %s", tokens)
	}
	req(alice, "PATCH", tokenURL(aliceToken), tokenBody(bobKey), 404)
	req(alice, "PATCH", tokenURL(bobToken), tokenBody(aliceKey), 404)
	for _, op := range []string{"/reveal", "/rotate", "/revoke"} {
		req(alice, "POST", tokenURL(bobToken)+op, "", 404)
	}
	req(alice, "POST", tokenURL(aliceToken)+"/rotate", "", 200)
	req(alice, "POST", tokenURL(aliceToken)+"/reveal", "", 200)

	for _, entry := range []store.LogEntry{
		{TS: time.Now(), KeyID: aliceKey, TokenID: aliceToken, Status: 200, Model: "alice-activity", Prompt: "alice-private-prompt", PromptTokens: 25,
			Trace: &store.RequestTrace{Dialog: "private-fixture-trace"}},
		{TS: time.Now(), KeyID: bobKey, TokenID: bobToken, Status: 200, Model: "bob-activity", Prompt: "bob-private-prompt", PromptTokens: 50},
	} {
		if err := a.Store.LogRequest(t.Context(), entry); err != nil {
			t.Fatal(err)
		}
	}
	usage := req(alice, "GET", keyURL(aliceKey)+"/usage", "", 200).Body.String()
	if !strings.Contains(usage, fmt.Sprintf("\"token_id\":%d", aliceToken)) || !strings.Contains(usage, "\"prompt_tokens\":25") {
		t.Fatalf("expected per-token usage: %s", usage)
	}
	for _, path := range []string{"/api/logs", "/api/logs/export"} {
		logs := req(alice, "GET", path, "", 200).Body.String()
		if !strings.Contains(logs, "alice-activity") || strings.Contains(logs, "bob-activity") || strings.Contains(logs, "private-prompt") {
			t.Fatalf("incorrect journal access: %s", logs)
		}
	}
	if logs := req(alice, "GET", fmt.Sprintf("/api/logs?key_id=%d", bobKey), "", 200).Body.String(); !strings.Contains(logs, "\"total\":0") {
		t.Fatalf("foreign filter returned entries: %s", logs)
	}
	if logs := req(operator, "GET", "/api/logs", "", 200).Body.String(); !strings.Contains(logs, "bob-private-prompt") {
		t.Fatalf("administrator lost global access: %s", logs)
	}
	req(alice, "PATCH", userURL(aliceID), `{"can_view_request_text":true}`, 403)
	req(operator, "PATCH", userURL(aliceID), `{"can_view_request_text":true}`, 200)
	for _, path := range []string{"/api/logs", "/api/logs/export"} {
		logs := req(alice, "GET", path, "", 200).Body.String()
		if !strings.Contains(logs, "alice-private-prompt") || strings.Contains(logs, "bob-private-prompt") || strings.Contains(logs, "private-fixture-trace") {
			t.Fatalf("incorrect granted text access: %s", logs)
		}
	}
	allowed := req(alice, "GET", "/api/logs", "", 200).Body.String()
	if !strings.Contains(allowed, `"can_view_request_text":true`) {
		t.Fatalf("journal state does not report granted access: %s", allowed)
	}
	req(operator, "PATCH", userURL(aliceID), `{"can_view_request_text":false}`, 200)
	revoked := req(alice, "GET", "/api/logs", "", 200).Body.String()
	if strings.Contains(revoked, "alice-private-prompt") || !strings.Contains(revoked, `"can_view_request_text":false`) {
		t.Fatalf("text access was not revoked in the current session: %s", revoked)
	}
	req(operator, "PATCH", userURL(aliceID), `{"can_view_request_text":true}`, 200)
	for _, path := range []string{"/api/users", "/api/settings", "/api/sessions", "/api/overview", "/api/server-tools/stats"} {
		req(alice, "GET", path, "", 403)
	}
	req(alice, "POST", "/api/logs/purge", "{\"days\":0}", 403)
	req(alice, "POST", "/api/password", "{\"password\":\"attempted-root-reset\"}", 403)

	req(operator, "PATCH", keyURL(legacyKey), fmt.Sprintf("{\"owner_ids\":[%d]}", aliceID), 200)
	req(alice, "POST", keyURL(legacyKey)+"/reveal", "", 200)
	shared := req(operator, "PATCH", keyURL(aliceKey), fmt.Sprintf("{\"owner_ids\":[%d,%d]}", aliceID, bobID), 200).Body.String()
	if !strings.Contains(shared, fmt.Sprintf("\"owner_ids\":[%d,%d]", aliceID, bobID)) {
		t.Fatalf("shared ownership missing: %s", shared)
	}
	req(alice, "PATCH", keyURL(aliceKey), "{\"owner_ids\":[]}", 403)
	req(operator, "PATCH", keyURL(aliceKey), fmt.Sprintf("{\"owner_ids\":[%d,%d]}", aliceID, aliceID), 400)
	req(operator, "PATCH", keyURL(aliceKey), fmt.Sprintf("{\"owner_ids\":[%d,99999]}", aliceID), 400)
	req(alice, "POST", tokenURL(aliceToken)+"/reveal", "", 200)
	req(bob, "POST", tokenURL(aliceToken)+"/reveal", "", 200)
	req(bob, "GET", keyURL(aliceKey)+"/usage", "", 200)
	if logs := req(bob, "GET", fmt.Sprintf("/api/logs?key_id=%d", aliceKey), "", 200).Body.String(); !strings.Contains(logs, "alice-activity") || strings.Contains(logs, "alice-private-prompt") {
		t.Fatalf("co-owner cannot see shared activity: %s", logs)
	}
	req(operator, "PATCH", keyURL(aliceKey), fmt.Sprintf("{\"owner_ids\":[%d]}", bobID), 200)
	req(alice, "POST", tokenURL(aliceToken)+"/reveal", "", 404)
	req(bob, "POST", tokenURL(aliceToken)+"/reveal", "", 200)
	if logs := req(alice, "GET", "/api/logs/export", "", 200).Body.String(); strings.Contains(logs, "alice-private-prompt") {
		t.Fatalf("text permission bypassed removed ownership: %s", logs)
	}
	req(operator, "PATCH", keyURL(legacyKey), "{\"owner_ids\":[]}", 200)
	req(alice, "GET", keyURL(legacyKey)+"/usage", "", 404)
	req(operator, "GET", keyURL(legacyKey)+"/usage", "", 200)
	req(operator, "PATCH", userURL(bobID), "{\"disabled\":true}", 200)
	req(bob, "GET", "/api/keys", "", 401)
	req(nil, "POST", "/api/login", "{\"username\":\"bob\",\"password\":\"fixture-password\"}", 401)
	req(operator, "PATCH", userURL(bobID), "{\"disabled\":false}", 200)
	req(bob, "GET", "/api/keys", "", 401)
	bob = login("bob")
	req(bob, "GET", "/api/keys", "", 200)
	req(operator, "PATCH", userURL(bobID), "{\"role\":\"admin\"}", 200)
	req(bob, "GET", "/api/keys", "", 401)
	req(login("bob"), "GET", "/api/users", "", 200)
}

func TestDashboardChangeOwnPassword(t *testing.T) {
	a, _ := newConfigTestApp(t)
	handler, root := settingsTestLogin(t, a)
	const path = "/api/password"
	const oldPassword = "fixture-password"
	const newPassword = "новый-пароль"
	req := func(cookie *http.Cookie, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := settingsRequest(handler, method, path, body, cookie)
		if w.Code != status {
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, status, w.Body)
		}
		return w
	}
	login := func(username, password string, status int) *httptest.ResponseRecorder {
		t.Helper()
		return req(nil, "POST", "/api/login", fmt.Sprintf(`{"username":%q,"password":%q}`, username, password), status)
	}
	change := fmt.Sprintf(`{"current_password":%q,"password":%q}`, oldPassword, newPassword)
	req(nil, "PUT", path, change, 401)
	noHeader := httptest.NewRequest("PUT", path, strings.NewReader(change))
	noHeader.AddCookie(root)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, noHeader)
	if w.Code != http.StatusForbidden {
		t.Fatalf("request without X-Requested-With: %d %s", w.Code, w.Body)
	}
	req(root, "POST", "/api/users", `{"username":"alice","role":"user","password":"fixture-password"}`, 201)
	req(root, "POST", "/api/users", `{"username":"operator","role":"admin","password":"fixture-password"}`, 201)
	operator := login("operator", oldPassword, 200).Result().Cookies()[0]
	req(operator, "POST", path, change, 403)
	req(root, "POST", path, `{"password":"new-password"}`, 401)
	for _, account := range []struct {
		name string
		role string
	}{
		{"alice", "user"},
		{"operator", "admin"},
		{"admin", "admin"},
	} {
		t.Run(account.name, func(t *testing.T) {
			cookie := login(account.name, oldPassword, 200).Result().Cookies()[0]
			for _, tc := range []struct {
				body   string
				status int
			}{
				{`{"current_password":"incorrect","password":"new-password"}`, 401},
				{`{"current_password":"fixture-password","password":"short"}`, 400},
				{`{"current_password":"fixture-password","password":"fixture-password"}`, 400},
			} {
				req(cookie, "PUT", path, tc.body, tc.status)
			}
			cookies := req(cookie, "PUT", path, change, 200).Result().Cookies()
			if len(cookies) != 1 || cookies[0].Value == cookie.Value {
				t.Fatal("password change did not renew the session cookie")
			}
			state := req(cookies[0], "GET", "/api/state", "", 200)
			var session struct {
				Authenticated bool   `json:"authenticated"`
				Username      string `json:"username"`
				Role          string `json:"role"`
			}
			if err := json.Unmarshal(state.Body.Bytes(), &session); err != nil || !session.Authenticated || session.Username != account.name || session.Role != account.role {
				t.Fatalf("incorrect renewed session: %v, %s", err, state.Body)
			}
			req(cookie, "GET", "/api/keys", "", 401)
			login(account.name, oldPassword, 401)
			login(account.name, newPassword, 200)
			if account.name != "admin" {
				req(root, "GET", "/api/users", "", 200)
			}
		})
	}
}
