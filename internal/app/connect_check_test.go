package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

func TestConnectionCheckUsesOnlyBudgetAndDoesNotTouchToken(t *testing.T) {
	a, _ := newConfigTestApp(t)
	ctx := t.Context()
	port, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer port.Close()
	var budgetCalls atomic.Int64
	var upstreamStatus atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/budget" || r.Header.Get("Authorization") != "Bearer upstream-fixture" {
			t.Errorf("unexpected probe method, endpoint or authentication: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		budgetCalls.Add(1)
		if status := upstreamStatus.Load(); status != 0 {
			w.WriteHeader(int(status))
			io.WriteString(w, `{"error":"upstream-fixture","error_type":"token_not_found"}`)
			return
		}
		io.WriteString(w, `{"limits":{"sliding_5h":{"used_percent":20},"weekly":{"used_percent":10}}}`)
	}))
	defer upstream.Close()
	address := port.Addr().String()
	if err := a.Cfg.Update(func(cfg *config.Config) error {
		cfg.UpstreamBase = upstream.URL
		cfg.Listeners = append(cfg.Listeners, config.Listener{Addr: address, Kind: config.KindGateway})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	key, err := a.Cipher.Encrypt("upstream-fixture")
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := a.Store.CreateKey(ctx, "fixture", "hint", key)
	if err != nil {
		t.Fatal(err)
	}
	const plain = "local-fixture-token"
	enc, err := a.Cipher.Encrypt(plain)
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := a.Store.CreateToken(ctx, store.Token{
		KeyID: keyID, Name: "fixture", Enabled: true, Provider: "responses",
	}, secrets.HashToken(plain), string(enc))
	if err != nil {
		t.Fatal(err)
	}
	admin, cookie := settingsTestLogin(t, a)
	const route = "/api/connect/check"
	body := func(protocol, address string) string {
		return fmt.Sprintf(`{"listener_address":%q,"token_id":%d,"protocol":%q}`, address, tokenID, protocol)
	}
	if w := settingsRequest(admin, http.MethodPost, route, body("responses", address), nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous check: %d", w.Code)
	}
	check := func(protocol, addr string, want [3]string, calls int64, detail string) {
		t.Helper()
		w := settingsRequest(admin, http.MethodPost, route, body(protocol, addr), cookie)
		var response struct {
			Checks []struct{ Status, Detail string }
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &response) != nil || len(response.Checks) != 3 {
			t.Fatalf("diagnostics: HTTP %d %s", w.Code, w.Body)
		}
		for i, stage := range response.Checks {
			if stage.Status != want[i] {
				t.Fatalf("stage %d: got %s, want %s", i, stage.Status, want[i])
			}
		}
		if got := response.Checks[2].Detail; got != detail {
			t.Fatalf("upstream detail: got %q, want %q", got, detail)
		}
		if strings.Contains(w.Body.String(), plain) || strings.Contains(w.Body.String(), "upstream-fixture") {
			t.Fatal("diagnostics disclosed credentials")
		}
		if got := budgetCalls.Load(); got != calls {
			t.Fatalf("budget requests: %d, want %d", got, calls)
		}
	}
	check("openai", address, [3]string{"ok", "error", "skip"}, 0, "")
	check("responses", address, [3]string{"ok", "ok", "ok"}, 1, "")
	upstreamStatus.Store(http.StatusUnauthorized)
	check("responses", address, [3]string{"ok", "ok", "error"}, 2, "GET /budget · HTTP 401")
	upstreamStatus.Store(http.StatusServiceUnavailable)
	check("responses", address, [3]string{"ok", "ok", "error"}, 3, "GET /budget · HTTP 503")
	check("openai", "127.0.0.1:1", [3]string{"error", "error", "skip"}, 3, "")
	if err := port.Close(); err != nil {
		t.Fatal(err)
	}
	check("openai", address, [3]string{"error", "error", "skip"}, 3, "")
	tok, err := a.Store.ResolveToken(ctx, secrets.HashToken(plain))
	if err != nil || tok.LastUsedAt != nil {
		t.Fatalf("diagnostic request changed last use: %v, err %v", tok.LastUsedAt, err)
	}
	if _, count, err := a.Store.QueryLog(ctx, store.LogFilter{}); err != nil || count != 0 {
		t.Fatalf("diagnostic request changed journal: %d, err %v", count, err)
	}
}
