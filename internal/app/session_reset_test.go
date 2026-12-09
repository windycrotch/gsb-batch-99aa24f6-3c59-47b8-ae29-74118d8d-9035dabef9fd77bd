package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"naparnikadmin/internal/store"
)

func TestAdminBulkSessionResetClearsBeyondFirstPage(t *testing.T) {
	a, _ := newConfigTestApp(t)
	ctx := t.Context()
	keyID, err := a.Store.CreateKey(ctx, "test", "hint", []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := a.Store.CreateToken(ctx, store.Token{KeyID: keyID, Name: "test", Enabled: true}, "fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	const count = 205
	for i := range count {
		if err := a.Store.SaveSession(ctx, store.Session{
			TokenID: tokenID, Protocol: "openai", SessionID: fmt.Sprintf("fixture-%d", i), Conversation: "fixture",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Store.SaveCheckpoint(ctx, store.Checkpoint{
		TokenID: tokenID, Protocol: "openai", SessionID: "fixture-0", Fingerprint: "answer", Conversation: "fixture",
	}); err != nil {
		t.Fatal(err)
	}
	admin, cookie := settingsTestLogin(t, a)
	const route = "/api/sessions/all"
	if w := settingsRequest(admin, http.MethodDelete, route, "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous reset: HTTP %d", w.Code)
	}
	r := settingsRequest(admin, http.MethodDelete, route, "", cookie)
	var result struct{ Deleted int }
	if r.Code != http.StatusOK || json.Unmarshal(r.Body.Bytes(), &result) != nil || result.Deleted != count {
		t.Fatalf("bulk reset: HTTP %d, body %s", r.Code, r.Body)
	}
	sessions, err := a.Store.ListSessions(ctx, 200)
	if err != nil || len(sessions) != 0 {
		t.Fatalf("remaining sessions: %d, err=%v", len(sessions), err)
	}
	if remaining, err := a.Store.CountCheckpoints(ctx, tokenID, "openai", "fixture-0"); err != nil || remaining != 0 {
		t.Fatalf("remaining checkpoints: %d, err=%v", remaining, err)
	}
	if token, err := a.Store.ResolveToken(ctx, "fixture"); err != nil || token.ID != tokenID {
		t.Fatalf("reset did not preserve the token: %v", err)
	}
}
