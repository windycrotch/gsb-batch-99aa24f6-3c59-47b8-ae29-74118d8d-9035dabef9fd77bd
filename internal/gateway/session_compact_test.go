package gateway

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestManualCompactWaitsForActiveSession(t *testing.T) {
	engine := &Engine{locks: make(map[string]*keyLock)}
	req := SessionCompactRequest{TokenID: 1, Protocol: "openai", SessionID: "busy", Conversation: "dialog"}
	unlock, err := engine.lockSession(t.Context(), sessionLockKey(req.TokenID, req.Protocol, req.SessionID), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := engine.CompactSession(ctx, req, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("compact did not wait for the active session: %v", err)
	}
}

func TestSessionConversationDeleteWaitsForActiveSession(t *testing.T) {
	engine := &Engine{locks: make(map[string]*keyLock)}
	ref := SessionConversationRef{TokenID: 1, Protocol: "openai", SessionID: "busy", Conversation: "dialog"}
	unlock, err := engine.lockSession(t.Context(), sessionLockKey(ref.TokenID, ref.Protocol, ref.SessionID), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := engine.ChangeSessionConversation(ctx, SessionConversationChange{SessionConversationRef: ref}, http.MethodDelete, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delete did not wait for the active session: %v", err)
	}
}
