package gateway

import (
	"context"
	"net/http"
	"time"

	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

type SessionCompactRequest struct {
	TokenID      int64  `json:"token_id"`
	Protocol     string `json:"protocol"`
	SessionID    string `json:"session_id"`
	Conversation string `json:"conversation"`
	Instruction  string `json:"instruction"`
}

type SessionCompactResult struct {
	Status string                `json:"status"`
	Before *naparnik.ContextInfo `json:"before,omitempty"`
	After  *naparnik.ContextInfo `json:"after,omitempty"`
}

// CompactSession coordinates an administrative compact with the session's IDE
// requests. The session lock is held for the whole operation, so the two
// measurements and the compact call all address the same currently bound
// conversation and no user turn can rewrite the binding in between. The
// after-measurement is only issued after the compact call has returned.
func (e *Engine) CompactSession(ctx context.Context, req SessionCompactRequest, cipher *secrets.Cipher) (SessionCompactResult, error) {
	var result SessionCompactResult
	ref := SessionConversationRef{TokenID: req.TokenID, Protocol: req.Protocol, SessionID: req.SessionID, Conversation: req.Conversation}
	err := e.withSessionConversation(ctx, ref, cipher, func(ctx context.Context, binding store.Session, key string) error {
		conv := binding.Conversation

		// "Before" is measured on the same conversation immediately before the
		// compact request. A failed measurement must not produce fabricated or
		// mismatched statistics.
		before, err := e.measureLatestContext(ctx, key, conv)
		if err != nil || before == nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return NewError(http.StatusBadGateway, "context_measure_failed", "Не удалось измерить контекст до сжатия")
		}
		result.Before = before
		if err := ctx.Err(); err != nil {
			return err
		}
		operation, cancel := e.sessionOperationContext(ctx)
		defer cancel()
		status, err := e.client.Compact(operation, key, conv, req.Instruction)
		if err != nil {
			// The dialogue may have been deleted out-of-band: reconcile the
			// local binding so later requests/operations do not keep targeting
			// a ghost conversation.
			return e.reconcileIfMissing(operation, ref, conv, err)
		}
		switch status {
		case "compact_finished", "compact_limited":
			result.Status = status
		default:
			// Unknown upstream outcome: report failure without returning any
			// partial statistics; the local binding was never modified.
			return NewError(http.StatusBadGateway, "compact_unknown", "1С вернула неизвестный результат сжатия")
		}

		// "After" is measured strictly after the compact completed and on the
		// same conversation id.
		after, err := e.measureLatestContext(operation, key, conv)
		if err != nil || after == nil {
			return NewError(http.StatusBadGateway, "context_measure_failed", "Не удалось измерить контекст после сжатия")
		}
		result.After = after

		// Final fence: the binding must still name the compacted conversation
		// before we hand the statistics to the admin UI.
		if _, err := e.verifyConversationFence(operation, ref, conv); err != nil {
			return err
		}
		return nil
	})
	return result, err
}

// measureLatestContext reads the latest context tokens for a conversation.
// Measurement is best-effort at the HTTP level but the caller treats a missing
// valid payload as a failure so compact never returns half statistics.
func (e *Engine) measureLatestContext(ctx context.Context, key, conversation string) (*naparnik.ContextInfo, error) {
	read, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	info, err := e.client.ContextTokens(read, key, conversation, "latest")
	if err != nil {
		return nil, err
	}
	if info.TokenCount < 0 || info.MaxContextLength <= 0 {
		return nil, nil
	}
	return info, nil
}
