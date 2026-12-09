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

// CompactSession coordinates an administrative compact with the session's IDE requests.
// The 1C endpoint operates on a conversation, so both measurements use latest.
func (e *Engine) CompactSession(ctx context.Context, req SessionCompactRequest, cipher *secrets.Cipher) (SessionCompactResult, error) {
	var result SessionCompactResult
	ref := SessionConversationRef{TokenID: req.TokenID, Protocol: req.Protocol, SessionID: req.SessionID, Conversation: req.Conversation}
	err := e.withSessionConversation(ctx, ref, cipher, func(ctx context.Context, binding store.Session, key string) error {
		result.Before = e.measureLatestContext(ctx, key, binding.Conversation)
		if err := ctx.Err(); err != nil {
			return err
		}
		operation, cancel := e.sessionOperationContext(ctx)
		defer cancel()
		status, err := e.client.Compact(operation, key, binding.Conversation, req.Instruction)
		if err != nil {
			return err
		}
		switch status {
		case "compact_finished", "compact_limited":
			result.Status = status
			result.After = e.measureLatestContext(operation, key, binding.Conversation)
			return nil
		default:
			return NewError(http.StatusBadGateway, "compact_unknown", "1С вернула неизвестный результат сжатия")
		}
	})
	return result, err
}

func (e *Engine) measureLatestContext(ctx context.Context, key, conversation string) *naparnik.ContextInfo {
	read, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	info, err := e.client.ContextTokens(read, key, conversation, "latest")
	if err != nil || info.TokenCount < 0 || info.MaxContextLength <= 0 {
		return nil
	}
	return info
}
