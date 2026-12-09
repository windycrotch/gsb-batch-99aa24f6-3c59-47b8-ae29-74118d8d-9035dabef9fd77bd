package gateway

import (
	"context"
	"net/http"
	"time"

	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

type SessionConversationRef struct {
	TokenID      int64  `json:"token_id"`
	Protocol     string `json:"protocol"`
	SessionID    string `json:"session_id"`
	Conversation string `json:"conversation"`
}

type SessionConversationChange struct {
	SessionConversationRef
	Title string `json:"title"`
}

// ChangeSessionConversation applies an admin operation to the currently bound 1C conversation.
func (e *Engine) ChangeSessionConversation(ctx context.Context, req SessionConversationChange, method string, cipher *secrets.Cipher) (string, error) {
	var title string
	err := e.withSessionConversation(ctx, req.SessionConversationRef, cipher, func(ctx context.Context, binding store.Session, key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		operation, cancel := e.sessionOperationContext(ctx)
		defer cancel()
		switch method {
		case http.MethodPost:
			var err error
			title, err = e.client.Title(operation, key, binding.Conversation)
			return err
		case http.MethodPut:
			title = req.Title
			return e.client.RenameConversation(operation, key, binding.Conversation, title)
		case http.MethodDelete:
			err := e.client.DeleteConversation(operation, key, binding.Conversation)
			if err != nil && FromError(err).Status != http.StatusNotFound {
				return err
			}
			// A previous delete may have succeeded downstream while SQLite was busy.
			if cleanupErr := e.store.DeleteSession(operation, binding.TokenID, binding.Protocol, binding.SessionID); cleanupErr != nil {
				return cleanupErr
			}
			return err
		default:
			return NewError(http.StatusMethodNotAllowed, "method_not_allowed", "Действие недоступно")
		}
	})
	return title, err
}

func (e *Engine) withSessionConversation(ctx context.Context, ref SessionConversationRef, cipher *secrets.Cipher, run func(context.Context, store.Session, string) error) error {
	unlock, err := e.lockSession(ctx, sessionLockKey(ref.TokenID, ref.Protocol, ref.SessionID), nil)
	if err != nil {
		return err
	}
	defer unlock()
	gate := e.activeSessions()
	if err := gate.Acquire(ctx, 1); err != nil {
		return err
	}
	defer gate.Release(1)
	binding, err := e.store.GetSession(ctx, ref.TokenID, ref.Protocol, ref.SessionID)
	if err != nil {
		return err
	}
	if binding.Conversation != ref.Conversation {
		return NewError(http.StatusConflict, "conversation_changed", "Привязка изменилась. Откройте карточку диалога заново.")
	}
	if binding.PendingJSON != "" {
		return recoveryPending("Сначала завершите восстановление сессии в IDE.")
	}
	enc, err := e.store.KeySecretForToken(ctx, binding.TokenID)
	if err != nil {
		return err
	}
	key, err := cipher.Decrypt(enc)
	if err != nil {
		return err
	}
	return run(e.client.PinEndpoint(ctx), binding, key)
}

func (e *Engine) sessionOperationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	// 1C can continue processing after the browser disconnects. Keep the lock
	// until the response or the original deadline.
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(e.cfg.Snapshot().RequestTimeout.D())
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}
