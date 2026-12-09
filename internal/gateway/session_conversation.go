package gateway

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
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

// conversationConflict is returned when an admin card references a conversation
// that the session is no longer bound to. The HTTP layer maps it to 409 so the
// operator refreshes the card instead of the operation silently hitting an old
// dialogue.
func conversationConflict() *Error {
	return NewError(http.StatusConflict, "conversation_changed", "Привязка изменилась. Откройте карточку диалога заново.")
}

// cleanupFailed is returned when the upstream dialogue is gone/deleted but the
// local binding could not be removed after bounded retries. The row stays in
// place so the next admin operation reconciles it; the admin is told to retry.
func cleanupFailedErr(err error) *Error {
	return NewError(http.StatusServiceUnavailable, "session_cleanup_failed",
		"Диалог удалён в 1С:Напарнике, но локальная привязка не очистилась. Повторите операцию.")
}

// ChangeSessionConversation applies an admin operation to the currently bound 1C conversation.
func (e *Engine) ChangeSessionConversation(ctx context.Context, req SessionConversationChange, method string, cipher *secrets.Cipher) (string, error) {
	var title string
	err := e.withSessionConversation(ctx, req.SessionConversationRef, cipher, func(ctx context.Context, binding store.Session, key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The binding was read and fence-checked under the held session lock,
		// so binding.Conversation is the dialogue the admin card refers to.
		operation, cancel := e.sessionOperationContext(ctx)
		defer cancel()
		switch method {
		case http.MethodPost:
			var err error
			title, err = e.client.Title(operation, key, binding.Conversation)
			if err != nil {
				return e.reconcileIfMissing(operation, req.SessionConversationRef, binding.Conversation, err)
			}
			return nil
		case http.MethodPut:
			title = req.Title
			if err := e.client.RenameConversation(operation, key, binding.Conversation, title); err != nil {
				return e.reconcileIfMissing(operation, req.SessionConversationRef, binding.Conversation, err)
			}
			// Post-mutation fence: report a conflict if the bound dialogue moved
			// while the upstream call was in flight through any lock-bypassing
			// writer.
			if _, err := e.verifyConversationFence(operation, req.SessionConversationRef, binding.Conversation); err != nil {
				return err
			}
			return nil
		case http.MethodDelete:
			upstreamErr := e.client.DeleteConversation(operation, key, binding.Conversation)
			if upstreamErr != nil && FromError(upstreamErr).Status != http.StatusNotFound {
				return upstreamErr
			}
			// Upstream deletion is confirmed, or the dialogue was already absent
			// (404): the local binding must never survive this. Retry transient
			// SQLite contention inside the same call; if it still fails, leave
			// the row for the next admin operation to reconcile and report a
			// clear retryable conflict instead of a generic 502.
			if cleanupErr := e.deleteSessionBindingWithRetry(operation, req.SessionConversationRef); cleanupErr != nil {
				e.LogWarn("не удалось очистить локальную привязку после удаления диалога",
					"token_id", req.TokenID, "protocol", req.Protocol, "session_id", req.SessionID,
					"conversation", binding.Conversation, "err", cleanupErr)
				return cleanupFailedErr(cleanupErr)
			}
			// Preserve the upstream 404 so the HTTP layer can answer
			// «диалог уже отсутствует», while the local binding is now gone.
			return upstreamErr
		default:
			return NewError(http.StatusMethodNotAllowed, "method_not_allowed", "Действие недоступно")
		}
	})
	return title, err
}

// withSessionConversation serializes an admin conversation operation with every
// user request of the same IDE session: both paths acquire the same per-session
// lock key and the shared active-session gate. The lock is held until the whole
// operation (including local cleanup) finishes; queued user requests then proceed.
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
		return conversationConflict()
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

// verifyConversationFence re-reads the binding while the session lock is held
// and reports a 409 conflict when the session is bound to another dialogue.
func (e *Engine) verifyConversationFence(ctx context.Context, ref SessionConversationRef, want string) (store.Session, error) {
	current, err := e.store.GetSession(ctx, ref.TokenID, ref.Protocol, ref.SessionID)
	if err != nil {
		return store.Session{}, err
	}
	if current.Conversation != want {
		return current, conversationConflict()
	}
	return current, nil
}

// deleteSessionBindingWithRetry removes the binding together with its
// checkpoints. SQLite write contention is transient (busy_timeout plus pool
// contention), so a bounded retry keeps a single admin call from failing on a
// short storage stall; context cancellation aborts the wait.
func (e *Engine) deleteSessionBindingWithRetry(ctx context.Context, ref SessionConversationRef) error {
	var lastErr error
	const attempts = 3
	backoff := []time.Duration{0, 20 * time.Millisecond, 50 * time.Millisecond}
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			wait := backoff[attempt]
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		err := e.store.DeleteSession(ctx, ref.TokenID, ref.Protocol, ref.SessionID)
		if err == nil {
			return nil
		}
		lastErr = err
		if !isTransientStoreError(err) {
			// A closed database, constraint or context error will not heal
			// within this call; let the next admin operation retry instead.
			break
		}
	}
	return lastErr
}

// reconcileIfMissing clears a residual local binding when an admin mutation
// discovers that the bound dialogue no longer exists upstream. It returns the
// original error for non-404 failures and a normalized 404 gateway error after
// successful reconciliation. A cleanup failure is logged but does not mask the
// upstream result: the next operation retries the cleanup.
func (e *Engine) reconcileIfMissing(ctx context.Context, ref SessionConversationRef, conversation string, opErr error) error {
	if FromError(opErr).Status != http.StatusNotFound {
		return opErr
	}
	current, err := e.store.GetSession(ctx, ref.TokenID, ref.Protocol, ref.SessionID)
	if err == nil && current.Conversation == conversation {
		if cleanupErr := e.deleteSessionBindingWithRetry(ctx, ref); cleanupErr != nil {
			e.LogWarn("не удалось очистить привязку после 404 от 1С",
				"token_id", ref.TokenID, "protocol", ref.Protocol, "session_id", ref.SessionID,
				"conversation", conversation, "err", cleanupErr)
		}
	}
	return NewError(http.StatusNotFound, "conversation_not_found", "Диалог отсутствует в 1С:Напарнике")
}

// LogWarn logs a service-state warning without forcing every caller to nil-check
// the logger.
func (e *Engine) LogWarn(msg string, args ...any) {
	log := e.Log
	if log == nil {
		log = slog.Default()
	}
	log.Warn(msg, args...)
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

// isTransientStoreError reports whether a storage failure is worth retrying
// within the same operation: SQLite busy/locked errors and temporary I/O
// failures. Other errors (closed DB, constraint violations) are not retried.
func isTransientStoreError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked") ||
		strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "SQLITE_LOCKED") ||
		strings.Contains(msg, "disk I/O error")
}
