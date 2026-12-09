package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"naparnikadmin/internal/gateway"
	"naparnikadmin/internal/httpx"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/store"
)

func (s *Server) sessionConversation(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	tokenID, err := strconv.ParseInt(q.Get("token_id"), 10, 64)
	protocol, sessionID := q.Get("protocol"), q.Get("session_id")
	if err != nil || tokenID <= 0 || protocol == "" || sessionID == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Выберите сессию"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	session, err := s.Store.GetSession(ctx, tokenID, protocol, sessionID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && session.Conversation == "") {
		httpx.JSON(w, http.StatusNotFound, map[string]string{"error": "Привязка сессии к диалогу не найдена"})
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	if s.Upstream == nil {
		httpx.JSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Подключение к API Напарника недоступно"})
		return
	}
	enc, err := s.Store.KeySecretForToken(ctx, session.TokenID)
	if err != nil {
		s.fail(w, err)
		return
	}
	key, err := s.Cipher.Decrypt(enc)
	if err != nil {
		s.fail(w, err)
		return
	}
	conversation, err := s.Upstream.Conversation(ctx, key, session.Conversation)
	if err != nil {
		status, message := http.StatusBadGateway, "Не удалось получить историю от 1С:Напарника"
		switch gateway.FromError(err).Status {
		case http.StatusNotFound:
			status, message = http.StatusNotFound, "Диалог отсутствует в 1С:Напарнике"
		case http.StatusUnauthorized, http.StatusForbidden:
			status, message = http.StatusForbidden, "Текущий ключ не имеет доступа к диалогу в 1С:Напарнике"
		case http.StatusGatewayTimeout:
			status, message = http.StatusGatewayTimeout, "1С:Напарник не ответил вовремя"
		}
		httpx.JSON(w, status, map[string]string{"error": message})
		return
	}
	all, branch := conversationHistory(conversation.Messages, session.Parent)
	httpx.JSON(w, http.StatusOK, map[string]any{
		"uuid": session.Conversation, "parent": session.Parent, "title": conversation.Title,
		"created_at": conversation.CreatedAt, "details": conversation.Details,
		"history": all, "branch": branch, "recovery_pending": session.PendingJSON != "",
	})
}

func (s *Server) changeSessionConversation(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var req gateway.SessionConversationChange
	if err := httpx.ReadJSON(w, r, &req, 16<<10); err != nil || req.TokenID <= 0 || req.Protocol == "" || req.SessionID == "" || req.Conversation == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Выберите сессию и диалог"})
		return
	}
	req.Title = strings.TrimSpace(req.Title)
	if r.Method == http.MethodPut && req.Title == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Введите название диалога"})
		return
	}
	if s.ChangeConversation == nil {
		httpx.JSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Управление диалогом недоступно"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.Cfg.Snapshot().RequestTimeout.D())
	defer cancel()
	title, err := s.ChangeConversation(ctx, req, r.Method)
	if err == nil {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		httpx.JSON(w, http.StatusOK, map[string]string{"title": title})
		return
	}
	status, message := http.StatusBadGateway, "1С не подтвердила операцию. Обновите карточку перед повтором."
	var denied *gateway.Error
	switch {
	case errors.As(err, &denied) && denied.Code == "session_cleanup_failed":
		status, message = denied.Status, denied.Message
	case errors.As(err, &denied) && denied.Status == http.StatusConflict:
		status, message = denied.Status, denied.Message
	case errors.Is(err, store.ErrNotFound):
		status, message = http.StatusNotFound, "Привязка сессии к диалогу не найдена"
	default:
		switch gateway.FromError(err).Status {
		case http.StatusNotFound:
			status, message = http.StatusNotFound, "Диалог уже отсутствует в 1С:Напарнике"
		case http.StatusConflict:
			status, message = http.StatusConflict, "1С уже обрабатывает диалог. Дождитесь завершения запроса."
		case http.StatusFailedDependency:
			if r.Method == http.MethodPost {
				status, message = http.StatusFailedDependency, "1С:Напарнику не хватило контекста для генерации названия. Задайте диалогу ещё один вопрос или сохраните название вручную."
			}
		case http.StatusUnauthorized, http.StatusForbidden:
			status, message = http.StatusForbidden, "Текущий ключ не имеет доступа к диалогу в 1С:Напарнике"
		case http.StatusGatewayTimeout:
			status, message = http.StatusGatewayTimeout, "Истекло время ожидания. Обновите карточку перед повтором."
		}
	}
	httpx.JSON(w, status, map[string]string{"error": message})
}

func (s *Server) compactSessionConversation(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var req gateway.SessionCompactRequest
	if err := httpx.ReadJSON(w, r, &req, 16<<10); err != nil || req.TokenID <= 0 || req.Protocol == "" || req.SessionID == "" || req.Conversation == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Выберите сессию и диалог"})
		return
	}
	req.Instruction = strings.TrimSpace(req.Instruction)
	if utf8.RuneCountInString(req.Instruction) > 1000 {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Инструкция должна содержать не более 1000 символов"})
		return
	}
	if s.CompactSession == nil {
		httpx.JSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Сжатие контекста недоступно"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.Cfg.Snapshot().RequestTimeout.D())
	defer cancel()
	result, err := s.CompactSession(ctx, req)
	if err == nil {
		httpx.JSON(w, http.StatusOK, result)
		return
	}
	code, message := http.StatusBadGateway, "1С не подтвердила результат сжатия. Обновите карточку перед повтором."
	var denied *gateway.Error
	if errors.As(err, &denied) && denied.Status == http.StatusConflict {
		code, message = denied.Status, denied.Message
	} else if errors.Is(err, store.ErrNotFound) {
		code, message = http.StatusNotFound, "Привязка сессии к диалогу не найдена"
	} else {
		switch gateway.FromError(err).Status {
		case http.StatusUnauthorized, http.StatusForbidden:
			code, message = http.StatusForbidden, "Текущий ключ не имеет доступа к диалогу в 1С:Напарнике"
		case http.StatusNotFound:
			code, message = http.StatusNotFound, "Диалог отсутствует в 1С:Напарнике"
		case http.StatusConflict:
			code, message = http.StatusConflict, "1С уже обрабатывает диалог. Дождитесь завершения запроса."
		case http.StatusGatewayTimeout:
			code, message = http.StatusGatewayTimeout, "Истекло время ожидания. Обновите карточку перед повтором."
		}
	}
	httpx.JSON(w, code, map[string]string{"error": message})
}

const conversationPreviewLimit = 100

type conversationView struct {
	Messages []conversationMessage `json:"messages"`
	Total    int                   `json:"total"`
}

type conversationMessage struct {
	ID          string   `json:"uuid"`
	Parent      string   `json:"parent_uuid,omitempty"`
	Role        string   `json:"role"`
	CreatedAt   string   `json:"created_at,omitempty"`
	Text        string   `json:"text,omitempty"`
	Truncated   bool     `json:"truncated,omitempty"`
	Tools       []string `json:"tools,omitempty"`
	ToolCallID  string   `json:"tool_call_id,omitempty"`
	ToolStatus  string   `json:"tool_status,omitempty"`
	OnBranch    bool     `json:"on_branch,omitempty"`
	BranchPoint bool     `json:"branch_point,omitempty"`
}

func conversationHistory(messages []naparnik.ConversationMessage, parent string) (all, branch conversationView) {
	parents := make(map[string]string, len(messages))
	children := make(map[string]int, len(messages))
	for _, msg := range messages {
		if msg.UUID != "" {
			parents[msg.UUID] = msg.ParentUUID
			children[msg.ParentUUID]++
		}
	}
	active := make(map[string]bool)
	for id := parent; id != "" && !active[id]; {
		previous, found := parents[id]
		if !found {
			break
		}
		active[id] = true
		id = previous
	}
	all.Messages, branch.Messages = []conversationMessage{}, []conversationMessage{}
	for _, msg := range slices.Backward(messages) {
		if msg.UUID == "" || (msg.Role != "user" && msg.Role != "assistant" && msg.Role != "tool") {
			continue
		}
		all.Total++
		onBranch := active[msg.UUID]
		if onBranch {
			branch.Total++
		}
		addAll := len(all.Messages) < conversationPreviewLimit
		addBranch := onBranch && len(branch.Messages) < conversationPreviewLimit
		if addAll || addBranch {
			view := previewConversationMessage(msg)
			view.OnBranch, view.BranchPoint = onBranch, children[msg.UUID] > 1
			if addAll {
				all.Messages = append(all.Messages, view)
			}
			if addBranch {
				branch.Messages = append(branch.Messages, view)
			}
		}
	}
	slices.Reverse(all.Messages)
	slices.Reverse(branch.Messages)
	return all, branch
}

func previewConversationMessage(msg naparnik.ConversationMessage) conversationMessage {
	view := conversationMessage{ID: msg.UUID, Parent: msg.ParentUUID, Role: msg.Role, CreatedAt: msg.CreatedAt}
	switch msg.Role {
	case "user":
		_ = json.Unmarshal(msg.Content, &view.Text)
	case "assistant":
		var content naparnik.AssistantContent
		if json.Unmarshal(msg.Content, &content) == nil {
			view.Text = content.Content
			for _, tool := range content.ToolCalls {
				if tool.Function.Name != "" {
					view.Tools = append(view.Tools, tool.Function.Name)
				}
			}
		}
	case "tool":
		var result struct {
			ID     string `json:"tool_call_id"`
			Status string `json:"status"`
		}
		if json.Unmarshal(msg.Content, &result) == nil {
			view.ToolCallID, view.ToolStatus = result.ID, result.Status
		}
	}
	const maxChars = 4000
	var count int
	for i := range view.Text {
		if count == maxChars {
			view.Text, view.Truncated = view.Text[:i], true
			break
		}
		count++
	}
	return view
}
