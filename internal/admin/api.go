package admin

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/gateway"
	"naparnikadmin/internal/httpx"
	"naparnikadmin/internal/monitor"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

// Server — HTTP-слой админки.
type Server struct {
	ChangeConversation func(context.Context, gateway.SessionConversationChange, string) (string, error)
	CompactSession     func(context.Context, gateway.SessionCompactRequest) (gateway.SessionCompactResult, error)
	ResetSession       func(context.Context, int64, string, string) error
	ResetAllSessions   func(context.Context) (int64, error)
	Store              *store.Store
	Cipher             *secrets.Cipher
	Monitor            *monitor.Poller
	Upstream           *naparnik.Client
	Cfg                *config.Runtime
	Log                *slog.Logger
	Auth               *Auth
	ApplyListeners     func([]config.Listener, func() error) error
}

// Handler собирает маршруты админки.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	userRoutes := map[string]bool{}
	userRoute := func(pattern string, h http.HandlerFunc) {
		userRoutes[pattern] = true
		mux.HandleFunc(pattern, h)
	}

	mux.HandleFunc("GET /api/state", s.state)
	mux.HandleFunc("POST /api/login", s.login)
	userRoute("POST /api/logout", s.logout)
	mux.HandleFunc("POST /api/password", s.setPassword)
	userRoute("PUT /api/password", s.changeOwnPassword)
	mux.HandleFunc("GET /api/users", s.listUsers)
	mux.HandleFunc("POST /api/users", s.createUser)
	mux.HandleFunc("PATCH /api/users/{id}", s.updateUser)

	mux.HandleFunc("GET /api/overview", s.overview)

	userRoute("GET /api/keys", s.listKeys)
	userRoute("POST /api/keys", s.createKey)
	userRoute("PATCH /api/keys/{id}", s.ownedObject(s.updateKey, false))
	userRoute("DELETE /api/keys/{id}", s.ownedObject(s.deleteKey, false))
	userRoute("POST /api/keys/{id}/refresh", s.ownedObject(s.refreshKey, false))
	userRoute("POST /api/keys/{id}/reveal", s.ownedObject(s.revealKey, false))
	userRoute("GET /api/keys/{id}/usage", s.ownedObject(s.keyUsage, false))

	userRoute("GET /api/tokens", s.listTokens)
	userRoute("POST /api/tokens", s.createToken)
	userRoute("PATCH /api/tokens/{id}", s.ownedObject(s.updateToken, true))
	userRoute("POST /api/tokens/{id}/revoke", s.ownedObject(s.revokeToken, true))
	userRoute("POST /api/tokens/{id}/reveal", s.ownedObject(s.revealToken, true))
	userRoute("POST /api/tokens/{id}/rotate", s.ownedObject(s.rotateToken, true))

	mux.HandleFunc("GET /api/sessions", s.listSessions)
	mux.HandleFunc("GET /api/sessions/conversation", s.sessionConversation)
	mux.HandleFunc("POST /api/sessions/conversation/title", s.changeSessionConversation)
	mux.HandleFunc("PUT /api/sessions/conversation/title", s.changeSessionConversation)
	mux.HandleFunc("DELETE /api/sessions/conversation", s.changeSessionConversation)
	mux.HandleFunc("POST /api/sessions/conversation/compact", s.compactSessionConversation)
	mux.HandleFunc("DELETE /api/sessions", s.deleteSession)
	mux.HandleFunc("DELETE /api/sessions/all", s.deleteAllSessions)

	userRoute("GET /api/logs", s.logs)
	userRoute("GET /api/logs/export", s.exportLogs)
	mux.HandleFunc("POST /api/logs/purge", s.purgeLogs)

	mux.HandleFunc("GET /api/listeners", s.getListeners)
	mux.HandleFunc("PUT /api/listeners", s.putListeners)

	mux.HandleFunc("GET /api/settings", s.getSettings)
	mux.HandleFunc("GET /api/server-tools", s.recentServerTools)
	mux.HandleFunc("GET /api/server-tools/stats", s.serverToolStats)
	mux.HandleFunc("DELETE /api/server-tools/stats", s.purgeServerToolStats)
	mux.HandleFunc("PUT /api/settings", s.putSettings)
	mux.HandleFunc("POST /api/settings/alerts/test", s.testAlert)
	mux.HandleFunc("GET /api/alerts/history", s.alertHistory)
	mux.HandleFunc("POST /api/alerts/history/{id}/retry", s.retryAlert)

	mux.HandleFunc("GET /api/connect", s.connect)
	mux.HandleFunc("POST /api/connect/check", s.checkConnection)

	mux.HandleFunc("POST /api/transfer/export", s.transferExport)
	mux.HandleFunc("POST /api/transfer/import", s.transferImport)

	return s.middleware(mux, userRoutes)
}

func (s *Server) middleware(next *http.ServeMux, userRoutes map[string]bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			_, pattern := next.Handler(r)
			switch pattern {
			case "GET /api/state", "POST /api/login":
				// Account rechecks the current revision when a cookie is used.
				// Public login does not need to hold the access lock while reading the request.
				next.ServeHTTP(w, r)
				return
			}
			switch pattern {
			case "POST /api/password", "PUT /api/password", "PATCH /api/users/{id}", "PATCH /api/keys/{id}", "PATCH /api/tokens/{id}", "POST /api/transfer/import":
				s.Auth.accessMu.Lock()
				defer s.Auth.accessMu.Unlock()
			default:
				s.Auth.accessMu.RLock()
				defer s.Auth.accessMu.RUnlock()
			}
			switch pattern {
			case "POST /api/password":
				next.ServeHTTP(w, r)
				return
			}
			user, ok := s.Auth.Account(r)
			if !ok {
				httpx.JSON(w, http.StatusUnauthorized, map[string]any{"error": "Требуется вход в админку"})
				return
			}
			if user.Role != store.RoleAdmin && !userRoutes[pattern] {
				s.fail(w, &apiError{Status: http.StatusForbidden, Message: "Доступно только администратору"})
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), accountContextKey{}, user))
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				if r.Header.Get("X-Requested-With") == "" {
					httpx.JSON(w, http.StatusForbidden, map[string]any{"error": "Запрос без заголовка X-Requested-With отклонён"})
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- авторизация ----------

func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	user, ok := s.Auth.Account(r)
	httpx.JSON(w, http.StatusOK, map[string]any{
		"initialized":   s.Auth.Initialized(r.Context()),
		"authenticated": ok,
		"role":          user.Role,
		"username":      user.Username,
	})
}

func (s *Server) setPassword(w http.ResponseWriter, r *http.Request) {
	if s.Auth.Initialized(r.Context()) {
		user, ok := s.Auth.Account(r)
		if !ok {
			s.fail(w, &apiError{Status: http.StatusUnauthorized, Message: "Требуется вход в админку"})
			return
		}
		if user.ID != 0 || r.Header.Get("X-Requested-With") == "" {
			s.fail(w, &apiError{Status: http.StatusForbidden, Message: "Недостаточно прав для смены пароля администратора"})
			return
		}
		s.changePassword(w, r, user)
		return
	}
	var req struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if err := s.Auth.SetPassword(r.Context(), req.Password); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	value, err := s.Auth.Login(r.Context(), req.Password)
	if err != nil {
		httpx.JSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	SetCookie(w, r, value)
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) changeOwnPassword(w http.ResponseWriter, r *http.Request) {
	s.changePassword(w, r, accountOf(r))
}

func (s *Server) changePassword(w http.ResponseWriter, r *http.Request, user store.User) {
	var req struct {
		CurrentPassword string `json:"current_password"`
		Password        string `json:"password"`
	}
	if err := httpx.ReadJSON(w, r, &req, 64<<10); err != nil {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Не удалось разобрать запрос"})
		return
	}
	value, err := s.Auth.changePassword(r.Context(), user, req.CurrentPassword, req.Password)
	if err != nil {
		s.fail(w, err)
		return
	}
	SetCookie(w, r, value)
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	value, err := s.Auth.LoginUser(r.Context(), normalizeUsername(req.Username), req.Password)
	if err != nil {
		status := http.StatusUnauthorized
		var ae *apiError
		if errors.As(err, &ae) {
			status = ae.Status
		}
		httpx.JSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	SetCookie(w, r, value)
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	ClearCookie(w, r)
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------- обзор ----------

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	ov, err := s.Monitor.Overview(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, ov)
}

// ---------- ключи ----------

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.Store.ListKeysForOwner(r.Context(), ownerFilter(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	if keys == nil {
		keys = []store.Key{}
	}
	s.normalizeHints(r.Context(), keys)
	httpx.JSON(w, http.StatusOK, keys)
}

// normalizeHints приводит подсказки ключей к текущему формату.
// Раньше подсказкой были последние 4 символа ключа («…Key1»), что ничего
// не говорит о ключе; теперь это начало и хвост. Расхождение исправляем
// на месте, чтобы старые записи не остались с бесполезной подсказкой.
func (s *Server) normalizeHints(ctx context.Context, keys []store.Key) {
	for i := range keys {
		enc, err := s.Store.KeySecret(ctx, keys[i].ID)
		if err != nil {
			continue
		}
		plain, err := s.Cipher.Decrypt(enc)
		if err != nil {
			continue
		}
		hint := secrets.KeyHint(plain)
		if hint == keys[i].KeyHint {
			continue
		}
		if err := s.Store.UpdateKeyHint(ctx, keys[i].ID, hint); err != nil {
			continue
		}
		keys[i].KeyHint = hint
	}
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OwnerIDs    *[]int64 `json:"owner_ids"`
		Name        string   `json:"name"`
		Key         string   `json:"key"`
		TariffLabel string   `json:"tariff_label"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	req.Key = strings.TrimSpace(req.Key)
	if req.Key == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Ключ Напарника обязателен"})
		return
	}
	if req.Name == "" {
		req.Name = "Ключ " + time.Now().Format("02.01.2006 15:04")
	}
	req.Name = strings.TrimSpace(req.Name)
	owner := ownerFilter(r)
	var owners []int64
	if owner > 0 {
		owners = []int64{owner}
	}
	if req.OwnerIDs != nil {
		if owner != 0 {
			s.fail(w, &apiError{Status: http.StatusForbidden, Message: "Менять владельцев может только администратор"})
			return
		}
		owners = *req.OwnerIDs
		if err := s.validateOwners(r.Context(), owners); err != nil {
			s.fail(w, err)
			return
		}
	}
	if busy, err := s.Store.KeyNameExistsForOwner(r.Context(), req.Name, 0, ownerFilter(r)); err != nil {
		s.fail(w, err)
		return
	} else if busy {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{
			"error": "Ключ с названием «" + req.Name + "» уже есть — задайте другое название, чтобы их не путать",
		})
		return
	}
	enc, err := s.Cipher.Encrypt(req.Key)
	if err != nil {
		s.fail(w, err)
		return
	}
	hint := secrets.KeyHint(req.Key)
	id, err := s.Store.CreateOwnedKey(r.Context(), req.Name, hint, req.TariffLabel, enc, owners)
	if err != nil {
		s.fail(w, err)
		return
	}
	// Сразу проверяем ключ, чтобы в списке был статус и бюджет.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		_, _ = s.Monitor.Refresh(ctx, id)
	}()
	key, err := s.Store.GetKey(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, key)
}

func (s *Server) updateKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	key, err := s.Store.GetKey(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	var req struct {
		OwnerIDs        *[]int64               `json:"owner_ids"`
		Name            *string                `json:"name"`
		TariffLabel     *string                `json:"tariff_label"`
		Disabled        *bool                  `json:"disabled"`
		Key             *string                `json:"key"`
		ServerToolRules config.ServerToolRules `json:"server_tool_rules"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if ownerFilter(r) > 0 && (req.OwnerIDs != nil || req.ServerToolRules != nil) {
		s.fail(w, &apiError{Status: http.StatusForbidden, Message: "Владельцы и правила серверных инструментов меняются администратором"})
		return
	}
	if req.OwnerIDs != nil {
		if err := s.validateOwners(r.Context(), *req.OwnerIDs); err != nil {
			s.fail(w, err)
			return
		}
	}
	if err := req.ServerToolRules.Validate(); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var encrypted []byte
	var hint string
	if req.Key != nil {
		plain := strings.TrimSpace(*req.Key)
		if plain != "" {
			encrypted, err = s.Cipher.Encrypt(plain)
			if err != nil {
				s.fail(w, err)
				return
			}
			hint = secrets.KeyHint(plain)
		}
	}
	name := key.Name
	if req.Name != nil {
		name = strings.TrimSpace(*req.Name)
		if name != key.Name {
			if busy, err := s.Store.KeyNameExistsForOwner(r.Context(), name, id, ownerFilter(r)); err != nil {
				s.fail(w, err)
				return
			} else if busy {
				httpx.JSON(w, http.StatusBadRequest, map[string]any{
					"error": "Ключ с названием «" + name + "» уже есть — задайте другое название, чтобы их не путать",
				})
				return
			}
		}
	}
	tariff := key.TariffLabel
	if req.TariffLabel != nil {
		tariff = *req.TariffLabel
	}
	disabled := key.Disabled
	if req.Disabled != nil {
		disabled = *req.Disabled
	}
	if err := s.Store.UpdateKey(r.Context(), id, store.KeyUpdate{
		Name: name, TariffLabel: tariff, Disabled: disabled, OwnerIDs: req.OwnerIDs,
		ServerToolRules: req.ServerToolRules, Secret: encrypted, Hint: hint,
	}); err != nil {
		s.fail(w, err)
		return
	}
	updated, _ := s.Store.GetKey(r.Context(), id)
	httpx.JSON(w, http.StatusOK, updated)
}

func (s *Server) deleteKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	if err := s.Store.DeleteKey(r.Context(), id); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) refreshKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	sample, err := s.Monitor.Refresh(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, sample)
}

func (s *Server) revealKey(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	enc, err := s.Store.KeySecret(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	plain, err := s.Cipher.Decrypt(enc)
	if err != nil {
		s.fail(w, err)
		return
	}
	// Показ секрета — событие, о котором стоит оставить след в журнале.
	s.Log.Info("ключ Напарника показан в админке", "key_id", id, "remote", r.RemoteAddr)
	httpx.JSON(w, http.StatusOK, map[string]any{"key": plain})
}

func (s *Server) keyUsage(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	q := r.URL.Query()
	tokenID, err := parseOptInt64(q, "token_id")
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	now := time.Now().Truncate(time.Second)
	since := now.Add(-24 * time.Hour)
	switch q.Get("range") {
	case "7d":
		since = now.Add(-7 * 24 * time.Hour)
	case "30d":
		since = now.Add(-30 * 24 * time.Hour)
	}
	// Время в журнале хранится в секундах. Включаем текущую секунду.
	usage, err := s.Monitor.Usage(r.Context(), id, tokenID, since, now.Add(time.Second))
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, usage)
}

// ---------- токены ----------

func (s *Server) listTokens(w http.ResponseWriter, r *http.Request) {
	keyID, err := parseOptInt64(r.URL.Query(), "key_id")
	if err != nil {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: err.Error()})
		return
	}
	tokens, err := s.Store.ListTokensForOwner(r.Context(), keyID, ownerFilter(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	if tokens == nil {
		tokens = []store.Token{}
	}
	httpx.JSON(w, http.StatusOK, tokens)
}

func (s *Server) createToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		KeyID       int64  `json:"key_id"`
		Name        string `json:"name"`
		Provider    string `json:"provider"`
		StreamMode  string `json:"stream_mode"`
		ServerTools string `json:"server_tools"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if req.KeyID == 0 {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не указан ключ Напарника"})
		return
	}
	if err := s.requireKeyOwner(r, req.KeyID); err != nil {
		s.fail(w, err)
		return
	}
	if _, err := s.Store.GetKey(r.Context(), req.KeyID); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Ключ Напарника не найден"})
		return
	}
	if req.Name == "" {
		req.Name = "Токен " + time.Now().Format("02.01.2006 15:04")
	}
	if req.ServerTools == "" {
		req.ServerTools = "auto"
	}
	token, err := secrets.NewToken()
	if err != nil {
		s.fail(w, err)
		return
	}
	enc, err := s.Cipher.Encrypt(token.Plain)
	if err != nil {
		s.fail(w, err)
		return
	}
	id, err := s.Store.CreateToken(r.Context(), store.Token{
		KeyID: req.KeyID, Name: req.Name, Provider: req.Provider, Prefix: token.Prefix,
		StreamMode: req.StreamMode, ServerTools: req.ServerTools, Enabled: true,
	}, token.Hash, string(enc))
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{
		"id": id, "token": token.Plain, "prefix": token.Prefix,
		"name": req.Name, "provider": req.Provider, "key_id": req.KeyID,
	})
}

func (s *Server) updateToken(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	tokens, err := s.Store.ListTokensForOwner(r.Context(), 0, ownerFilter(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	var cur *store.Token
	for i := range tokens {
		if tokens[i].ID == id {
			cur = &tokens[i]
			break
		}
	}
	if cur == nil {
		httpx.JSON(w, http.StatusNotFound, map[string]any{"error": "Токен не найден"})
		return
	}
	var req struct {
		KeyID       *int64  `json:"key_id"`
		Name        *string `json:"name"`
		Provider    *string `json:"provider"`
		StreamMode  *string `json:"stream_mode"`
		ServerTools *string `json:"server_tools"`
		Enabled     *bool   `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if req.KeyID != nil && *req.KeyID != cur.KeyID {
		if err := s.requireKeyOwner(r, *req.KeyID); err != nil {
			s.fail(w, err)
			return
		}
		if _, err := s.Store.GetKey(r.Context(), *req.KeyID); err != nil {
			httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Ключ Напарника не найден"})
			return
		}
		cur.KeyID = *req.KeyID
	}
	if req.Name != nil {
		cur.Name = *req.Name
	}
	if req.Provider != nil {
		cur.Provider = *req.Provider
	}
	if req.StreamMode != nil {
		cur.StreamMode = *req.StreamMode
	}
	if req.ServerTools != nil {
		cur.ServerTools = *req.ServerTools
	}
	if req.Enabled != nil {
		cur.Enabled = *req.Enabled
	}
	if err := s.Store.UpdateToken(r.Context(), *cur); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, cur)
}

func (s *Server) revokeToken(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	if err := s.Store.RevokeToken(r.Context(), id); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

// revealToken возвращает полное значение токена, чтобы его можно было передать сотруднику.
func (s *Server) revealToken(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	enc, err := s.Store.TokenSecret(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	if enc == "" {
		httpx.JSON(w, http.StatusConflict, map[string]any{
			"error": "Значение этого токена не сохранено: он выпущен до появления этой возможности. Выпустите новый токен.",
		})
		return
	}
	plain, err := s.Cipher.Decrypt([]byte(enc))
	if err != nil {
		s.fail(w, err)
		return
	}
	name := "?"
	if tokens, err := s.Store.ListTokens(r.Context(), 0); err == nil {
		for i := range tokens {
			if tokens[i].ID == id {
				name = tokens[i].Name
				break
			}
		}
	}
	// Показ значения токена — событие для журнала: токен уходит сотруднику.
	s.Log.Info("токен показан в админке", "token_id", id, "name", name, "remote", r.RemoteAddr)
	httpx.JSON(w, http.StatusOK, map[string]any{"token": plain})
}

// rotateToken выпускает новое значение для существующего токена.
// Настройки (ключ, провайдер, поток) сохраняются, старое значение перестаёт работать.
func (s *Server) rotateToken(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Неверный id"})
		return
	}
	name := "?"
	if tokens, err := s.Store.ListTokens(r.Context(), 0); err == nil {
		found := false
		for i := range tokens {
			if tokens[i].ID == id {
				name = tokens[i].Name
				found = true
				break
			}
		}
		if !found {
			httpx.JSON(w, http.StatusNotFound, map[string]any{"error": "Токен не найден"})
			return
		}
	}
	token, err := secrets.NewToken()
	if err != nil {
		s.fail(w, err)
		return
	}
	enc, err := s.Cipher.Encrypt(token.Plain)
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := s.Store.RotateToken(r.Context(), id, token.Hash, token.Prefix, string(enc)); err != nil {
		s.fail(w, err)
		return
	}
	s.Log.Info("токен перевыпущен", "token_id", id, "name", name, "remote", r.RemoteAddr)
	httpx.JSON(w, http.StatusOK, map[string]any{
		"id": id, "token": token.Plain, "prefix": token.Prefix,
	})
}

// ---------- сессии ----------

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request) {
	sessions, err := s.Store.ListSessions(r.Context(), 200)
	if err != nil {
		s.fail(w, err)
		return
	}
	if sessions == nil {
		sessions = []store.Session{}
	}
	httpx.JSON(w, http.StatusOK, sessions)
}

func (s *Server) deleteSession(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	tokenID, _ := strconv.ParseInt(q.Get("token_id"), 10, 64)
	protocol := q.Get("protocol")
	sessionID := q.Get("session_id")
	if tokenID == 0 || protocol == "" || sessionID == "" {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Нужны token_id, protocol и session_id"})
		return
	}
	reset := s.ResetSession
	if reset == nil {
		reset = s.Store.DeleteSession
	}
	if err := reset(r.Context(), tokenID, protocol, sessionID); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) deleteAllSessions(w http.ResponseWriter, r *http.Request) {
	reset := s.ResetAllSessions
	if reset == nil {
		reset = s.Store.DeleteAllSessions
	}
	count, err := reset(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"deleted": count})
}

// ---------- журнал ----------

func (s *Server) logs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f, err := parseLogFilter(q)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	f.OwnerID = ownerFilter(r)
	f.AllowOwnedRequestText = accountOf(r).CanViewRequestText
	f.Limit = atoiDefault(q.Get("limit"), 50)
	f.Offset = atoiDefault(q.Get("offset"), 0)
	entries, total, err := s.Store.QueryLog(r.Context(), f)
	if err != nil {
		s.fail(w, err)
		return
	}
	if entries == nil {
		entries = []store.LogEntry{}
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, map[string]any{
		"entries": entries, "total": total, "can_view_request_text": f.OwnerID == 0 || f.AllowOwnedRequestText,
	})
}

// parseLogFilter разбирает общие условия отбора журнала: протокол, ключ, токен,
// статус, окно «от/до». Один разбор на список и выгрузку — иначе фильтры в них
// разъезжаются.
func parseLogFilter(q url.Values) (store.LogFilter, error) {
	f := store.LogFilter{Protocol: q.Get("protocol"), StatusGroup: q.Get("status_group"), ErrorCause: q.Get("error_cause"), TraceGroup: q.Get("trace_group")}
	if !store.ValidLogErrorCause(f.ErrorCause) {
		return f, errors.New("Неизвестная причина ошибки")
	}
	switch f.TraceGroup {
	case "", "queue", "recovery":
	default:
		return f, errors.New("Неизвестная группа этапов запроса")
	}
	switch f.StatusGroup {
	case "", "errors", "success":
	default:
		return f, errors.New("Неизвестная группа статусов")
	}
	var err error
	if f.KeyID, err = parseOptInt64(q, "key_id"); err != nil {
		return f, err
	}
	if f.TokenID, err = parseOptInt64(q, "token_id"); err != nil {
		return f, err
	}
	status, err := parseOptInt64(q, "status")
	if err != nil {
		return f, err
	}
	f.Status = int(status)

	hoursRaw := strings.TrimSpace(q.Get("hours"))
	fromRaw := strings.TrimSpace(q.Get("from"))
	if hoursRaw != "" && fromRaw != "" {
		return f, errors.New("Укажите либо hours, либо from — не оба сразу")
	}
	if hoursRaw != "" {
		hours, err := strconv.ParseInt(hoursRaw, 10, 64)
		const maxHours = (1<<63 - 1) / int64(time.Hour)
		if err != nil || hours < 0 || hours > maxHours {
			return f, fmt.Errorf("Неверное число часов: %s", hoursRaw)
		}
		if hours > 0 {
			f.Since = time.Now().Add(-time.Duration(hours) * time.Hour)
		}
	}
	if v := fromRaw; v != "" {
		t, err := parseLogTime(v, false)
		if err != nil {
			return f, fmt.Errorf("Неверная дата «от»: %s", v)
		}
		f.Since = t
	}
	if v := strings.TrimSpace(q.Get("to")); v != "" {
		t, err := parseLogTime(v, true)
		if err != nil {
			return f, fmt.Errorf("Неверная дата «до»: %s", v)
		}
		f.Until = t
	}
	if !f.Since.IsZero() && !f.Until.IsZero() && f.Until.Before(f.Since) {
		return f, errors.New("Дата «до» раньше даты «от»")
	}
	return f, nil
}

func parseOptInt64(q url.Values, name string) (int64, error) {
	raw := strings.TrimSpace(q.Get(name))
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("Неверное значение %s: %s", name, raw)
	}
	return value, nil
}

// parseLogTime разбирает дату из фильтра. Принимает значение поля datetime-local
// (2026-11-27T14:30), дату без времени и RFC3339. Верхняя граница включает
// указанную минуту целиком: «до 14:30» означает «по 14:30:59».
func parseLogTime(raw string, upper bool) (time.Time, error) {
	layouts := []string{
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
		time.RFC3339,
	}
	for _, layout := range layouts {
		t, err := time.ParseInLocation(layout, raw, time.Local)
		if err != nil {
			continue
		}
		if !upper {
			return t, nil
		}
		switch {
		case layout == "2006-01-02":
			// Дата без времени — весь день целиком.
			return t.AddDate(0, 0, 1).Add(-time.Second), nil
		case !strings.Contains(layout, "05"):
			return t.Add(time.Minute - time.Second), nil
		}
		return t, nil
	}
	return time.Time{}, errors.New("неподдерживаемый формат даты")
}

// purgeLogs удаляет старые записи журнала запросов. days=0 — удалить всё.
func (s *Server) purgeLogs(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Days int `json:"days"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if req.Days < 0 {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Срок хранения не может быть отрицательным"})
		return
	}
	var before time.Time
	if req.Days > 0 {
		before = time.Now().AddDate(0, 0, -req.Days)
	}
	deleted, err := s.Store.PurgeLog(r.Context(), before)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.Log.Info("журнал запросов очищен", "deleted", deleted, "days", req.Days)
	httpx.JSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

// exportLogs отдаёт журнал файлом CSV (разделитель «;», UTF-8 с BOM — открывается в Excel).
func (s *Server) exportLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f, err := parseLogFilter(q)
	if err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	f.OwnerID = ownerFilter(r)
	f.AllowOwnedRequestText = accountOf(r).CanViewRequestText
	f.All = true
	entries, _, err := s.Store.QueryLog(r.Context(), f)
	if err != nil {
		s.fail(w, err)
		return
	}
	tokens, err := s.Store.ListTokensForOwner(r.Context(), 0, f.OwnerID)
	if err != nil {
		s.fail(w, err)
		return
	}
	tokenName := make(map[int64]string, len(tokens))
	for _, t := range tokens {
		tokenName[t.ID] = t.Name
	}

	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Disposition",
		fmt.Sprintf(`attachment; filename="naparnik-journal-%s.csv"`, time.Now().Format("20060102-1504")))
	_, _ = w.Write([]byte{0xEF, 0xBB, 0xBF}) // BOM: Excel иначе не распознаёт UTF-8

	cw := csv.NewWriter(w)
	cw.Comma = ';'
	_ = cw.Write([]string{"Время", "Токен", "Протокол", "Модель", "Статус", "Ошибка",
		"Токены запроса", "Токены ответа", "Из кэша", "Задержка, мс", "Поток", "Запрос"})
	for _, e := range entries {
		name := tokenName[e.TokenID]
		if name == "" {
			name = "#" + strconv.FormatInt(e.TokenID, 10)
		}
		stream := "нет"
		if e.Stream {
			stream = "да"
		}
		_ = cw.Write([]string{
			e.TS.Format("2006-01-02 15:04:05"), name, e.Protocol, e.Model,
			strconv.Itoa(e.Status), e.ErrorType,
			strconv.Itoa(e.PromptTokens), strconv.Itoa(e.CompTokens), strconv.Itoa(e.CachedTokens),
			strconv.Itoa(e.LatencyMS), stream, e.Prompt,
		})
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		s.Log.Warn("не удалось выгрузить журнал", "err", err)
	}
}

// ---------- слушатели ----------

func (s *Server) getListeners(w http.ResponseWriter, r *http.Request) {
	httpx.JSON(w, http.StatusOK, s.Cfg.Snapshot().Listeners)
}

// validateListeners проверяет набор слушателей из админки. Структурная часть
// общая с переносом настроек (config.ValidateListeners), здесь добавляется
// проверка файлов сертификатов: в админке они должны существовать сразу.
func validateListeners(list []config.Listener) error {
	if err := config.ValidateListeners(list); err != nil {
		return err
	}
	for _, l := range list {
		if l.Disabled {
			continue
		}
		if err := validateTLSFiles(l); err != nil {
			return err
		}
	}
	return nil
}

// validateTLSFiles проверяет пару путей к сертификату включённого слушателя.
// Один путь без другого означал бы молчаливый откат к HTTP, поэтому это ошибка,
// а не предупреждение.
func validateTLSFiles(l config.Listener) error {
	if l.CertFile == "" && l.KeyFile == "" {
		return nil
	}
	if l.CertFile == "" || l.KeyFile == "" {
		return fmt.Errorf("Слушатель %s: нужны оба файла — сертификат и ключ", l.Addr)
	}
	for _, p := range []string{l.CertFile, l.KeyFile} {
		st, err := os.Stat(p)
		if err != nil {
			return fmt.Errorf("Слушатель %s: файл не найден — %s", l.Addr, p)
		}
		if st.IsDir() {
			return fmt.Errorf("Слушатель %s: ожидается файл, а не каталог — %s", l.Addr, p)
		}
	}
	return nil
}

func (s *Server) putListeners(w http.ResponseWriter, r *http.Request) {
	var list []config.Listener
	if err := json.NewDecoder(r.Body).Decode(&list); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if err := validateListeners(list); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if err := s.Cfg.Update(func(next *config.Config) error {
		next.Listeners = list
		if s.ApplyListeners == nil {
			return next.Save()
		}
		var saveErr error
		err := s.ApplyListeners(list, func() error {
			saveErr = next.Save()
			return saveErr
		})
		if err != nil && saveErr == nil {
			return &apiError{Status: http.StatusBadRequest, Message: err.Error()}
		}
		return err
	}); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, list)
}

// ---------- настройки ----------

type settingsView struct {
	LogRetentionDays       *int                         `json:"log_retention_days,omitempty"`
	OmitRequestText        *bool                        `json:"omit_request_text,omitempty"`
	CollectServerToolStats *bool                        `json:"collect_server_tool_stats,omitempty"`
	Conversation           *config.ConversationDefaults `json:"conversation_defaults,omitempty"`
	ServerToolRules        config.ServerToolRules       `json:"server_tool_rules,omitempty"`
	ModelID                string                       `json:"model_id"`
	StreamMode             string                       `json:"stream_mode"`
	AutoCompactAt          float64                      `json:"auto_compact_at"`
	SessionTTL             string                       `json:"session_ttl"`
	RequestTimeout         string                       `json:"request_timeout"`
	BudgetPollInterval     string                       `json:"budget_poll_interval"`
	WarnPercent            float64                      `json:"warn_percent"`
	CritPercent            float64                      `json:"crit_percent"`
	UpstreamBase           string                       `json:"upstream_base"`
	alertInputs
	AlertWebhookSaved    bool                `json:"alert_webhook_configured"`
	AlertTelegramSaved   bool                `json:"alert_telegram_token_configured"`
	AlertMattermostSaved bool                `json:"alert_mattermost_webhook_configured"`
	AlertYandexSaved     bool                `json:"alert_yandex_token_configured"`
	AlertRules           map[string][]string `json:"alert_rules,omitempty"`
}

// normalizeModelID проверяет публичный id модели: без пробелов и служебных символов,
// чтобы его можно было безопасно подставить в сниппеты подключения и JSON.
func normalizeModelID(raw string) (string, error) {
	return config.NormalizeModelID(raw)
}

// parseDurationSetting разбирает длительность из настроек: «30s», «5m», «2h».
// Пустое значение означает «не менять» и возвращает ok=false.
func parseDurationSetting(name, raw string, min time.Duration) (config.Duration, bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, false, fmt.Errorf("%s: неверный формат «%s». Укажите число с единицей: 30s, 5m, 2h", name, raw)
	}
	if d < min {
		return 0, false, fmt.Errorf("%s: слишком мало, минимум %s", name, min)
	}
	return config.Duration(d), true, nil
}

func (s *Server) getSettings(w http.ResponseWriter, r *http.Request) {
	cfg := s.Cfg.Snapshot()
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, settingsView{
		LogRetentionDays:       &cfg.LogRetentionDays,
		OmitRequestText:        &cfg.OmitRequestText,
		ModelID:                cfg.ModelName(),
		Conversation:           &cfg.Conversation,
		ServerToolRules:        cfg.ServerToolRules,
		CollectServerToolStats: &cfg.CollectServerToolStats,
		StreamMode:             cfg.StreamMode,
		AutoCompactAt:          cfg.AutoCompactAt,
		SessionTTL:             cfg.SessionTTL.D().String(),
		RequestTimeout:         cfg.RequestTimeout.D().String(),
		BudgetPollInterval:     cfg.BudgetPollInterval.D().String(),
		WarnPercent:            cfg.WarnPercent,
		CritPercent:            cfg.CritPercent,
		UpstreamBase:           cfg.UpstreamBase,
		alertInputs:            alertInputs{TelegramChat: &cfg.AlertTelegramChat, YandexChat: &cfg.AlertYandexChat},
		AlertWebhookSaved:      cfg.AlertWebhook != "",
		AlertTelegramSaved:     cfg.AlertTelegramToken != "",
		AlertMattermostSaved:   cfg.AlertMattermostURL != "",
		AlertYandexSaved:       cfg.AlertYandexToken != "",
		AlertRules:             cfg.AlertRules,
	})
}

func (s *Server) putSettings(w http.ResponseWriter, r *http.Request) {
	var req settingsView
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.JSON(w, http.StatusBadRequest, map[string]any{"error": "Не удалось разобрать запрос"})
		return
	}
	if err := s.Cfg.Update(func(next *config.Config) error {
		if err := applySettings(next, req); err != nil {
			return &apiError{Status: http.StatusBadRequest, Message: err.Error()}
		}
		return next.Save()
	}); err != nil {
		s.fail(w, err)
		return
	}
	s.getSettings(w, r)
}

func applySettings(next *config.Config, req settingsView) error {
	if req.LogRetentionDays != nil {
		if err := config.ValidateLogRetentionDays(*req.LogRetentionDays); err != nil {
			return err
		}
		next.LogRetentionDays = *req.LogRetentionDays
	}
	if req.OmitRequestText != nil {
		next.OmitRequestText = *req.OmitRequestText
	}
	if req.CollectServerToolStats != nil {
		next.CollectServerToolStats = *req.CollectServerToolStats
	}
	if req.Conversation != nil {
		defaults, err := req.Conversation.Normalize()
		if err != nil {
			return err
		}
		next.Conversation = defaults
	}
	if req.ServerToolRules != nil {
		if err := req.ServerToolRules.Validate(); err != nil {
			return err
		}
		next.ServerToolRules = req.ServerToolRules
	}
	if req.ModelID != "" {
		id, err := normalizeModelID(req.ModelID)
		if err != nil {
			return err
		}
		next.ModelID = id
	}
	if req.StreamMode != "" {
		if req.StreamMode != "deltas" && req.StreamMode != "final" {
			return fmt.Errorf("неизвестный режим потока %q", req.StreamMode)
		}
		next.StreamMode = req.StreamMode
	}
	if req.AutoCompactAt != 0 {
		if req.AutoCompactAt < 0 || req.AutoCompactAt > 1 {
			return fmt.Errorf("порог авто-компактизации должен быть больше 0 и не больше 1")
		}
		next.AutoCompactAt = req.AutoCompactAt
	}
	for _, field := range []struct {
		name, value string
		min         time.Duration
		target      *config.Duration
	}{
		{"TTL сессии", req.SessionTTL, time.Second, &next.SessionTTL},
		{"Таймаут запроса", req.RequestTimeout, time.Second, &next.RequestTimeout},
		{"Период опроса бюджета", req.BudgetPollInterval, 30 * time.Second, &next.BudgetPollInterval},
	} {
		if v, ok, err := parseDurationSetting(field.name, field.value, field.min); err != nil {
			return err
		} else if ok {
			*field.target = v
		}
	}
	if req.WarnPercent != 0 {
		next.WarnPercent = req.WarnPercent
	}
	if req.CritPercent != 0 {
		next.CritPercent = req.CritPercent
	}
	if (req.WarnPercent != 0 || req.CritPercent != 0) &&
		(next.WarnPercent <= 0 || next.CritPercent <= next.WarnPercent || next.CritPercent > 100) {
		return fmt.Errorf("пороги бюджета должны удовлетворять 0 < предупреждение < критический порог ≤ 100")
	}
	if req.AlertRules != nil {
		if err := config.ValidateAlertRules(req.AlertRules); err != nil {
			return err
		}
		next.AlertRules = req.AlertRules
	}
	return req.alertInputs.apply(next)
}

func (s *Server) recentServerTools(w http.ResponseWriter, r *http.Request) {
	var keyID int64
	if raw := r.URL.Query().Get("key_id"); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неверный id ключа"})
			return
		}
		keyID = id
	}
	names, err := s.Store.RecentServerTools(r.Context(), keyID)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, names)
}

func (s *Server) serverToolStats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	days := 7
	if raw := q.Get("days"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 31 {
			httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Выберите период от 1 до 31 дня"})
			return
		}
		days = value
	}
	today := time.Now().In(time.Local)
	until := today
	if raw := q.Get("until"); raw != "" {
		var err error
		until, err = time.ParseInLocation(time.DateOnly, raw, time.Local)
		if err != nil {
			httpx.JSON(w, http.StatusBadRequest, map[string]string{"error": "Неверная дата окончания периода"})
			return
		}
	}
	rows, err := s.Store.ServerToolDaily(r.Context(), until.AddDate(0, 0, 1-days).Format(time.DateOnly), until.Format(time.DateOnly))
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, map[string]any{
		"enabled": s.Cfg.Snapshot().CollectServerToolStats,
		"today":   today.Format(time.DateOnly),
		"rows":    rows,
	})
}

func (s *Server) purgeServerToolStats(w http.ResponseWriter, r *http.Request) {
	deleted, err := s.Store.PurgeServerToolDaily(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	s.Log.Info("статистика серверных инструментов очищена", "deleted", deleted)
	httpx.JSON(w, http.StatusOK, map[string]int64{"deleted": deleted})
}

// ---------- сниппеты подключения ----------

func (s *Server) connect(w http.ResponseWriter, r *http.Request) {
	cfg := s.Cfg.Snapshot()
	base := "http://127.0.0.1:47831"
	if l, ok := cfg.GatewayListener(); ok {
		host, port, err := net.SplitHostPort(l.Addr)
		if err == nil {
			if host == "0.0.0.0" || host == "::" {
				host = "127.0.0.1"
			}
			// Схема берётся у слушателя: на HTTPS-порту сниппет с http:// не заработает.
			scheme := "http"
			if l.TLS() {
				scheme = "https"
			}
			base = scheme + "://" + net.JoinHostPort(host, port)
		}
	}
	// Имя машины нужно для слушателей на 0.0.0.0: из локальной сети клиент
	// обращается по нему, а не по 127.0.0.1.
	host, _ := os.Hostname()
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	httpx.JSON(w, http.StatusOK, map[string]any{
		"base_url":      base,
		"openai_url":    base + "/v1",
		"anthropic_url": base,
		"gemini_url":    base,
		"model":         cfg.ModelName(),
		"token_hint":    "nr_...",
		"host":          host,
	})
}

// ---------- утилиты ----------

func (s *Server) fail(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		status = apiErr.Status
	} else if errors.Is(err, store.ErrNotFound) {
		status = http.StatusNotFound
	}
	s.Log.Warn("ошибка админ-API", "err", err)
	httpx.JSON(w, status, map[string]any{"error": err.Error()})
}

func pathID(r *http.Request) (int64, error) {
	return strconv.ParseInt(r.PathValue("id"), 10, 64)
}

func atoiDefault(s string, def int) int {
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return v
}
