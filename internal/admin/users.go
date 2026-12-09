package admin

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"naparnikadmin/internal/httpx"
	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

type accountContextKey struct{}

func accountOf(r *http.Request) store.User {
	user, _ := r.Context().Value(accountContextKey{}).(store.User)
	return user
}

func ownerFilter(r *http.Request) int64 {
	user := accountOf(r)
	if user.Role == store.RoleUser {
		return user.ID
	}
	return 0
}

func (s *Server) requireKeyOwner(r *http.Request, id int64) error {
	if owner := ownerFilter(r); owner > 0 {
		key, err := s.Store.GetKey(r.Context(), id)
		if err != nil {
			return err
		}
		if !slices.Contains(key.OwnerIDs, owner) {
			return store.ErrNotFound
		}
	}
	return nil
}

func (s *Server) ownedObject(next http.HandlerFunc, token bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if ownerFilter(r) > 0 {
			id, err := pathID(r)
			if err != nil {
				s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Неверный id"})
				return
			}
			if token {
				id, err = s.Store.TokenKeyID(r.Context(), id)
			}
			if err == nil {
				err = s.requireKeyOwner(r, id)
			}
			if err != nil {
				s.fail(w, err)
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) validateOwners(ctx context.Context, owners []int64) error {
	seen := make(map[int64]bool, len(owners))
	for _, id := range owners {
		if id <= 0 || seen[id] {
			return &apiError{Status: http.StatusBadRequest, Message: "Выберите разных владельцев ключа"}
		}
		seen[id] = true
		if _, err := s.Store.GetUser(ctx, id); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return &apiError{Status: http.StatusBadRequest, Message: "Пользователь не найден"}
			}
			return err
		}
	}
	return nil
}

var usernamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
var errInvalidRole = &apiError{Status: http.StatusBadRequest, Message: "Неизвестная роль пользователя"}

func validRole(role string) bool { return role == store.RoleAdmin || role == store.RoleUser }

func normalizeUsername(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

func hashUserPassword(password string) (string, error) {
	if len(password) < 6 {
		return "", errShortPassword
	}
	if len(password) > 1024 {
		return "", &apiError{Status: http.StatusBadRequest, Message: "Пароль слишком длинный"}
	}
	return secrets.HashPassword(password)
}

func (s *Server) listUsers(w http.ResponseWriter, r *http.Request) {
	users, err := s.Store.ListUsers(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, users)
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username           string `json:"username"`
		Password           string `json:"password"`
		Role               string `json:"role"`
		CanViewRequestText bool   `json:"can_view_request_text"`
	}
	if err := httpx.ReadJSON(w, r, &req, 4096); err != nil {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Не удалось разобрать запрос"})
		return
	}
	req.Username = normalizeUsername(req.Username)
	if !usernamePattern.MatchString(req.Username) || req.Username == "admin" {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Задайте уникальный логин латиницей, цифрами, точкой, дефисом или подчёркиванием"})
		return
	}
	if !validRole(req.Role) {
		s.fail(w, errInvalidRole)
		return
	}
	hash, err := hashUserPassword(req.Password)
	if err != nil {
		s.fail(w, err)
		return
	}
	user, err := s.Store.CreateUser(r.Context(), store.User{
		Username: req.Username, Role: req.Role, Hash: hash, CanViewRequestText: req.CanViewRequestText,
	})
	if errors.Is(err, store.ErrUsernameTaken) {
		err = &apiError{Status: http.StatusConflict, Message: err.Error()}
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusCreated, user)
}

func (s *Server) updateUser(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil || id <= 0 {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Неверный id пользователя"})
		return
	}
	user, err := s.Store.GetUser(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	var req struct {
		Password           *string `json:"password"`
		Role               *string `json:"role"`
		Disabled           *bool   `json:"disabled"`
		CanViewRequestText *bool   `json:"can_view_request_text"`
	}
	if err := httpx.ReadJSON(w, r, &req, 4096); err != nil {
		s.fail(w, &apiError{Status: http.StatusBadRequest, Message: "Не удалось разобрать запрос"})
		return
	}
	if req.Role != nil {
		if !validRole(*req.Role) {
			s.fail(w, errInvalidRole)
			return
		}
		user.Role = *req.Role
	}
	if req.Disabled != nil {
		user.Disabled = *req.Disabled
	}
	if req.CanViewRequestText != nil {
		user.CanViewRequestText = *req.CanViewRequestText
	}
	if req.Password != nil {
		user.Hash, err = hashUserPassword(*req.Password)
		if err != nil {
			s.fail(w, err)
			return
		}
	}
	if err := s.Store.UpdateUser(r.Context(), &user); err != nil {
		s.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, user)
}
