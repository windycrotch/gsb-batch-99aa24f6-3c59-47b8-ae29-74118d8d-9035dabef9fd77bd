// Package admin — JSON API админки и авторизация.
package admin

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"naparnikadmin/internal/secrets"
	"naparnikadmin/internal/store"
)

const (
	cookieName = "nk_session"
	settingKey = "admin_password_hash"
	sessionTTL = 12 * time.Hour
)

// Auth проверяет учётные записи панели управления и сессионные cookie.
type Auth struct {
	store *store.Store
	key   []byte
	// Все слушатели админки используют один замок, в том числе при перезагрузке.
	accessMu sync.RWMutex
}

// NewAuth создаёт проверку доступа на основе мастер-ключа.
func NewAuth(st *store.Store, masterKey []byte) *Auth {
	sum := sha256.Sum256(append(append([]byte{}, masterKey...), []byte("admin-session")...))
	return &Auth{store: st, key: sum[:]}
}

// Initialized сообщает, задан ли пароль.
func (a *Auth) Initialized(ctx context.Context) bool {
	_, err := a.store.GetSetting(ctx, settingKey)
	return !errors.Is(err, store.ErrNotFound)
}

// SetPassword задаёт пароль при первом запуске.
func (a *Auth) SetPassword(ctx context.Context, password string) error {
	if len(password) < 6 {
		return errShortPassword
	}
	hash, err := secrets.HashPassword(password)
	if err != nil {
		return err
	}
	return a.store.SetSetting(ctx, settingKey, hash)
}

// Login сверяет пароль и возвращает значение cookie.
func (a *Auth) Login(ctx context.Context, password string) (string, error) {
	return a.LoginUser(ctx, "", password)
}

func (a *Auth) changePassword(ctx context.Context, user store.User, current, password string) (string, error) {
	if current == "" || !secrets.VerifyPassword(current, user.Hash) {
		return "", &apiError{Status: http.StatusUnauthorized, Message: "Неверный текущий пароль"}
	}
	if password == current {
		return "", &apiError{Status: http.StatusBadRequest, Message: "Новый пароль должен отличаться от текущего"}
	}
	hash, err := hashUserPassword(password)
	if err != nil {
		return "", err
	}
	user.Hash = hash
	if user.ID == 0 {
		err = a.store.SetSetting(ctx, settingKey, hash)
	} else {
		err = a.store.UpdateUser(ctx, &user)
	}
	if err != nil {
		return "", err
	}
	return a.sessionValue(user), nil
}

func (a *Auth) account(ctx context.Context, id int64) (store.User, error) {
	if id != 0 {
		return a.store.GetUser(ctx, id)
	}
	hash, err := a.store.GetSetting(ctx, settingKey)
	return store.User{Username: "admin", Role: store.RoleAdmin, Hash: hash}, err
}

func (a *Auth) LoginUser(ctx context.Context, username, password string) (string, error) {
	var user store.User
	var err error
	if username == "" || username == "admin" {
		user, err = a.account(ctx, 0)
		if errors.Is(err, store.ErrNotFound) {
			return "", errNoPassword
		}
	} else {
		user, err = a.store.UserByName(ctx, username)
	}
	if err != nil {
		return "", errBadPassword
	}
	if user.Disabled || !validRole(user.Role) || !secrets.VerifyPassword(password, user.Hash) {
		return "", errBadPassword
	}
	return a.sessionValue(user), nil
}

func (a *Auth) sessionValue(user store.User) string {
	exp := time.Now().Add(sessionTTL).Unix()
	payload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf("%d:%d", user.ID, exp)))
	return payload + "." + a.sign(payload, user)
}

func (a *Auth) sign(payload string, user store.User) string {
	mac := hmac.New(sha256.New, a.key)
	fmt.Fprintf(mac, "%s:%d:%s:%s", payload, user.Revision, user.Role, user.Hash)
	return hex.EncodeToString(mac.Sum(nil))
}

// Account проверяет cookie и актуальное состояние учётной записи.
func (a *Auth) Account(r *http.Request) (store.User, bool) {
	c, err := r.Cookie(cookieName)
	if err != nil {
		return store.User{}, false
	}
	parts := strings.SplitN(c.Value, ".", 2)
	if len(parts) != 2 {
		return store.User{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return store.User{}, false
	}
	idText, expText, ok := strings.Cut(string(raw), ":")
	if !ok {
		return store.User{}, false
	}
	id, idErr := strconv.ParseInt(idText, 10, 64)
	exp, expErr := strconv.ParseInt(expText, 10, 64)
	if idErr != nil || id < 0 || expErr != nil || time.Now().Unix() >= exp {
		return store.User{}, false
	}
	user, err := a.account(r.Context(), id)
	if err != nil || user.Disabled || !validRole(user.Role) || !hmac.Equal([]byte(a.sign(parts[0], user)), []byte(parts[1])) {
		return store.User{}, false
	}
	return user, true
}

// isHTTPS сообщает, пришёл ли запрос по защищённому соединению. Учитывается
// и обратный прокси: он присылает X-Forwarded-Proto.
func isHTTPS(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

// SetCookie выставляет cookie сессии. Secure включается только на HTTPS:
// на HTTP браузер такую cookie просто не сохранит и вход сломается.
func SetCookie(w http.ResponseWriter, r *http.Request, value string) {
	http.SetCookie(w, &http.Cookie{
		Name:     cookieName,
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPS(r),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(sessionTTL.Seconds()),
	})
}

// ClearCookie удаляет cookie сессии.
func ClearCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name: cookieName, Value: "", Path: "/", HttpOnly: true,
		Secure: isHTTPS(r), SameSite: http.SameSiteStrictMode, MaxAge: -1,
	})
}

var (
	errShortPassword = &apiError{Status: 400, Message: "Пароль должен быть не короче 6 символов"}
	errNoPassword    = &apiError{Status: 400, Message: "Пароль администратора ещё не задан"}
	errBadPassword   = &apiError{Status: 401, Message: "Неверный пароль"}
)

type apiError struct {
	Status  int
	Message string
}

func (e *apiError) Error() string { return e.Message }
