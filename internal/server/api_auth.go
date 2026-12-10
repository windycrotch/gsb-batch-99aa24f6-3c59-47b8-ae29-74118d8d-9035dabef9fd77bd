package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"mullsmith/internal/auth"
	"mullsmith/internal/id"
	"mullsmith/internal/mail"
	"mullsmith/internal/scratch"
	"mullsmith/internal/store"
)

// --- helpers ---------------------------------------------------------------

// newSessionAndCookie creates the DB session row and sets the cookie. Always
// mints a brand-new token — sessions are never reused across logins (fixation,
// spec §9.1).
func (s *Server) newSessionAndCookie(w http.ResponseWriter, r *http.Request, user *store.User, remembered bool) error {
	raw, hash, err := auth.NewSessionToken()
	if err != nil {
		return err
	}
	now := time.Now()
	var expires time.Time
	if remembered {
		expires = now.Add(s.cfg.Auth.RememberTTL.D())
	} else {
		expires = now.Add(s.cfg.Auth.SessionTTL.D())
	}
	sess := &store.Session{
		IDHash:     hash,
		UserID:     user.ID,
		CreatedAt:  now,
		ExpiresAt:  expires,
		Remembered: remembered,
		LastSeenAt: now,
		UserAgent:  truncate(r.UserAgent(), 255),
	}
	if err := s.store.CreateLoginSession(r.Context(), sess, user); err != nil {
		return err
	}
	http.SetCookie(w, auth.SessionCookie(raw, remembered, expires, secureRequest(s.cfg, r)))
	// L-6 hygiene: crossing INTO authenticated rotates the double-submit
	// token too, so a token planted or sniffed pre-login never outlives
	// the transition. Double-submit keeps no server state, and the SPA
	// re-reads the cookie per request (api.js cookieValue), so rotation
	// costs nothing. A rand failure leaves the middleware-minted token
	// standing — still valid, just unrotated.
	if tok, err := auth.NewCSRFToken(); err == nil {
		http.SetCookie(w, auth.CSRFCookie(tok, secureRequest(s.cfg, r)))
	}
	return nil
}

// rememberRequested honours the login/registration checkbox, disabled when
// auth.remember_login is false (spec §9.1).
func (s *Server) rememberRequested(requested bool) bool {
	return requested && s.cfg.Auth.RememberLogin
}

// hashRun performs Argon2 work through the global gate (audit finding 4).
// It returns true when f ran; on false the HTTP response is already written
// (429 when the gate is saturated; nothing when the client hung up) and the
// caller must return. A hash implementation failure — vanishing entropy,
// say — is a 500.
func (s *Server) hashRun(w http.ResponseWriter, r *http.Request, f func() error) bool {
	err := s.hashGate.Run(r.Context(), f)
	switch {
	case err == nil:
		return true
	case errors.Is(err, auth.ErrHashBusy):
		w.Header().Set("Retry-After", "2")
		writeAPIError(w, r, http.StatusTooManyRequests, "server_busy",
			"too many password operations in flight, try again shortly")
	case errors.Is(err, context.Canceled):
		// Queue spot released for a caller that left; no one to answer.
	default:
		s.logger.Error("password hashing failed", "error", err, "rid", RequestIDFrom(r.Context()))
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
	}
	return false
}

// --- POST /api/v1/auth/register (spec §5.1, §8) --------------------------------

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	ip := ClientIP(r)
	if !s.limiter.Allow("register:"+ip, 5, time.Hour) {
		writeAPIError(w, r, http.StatusTooManyRequests, "rate_limited", "too many registration attempts")
		return
	}

	var body struct {
		Email      string `json:"email"`
		Name       string `json:"name"`
		Password   string `json:"password"`
		RememberMe bool   `json:"remember_me"`
		Invite     string `json:"invite"`
	}
	if !readJSON(w, r, &body) {
		return
	}

	switch s.cfg.Auth.Registration {
	case "closed":
		writeAPIError(w, r, http.StatusForbidden, "registration_closed", "accounts are created by the administrator")
		return
	case "invite-only":
		if strings.TrimSpace(body.Invite) == "" {
			writeAPIError(w, r, http.StatusForbidden, "invite_required", "an invite code is required")
			return
		}
	case "open":
		if strings.TrimSpace(body.Invite) != "" {
			writeAPIError(w, r, http.StatusBadRequest, "invalid_request", "invite codes are not used for open registration")
			return
		}
	}

	email, ok := auth.NormalizeEmail(body.Email)
	name := strings.TrimSpace(body.Name)
	if !ok {
		writeAPIError(w, r, http.StatusBadRequest, "invalid_email", "invalid email address")
		return
	}
	if name == "" || utf8.RuneCountInString(name) > 120 {
		writeAPIError(w, r, http.StatusBadRequest, "invalid_name", "name must be 1-120 characters")
		return
	}
	if err := auth.CheckPasswordPolicy(body.Password); err != nil {
		writeAPIError(w, r, http.StatusBadRequest, "weak_password", err.Error())
		return
	}

	// Invite eligibility pre-flight (audit finding 4): a used/unknown code
	// fails here without burning a hash. store.Register keeps consuming
	// atomically, so two registrations racing on one code still reject
	// exactly one — the loser just pays for a wasted hash.
	if s.cfg.Auth.Registration == "invite-only" {
		ok, err := s.store.InviteAvailable(r.Context(), strings.TrimSpace(body.Invite))
		if err != nil {
			s.logger.Error("invite pre-check failed", "error", err, "rid", RequestIDFrom(r.Context()))
			writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		if !ok {
			writeAPIError(w, r, http.StatusForbidden, "invite_invalid", "invite code missing, used or unknown")
			return
		}
	}

	// Reject obvious duplicates before reserving capacity or hashing. Register
	// repeats the check inside its transaction to resolve concurrent signups.
	avail, err := s.store.EmailAvailable(r.Context(), email, time.Now())
	if err != nil {
		s.logger.Error("email availability check failed", "error", err, "rid", RequestIDFrom(r.Context()))
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	if !avail {
		writeAPIError(w, r, http.StatusConflict, "duplicate_email", "an account with this email already exists")
		return
	}

	// Reserve before expensive work, charge on creation, release on any failure.
	// The nil budget covers invite-only mode and an explicitly disabled cap.
	reservation, allowed := s.signupBudget.Reserve()
	if !allowed {
		s.logger.Warn("global sign-up budget exhausted", "limit", s.cfg.Auth.SignupsPerHour(), "ip", ip)
		writeAPIError(w, r, http.StatusTooManyRequests, "rate_limited",
			"sign-ups are temporarily rate limited, try again later")
		return
	}
	defer reservation.Release()

	var hash string
	if !s.hashRun(w, r, func() error {
		var err error
		hash, err = auth.HashPassword(body.Password, s.cfg.Auth.Argon2)
		return err
	}) {
		return
	}

	now := time.Now()
	user := &store.User{
		ID:           id.New(),
		Name:         name,
		PasswordHash: hash,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if s.cfg.Email.Enabled {
		// Pending sign-up (plan §5): the address lives ONLY in
		// unconfirmed_email until the confirm click; nothing
		// credential-facing can see this account yet.
		user.UnconfirmedEmail = email
		user.Status = store.StatusUnconfirmed
	} else {
		user.Email = email
		user.Status = store.StatusEnabled
	}
	if err := s.store.Register(r.Context(), user, strings.TrimSpace(body.Invite)); err != nil {
		switch {
		case errors.Is(err, store.ErrUserExists):
			writeAPIError(w, r, http.StatusConflict, "duplicate_email", "an account with this email already exists")
		case errors.Is(err, store.ErrInviteInvalid):
			writeAPIError(w, r, http.StatusForbidden, "invite_invalid", "invite code missing, used or unknown")
		default:
			s.logger.Error("register failed", "error", err, "rid", RequestIDFrom(r.Context()))
			writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		}
		return
	}
	reservation.Commit()

	// Scratchpad provisioning (spec §8). On filesystem failure the row
	// SURVIVES — no rollback runs here, and none is promised (audit1 I-2:
	// the old "best-effort rollback; M6 adds a reconciler" comment described
	// machinery that never existed). The state is benign and self-healing:
	// the account logs in normally, and both the upload path and code-exec
	// re-run EnsureUserDirs, so the workspace appears on first use. In
	// email mode the only casualty is the confirm mail never queued — the
	// pending row is swept after 24 h (§9.17) and register works again.
	if err := scratch.EnsureUserDirs(s.cfg.Scratchpad.Root, user.ID); err != nil {
		s.logger.Error("scratchpad provisioning failed", "error", err, "user", user.ID)
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}

	// Confirm-before-login (plan §5): mail goes out only after the row and
	// its workspace exist; no session, no cookie — the account has proven
	// nothing about its mailbox yet. A token-mint failure here is logged,
	// not fatal: resend-confirm from the login screen is the escape hatch.
	if s.cfg.Email.Enabled {
		s.sendConfirmMail(r.Context(), user.ID, email)
		s.logger.Info("user registered, confirmation pending", "user", user.ID, "ip", ip)
		writeJSON(w, http.StatusCreated, map[string]any{
			"email":                       email, // echoed from the request
			"email_confirmation_required": true,
		})
		return
	}

	if err := s.newSessionAndCookie(w, r, user, s.rememberRequested(body.RememberMe)); err != nil {
		if errors.Is(err, store.ErrStaleCredentials) {
			invalidCredentials(w, r)
			return
		}
		s.logger.Error("session create failed", "error", err)
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	s.logger.Info("user registered", "user", user.ID, "ip", ip)
	writeJSON(w, http.StatusCreated, mePayload(user)) // one identity shape on every door (see login)
}

// --- POST /api/v1/auth/login -------------------------------------------------------

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	ip := ClientIP(r)
	if !s.limiter.Allow("login:"+ip, 10, time.Minute) {
		writeAPIError(w, r, http.StatusTooManyRequests, "rate_limited", "too many attempts, try later")
		return
	}

	var body struct {
		Email      string `json:"email"`
		Password   string `json:"password"`
		RememberMe bool   `json:"remember_me"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	email := strings.ToLower(strings.TrimSpace(body.Email))
	// Length gate BEFORE the lock check, DB lookup, hashing and lock-key
	// construction: the retained lock key is built from this string, and
	// unbounded inputs accumulated attacker-sized entries in the lockout
	// map (audit2 finding 1). Length only at this stage — a syntax verdict
	// here would be an "is-that-an-address" oracle beside the §9.1
	// equal-cost failure paths.
	if len(email) > auth.MaxEmailLen {
		writeAPIError(w, r, http.StatusBadRequest, "invalid_request", "email is too long")
		return
	}
	// Canonicalize for the lookup (audit1 L-3): stored addresses are
	// normalized, so a variant spelling must find the same row AND feed the
	// same "acct:" lockout key. An unparseable string keeps its raw form:
	// no stored row can match it (rows are always normalized), so it
	// answers exactly like an unknown address — no oracle, and the lock key
	// stays length-capped by the gate above.
	if norm, normOK := auth.NormalizeEmail(email); normOK {
		email = norm
	}
	lockKey := "acct:" + email

	if until := s.locks.LockedUntil(lockKey); !until.IsZero() {
		writeLoginLockout(w, r, http.StatusTooManyRequests, "account_locked", until)
		return
	}

	user, err := s.store.UserByEmail(r.Context(), email)
	if err != nil {
		s.logger.Error("login lookup failed", "error", err)
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	if user == nil {
		// Both failure paths take exactly one gate-wrapped hash, so a
		// saturated gate answers 429 identically whether or not the email
		// exists — timing equalisation holds under load too (spec §9.1).
		if !s.hashRun(w, r, func() error { auth.DummyVerify(s.cfg.Auth.Argon2); return nil }) {
			return
		}
		s.logger.Warn("login failed", "reason", "unknown_email", "ip", ip)
		s.failedLogin(w, r, lockKey)
		return
	}
	ok := false
	if !s.hashRun(w, r, func() error { ok = auth.VerifyPassword(body.Password, user.PasswordHash); return nil }) {
		return
	}
	if !ok || user.Status != store.StatusEnabled {
		s.logger.Warn("login failed", "reason", "bad_password", "ip", ip, "user", user.ID)
		s.failedLogin(w, r, lockKey)
		return
	}

	if err := s.newSessionAndCookie(w, r, user, s.rememberRequested(body.RememberMe)); err != nil {
		if errors.Is(err, store.ErrStaleCredentials) {
			invalidCredentials(w, r)
			return
		}
		s.logger.Error("session create failed", "error", err)
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	s.locks.Reset(lockKey)
	s.logger.Info("login ok", "user", user.ID, "ip", ip)
	// The identity payload is the SAME shape on every door that says who
	// you are (login, register, GET/PATCH /auth/me): the SPA seeds
	// state.me from this response, and a leaner body here silently blanked
	// the Settings prompt and pending-email notice until the next reload.
	writeJSON(w, http.StatusOK, mePayload(user))
}

// invalidCredentials is the generic refusal when credentials cannot be accepted.
// Ordinary wrong-password and unknown-account failures share failedLogin warnings.
func invalidCredentials(w http.ResponseWriter, r *http.Request) {
	writeAPIError(w, r, http.StatusUnauthorized, "invalid_credentials", "invalid email or password")
}

func (s *Server) failedLogin(w http.ResponseWriter, r *http.Request, key string) {
	failure := s.locks.Fail(key, s.cfg.Auth.MaxFailedLogins, 15*time.Minute)
	if !failure.LockedUntil.IsZero() {
		writeLoginLockout(w, r, http.StatusUnauthorized, "invalid_credentials", failure.LockedUntil)
		return
	}
	if !failure.Tracked {
		invalidCredentials(w, r)
		return
	}
	attempts := "attempts"
	if failure.Remaining == 1 {
		attempts = "attempt"
	}
	writeAPIError(w, r, http.StatusUnauthorized, "invalid_credentials",
		fmt.Sprintf("invalid email or password; %d %s remaining before a 15-minute lockout", failure.Remaining, attempts))
}

func writeLoginLockout(w http.ResponseWriter, r *http.Request, status int, code string, until time.Time) {
	seconds := max(int64(1), int64((time.Until(until)+time.Second-1)/time.Second))
	w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
	writeAPIError(w, r, status, code,
		"too many failed attempts; try again after "+until.UTC().Format(time.RFC1123))
}

// --- POST /api/v1/auth/logout ---------------------------------------------------------

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	sess := sessionFrom(r.Context())
	if sess != nil {
		if err := s.store.DeleteSession(r.Context(), sess.IDHash); err != nil {
			s.logger.Warn("logout delete failed", "error", err)
		}
	}
	http.SetCookie(w, auth.ClearSessionCookie(secureRequest(s.cfg, r)))
	// L-6: rotate on the way OUT as well — the token that authenticated
	// this session's mutations is discarded, and the SPA still has a
	// usable token for the next login (rotation, not clearing).
	if tok, err := auth.NewCSRFToken(); err == nil {
		http.SetCookie(w, auth.CSRFCookie(tok, secureRequest(s.cfg, r)))
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- GET / PATCH /api/v1/auth/me ---------------------------------------------------

func mePayload(user *store.User) map[string]any {
	return map[string]any{
		"id":                    user.ID,
		"email":                 user.Email,
		"unconfirmed_email":     user.UnconfirmedEmail, // "" = nothing pending
		"name":                  user.Name,
		"created_at":            user.CreatedAt.UTC().Format(time.RFC3339),
		"default_system_prompt": user.DefaultSystemPrompt,
	}
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, mePayload(UserFrom(r.Context())))
}

// handleMeUpdate lets the settings page change name, email and the default
// system prompt in one save. Every field is optional (pointer); password
// rotation is a separate endpoint (/auth/password) because it revokes
// sessions. Email rules mirror registration exactly so the two paths can
// never disagree.
func (s *Server) handleMeUpdate(w http.ResponseWriter, r *http.Request) {
	user := UserFrom(r.Context())
	var body struct {
		CurrentPassword     string  `json:"current_password"`
		Name                *string `json:"name"`
		Email               *string `json:"email"`
		DefaultSystemPrompt *string `json:"default_system_prompt"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	name, email, prompt := user.Name, user.Email, user.DefaultSystemPrompt
	if body.Name != nil {
		name = strings.TrimSpace(*body.Name)
		if name == "" || utf8.RuneCountInString(name) > 120 {
			writeAPIError(w, r, http.StatusBadRequest, "invalid_name", "name must be 1-120 characters")
			return
		}
	}
	if body.Email != nil {
		norm, ok := auth.NormalizeEmail(*body.Email)
		if !ok {
			writeAPIError(w, r, http.StatusBadRequest, "invalid_email", "invalid email address")
			return
		}
		email = norm
	}
	if body.DefaultSystemPrompt != nil {
		prompt = strings.TrimSpace(*body.DefaultSystemPrompt)
		if utf8.RuneCountInString(prompt) > maxSystemPromptLen {
			writeAPIError(w, r, http.StatusBadRequest, "system_prompt_too_long", "system prompt too long")
			return
		}
	}

	pendingAddr := ""
	var updateErr error
	if email != user.Email {
		// Session possession is insufficient to change a recovery address.
		if body.CurrentPassword == "" {
			writeAPIError(w, r, http.StatusBadRequest, "password_required", "enter your current password to change your email address")
			return
		}
		if !s.limiter.Allow("emailchange:"+user.ID, 5, emailRateWindow) ||
			!s.limiter.Allow("emailchangeip:"+ClientIP(r), 20, emailRateWindow) ||
			(s.cfg.Email.Enabled && !s.limiter.Allow("confirmset:"+ClientIP(r), 3, emailRateWindow)) {
			w.Header().Set("Retry-After", "900")
			writeAPIError(w, r, http.StatusTooManyRequests, "rate_limited", "too many email change attempts, try again later")
			return
		}
		valid := false
		if !s.hashRun(w, r, func() error { valid = auth.VerifyPassword(body.CurrentPassword, user.PasswordHash); return nil }) {
			return
		}
		if !valid {
			writeAPIError(w, r, http.StatusForbidden, "invalid_password", "current password is incorrect")
			return
		}
		now := time.Now()
		var expiry time.Time
		if s.cfg.Email.Enabled {
			expiry = now.Add(store.ConfirmationTTL)
		}
		var token string
		token, updateErr = s.store.ChangeEmail(r.Context(), user, sessionFrom(r.Context()).IDHash,
			name, email, prompt, expiry, now)
		if updateErr == nil && token != "" {
			pendingAddr = email
			subject, message := mail.ConfirmationMailChange(s.cfg.Origin(), token)
			s.mailer.Send(email, subject, message)
			subject, message = mail.AddressChangedMail()
			s.mailer.Send(user.Email, subject, message)
		}
	} else {
		updateErr = s.store.UpdateProfile(r.Context(), user.ID, name, prompt, time.Now())
	}
	if updateErr != nil {
		switch {
		case errors.Is(updateErr, store.ErrUserExists):
			writeAPIError(w, r, http.StatusConflict, "duplicate_email", "an account with this email already exists")
		case errors.Is(updateErr, store.ErrStaleCredentials), errors.Is(updateErr, store.ErrUserNotFound):
			writeAPIError(w, r, http.StatusConflict, "credentials_changed", "your account credentials changed during this request; sign in again")
		default:
			s.logger.Error("profile update failed", "error", updateErr, "rid", RequestIDFrom(r.Context()))
			writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		}
		return
	}
	fresh, err := s.store.UserByID(r.Context(), user.ID)
	if err != nil || fresh == nil {
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	s.logger.Info("profile updated", "user", user.ID,
		"email_changed", fresh.Email != user.Email, "email_pending", pendingAddr != "")
	writeJSON(w, http.StatusOK, mePayload(fresh))
}

// --- POST /api/v1/auth/password ----------------------------------------------------------

func (s *Server) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	user := UserFrom(r.Context())
	// Dedicated password-change throttle (audit finding 4): every call is
	// two Argon2 operations, so the generic per-user API budget (120/min)
	// is far too loose here. Per-user is the primary key — the endpoint
	// proves identity — with a looser per-IP layer behind it.
	const pwWindow = 15 * time.Minute
	if !s.limiter.Allow("pw:"+user.ID, 5, pwWindow) ||
		!s.limiter.Allow("pwip:"+ClientIP(r), 20, pwWindow) {
		w.Header().Set("Retry-After", "900")
		writeAPIError(w, r, http.StatusTooManyRequests, "pw_change_limited",
			"too many password changes, try again later")
		return
	}
	var body struct {
		Current string `json:"current"`
		New     string `json:"new"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	pwOK := false
	if !s.hashRun(w, r, func() error { pwOK = auth.VerifyPassword(body.Current, user.PasswordHash); return nil }) {
		return
	}
	if !pwOK {
		writeAPIError(w, r, http.StatusForbidden, "invalid_password", "current password is incorrect")
		return
	}
	if err := auth.CheckPasswordPolicy(body.New); err != nil {
		writeAPIError(w, r, http.StatusBadRequest, "weak_password", err.Error())
		return
	}
	var hash string
	if !s.hashRun(w, r, func() error {
		var err error
		hash, err = auth.HashPassword(body.New, s.cfg.Auth.Argon2)
		return err
	}) {
		return
	}
	// The whole transition — new hash (guarded by the hash verified
	// above), reset-link cut, revocation of every other session, and the
	// replacement of this one — commits as ONE database operation (C4).
	// A revocation failure can no longer be logged while the handler
	// answers success: there is no partial state for the log to describe.
	sess := sessionFrom(r.Context())
	remembered := sess.Remembered
	now := time.Now()
	expires := now.Add(s.cfg.Auth.SessionTTL.D())
	if remembered {
		expires = now.Add(s.cfg.Auth.RememberTTL.D())
	}
	rot, err := s.store.ChangePasswordAndRotate(r.Context(), user.ID, hash,
		user.PasswordHash, sess.IDHash, remembered, expires, now, truncate(r.UserAgent(), 255))
	switch {
	case errors.Is(err, store.ErrStalePassword):
		// Someone changed the password between verification and commit;
		// nothing was applied (the guard rejected the UPDATE inside the
		// transaction), so the honest answer is "try again".
		writeAPIError(w, r, http.StatusConflict, "password_changed_concurrently",
			"the password changed during this request; try again")
		return
	case err != nil && errors.Is(err, store.ErrUserNotFound):
		unauthenticated(w, r)
		return
	case err != nil:
		s.logger.Error("password change failed", "error", err, "user", user.ID,
			"rid", RequestIDFrom(r.Context()))
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	// The cookie rides ONLY on a committed rotation.
	http.SetCookie(w, auth.SessionCookie(rot.Raw, remembered, rot.ExpiresAt, secureRequest(s.cfg, r)))
	if tok, err := auth.NewCSRFToken(); err == nil {
		http.SetCookie(w, auth.CSRFCookie(tok, secureRequest(s.cfg, r)))
	}
	s.logger.Info("password changed; sessions revoked", "user", user.ID)
	w.WriteHeader(http.StatusNoContent)
}

// --- POST /api/v1/auth/me/delete ------------------------------------------------

// handleDeleteAccount ends the account, now, at the user's own request. The
// row deletion cascades the entire database footprint through the FKs
// (0001–0008: sessions, conversations → messages → tool calls & attachment
// links, auth_tokens — all ON DELETE CASCADE, FK enforcement always on in
// the DSN). The scratchpad directory goes immediately as well: unlike the
// admin CLI — whose bytes age out through the orphan sweep — self-service
// must not leave a gone user's files lying around until the next pass.
// Sessions died with the row, so the cookie is explicitly cleared: the
// browser should not walk around with a phantom that 401s on the next click.
func (s *Server) handleDeleteAccount(w http.ResponseWriter, r *http.Request) {
	user := UserFrom(r.Context())
	// Coordinate with live work first (C6): every generation of this
	// account is cancelled before the rows go, so no model call or tool
	// execution is still running when its owner's storage is removed, and
	// a final write racing the delete reads as cancellation, not success.
	s.chat.Generations.AbortUser(user.ID)
	// Remembered consent is in-memory and conversation-scoped; it must not
	// outlive the account any more than its rows do.
	convs, _, err := s.store.ListConversations(r.Context(), user.ID, "", "", 100)
	if err == nil {
		ids := make([]string, 0, len(convs))
		for i := range convs {
			ids = append(ids, convs[i].ID)
		}
		s.chat.Approvals.ForgetUser(ids)
	} else {
		s.logger.Warn("account delete: conversation lookup for consent cleanup failed",
			"error", err, "user", user.ID)
	}
	if s.mcpOAuth != nil {
		s.mcpOAuth.CloseUser(user.ID)
	}
	deleted, err := s.store.DeleteUser(r.Context(), user.ID)
	if err != nil {
		s.logger.Error("account deletion failed", "error", err, "user", user.ID,
			"rid", RequestIDFrom(r.Context()))
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	if !deleted {
		// Raced an admin delete; nothing left to remove — same empty answer.
		s.logger.Warn("account delete: row already gone", "user", user.ID)
	}
	http.SetCookie(w, auth.ClearSessionCookie(secureRequest(s.cfg, r)))
	if err := scratch.RemoveUserDirs(s.cfg.Scratchpad.Root, user.ID); err != nil {
		// The account is already gone; the orphan sweep collects the bytes.
		s.logger.Error("scratchpad removal after account delete failed", "error", err, "user", user.ID)
	}
	// A cancelled tool may still be inside a filesystem call as the
	// removal runs; sweep once more (detached, bounded) after the
	// generation slots it held have freed, so no bytes outlive the
	// deletion that reported completion (C6).
	go s.sweepRemovedUserDirs(user.ID) // #nosec G118 -- detached by design: the sweep must outlive the response; it is bounded and mints its own contexts
	s.logger.Info("account deleted", "user", user.ID)
	w.WriteHeader(http.StatusNoContent)
}

// sweepRemovedUserDirs re-removes a deleted account's scratchpad tree once
// its cancelled generations have released their slots. No-op when nothing
// was recreated behind the removal.
func (s *Server) sweepRemovedUserDirs(userID string) {
	deadline := time.Now().Add(30 * time.Second)
	for s.chat.Generations.CountUser(userID) > 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	u, err := s.store.UserByID(context.Background(), userID)
	if err != nil || u != nil {
		return // still an account (or lookup trouble): leave the tree alone
	}
	if err := scratch.RemoveUserDirs(s.cfg.Scratchpad.Root, userID); err != nil {
		s.logger.Warn("late scratchpad sweep after account delete", "error", err, "user", userID)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
