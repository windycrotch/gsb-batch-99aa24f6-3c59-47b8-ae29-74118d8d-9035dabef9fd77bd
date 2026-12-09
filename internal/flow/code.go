package flow

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"keyway/internal/normalize"
)

// CodeTTL bounds how long an issued code waits for the /token exchange.
const CodeTTL = 60 * time.Second

// AuthCode is the single-use proof that one login completed.
//
// WHY this struct exists: it carries the already-verified Identity from the
// callback to the /token exchange, so the exchange never re-contacts the
// IdP. The code itself is 32 random bytes; knowledge of it is the only
// credential, which is why consumption must be atomic and exactly once.
type AuthCode struct {
	// Code is the random redemption secret handed to the application.
	Code string

	// TenantID scopes the code to the customer it was issued for.
	TenantID string

	// ConnectionID names the IdP connection this login completed through.
	// Redemption re-checks it, so a code minted before a disable can never
	// be exchanged after it, and a re-enabled connection never resurrects
	// codes from its previous active period.
	ConnectionID string

	// AuthRequestID names the pending login this code retires. When set,
	// storage issues the code atomically with that login's deletion and the
	// connection's active state, so a finish racing a disable/delete mints
	// nothing. Empty for codes inserted directly (tests, pre-upgrade rows).
	AuthRequestID string

	// Identity is the verified, normalized user this login proved.
	Identity normalize.Identity

	// RedirectURI binds redemption to the callback the login started with.
	RedirectURI string

	// ExpiresAt enforces the short redemption window; CreatedAt anchors audits.
	ExpiresAt time.Time
	CreatedAt time.Time
}

// NewAuthCode mints a single-use code for one completed login, expiring
// now plus CodeTTL. The connection is mandatory: redemption re-checks it,
// so a code can never outlive the connection that vouched for its identity.
func NewAuthCode(tenantID, connectionID string, identity normalize.Identity, redirectURI string, now time.Time) (AuthCode, error) {
	if connectionID == "" {
		return AuthCode{}, fmt.Errorf("flow: new auth code: connection is required")
	}
	return newAuthCode(AuthCode{TenantID: tenantID, ConnectionID: connectionID,
		Identity: identity, RedirectURI: redirectURI, ExpiresAt: now.Add(CodeTTL), CreatedAt: now})
}

// NewLoginAuthCode mints one code bound to the login it completes: the
// connection that vouched for the identity and the pending login record the
// code must atomically retire. Both are required, so a flow-issued code can
// never be redeemed against a connection other than the one that proved it.
func NewLoginAuthCode(tenantID, connectionID, requestID string, identity normalize.Identity, redirectURI string, now time.Time) (AuthCode, error) {
	if connectionID == "" || requestID == "" {
		return AuthCode{}, fmt.Errorf("flow: new auth code: connection and pending login are required")
	}
	return newAuthCode(AuthCode{TenantID: tenantID, ConnectionID: connectionID,
		AuthRequestID: requestID, Identity: identity, RedirectURI: redirectURI,
		ExpiresAt: now.Add(CodeTTL), CreatedAt: now})
}

// newAuthCode validates the shared fields and mints the random secret.
func newAuthCode(c AuthCode) (AuthCode, error) {
	if c.TenantID == "" || c.RedirectURI == "" {
		return AuthCode{}, fmt.Errorf("flow: new auth code: tenant and redirect URI are required")
	}
	if c.Identity.Email == "" {
		return AuthCode{}, fmt.Errorf("flow: new auth code: identity has no email")
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return AuthCode{}, fmt.Errorf("flow: new auth code: %w", err)
	}
	c.Code = hex.EncodeToString(raw)
	return c, nil
}
