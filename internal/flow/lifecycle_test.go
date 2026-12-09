package flow_test

// Lifecycle invalidation tests: disabling or deleting a connection must
// take effect for logins already in flight, not only for new /authorize
// calls. Each test asserts the rejection at the layer that enforces it.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	"keyway/internal/normalize"
)

// TestDisablePurgesPendingLogin pins the core guarantee: a login that
// started while the connection was active cannot finish after a disable.
func TestDisablePurgesPendingLogin(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-oidc", Protocol: connection.ConnectionTypeOIDC,
		State: "state-mid-flight", Nonce: "nonce-1",
		RedirectURI: "https://app.example/callback", Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := store.GetAuthRequest(ctx, req.ID); err != flow.ErrNotFound {
		t.Fatalf("pending login survived disable: err = %v", err)
	}
	if _, err := svc.FinishOIDC(ctx, "conn-oidc", "idp-code", "state-mid-flight"); err == nil {
		t.Errorf("finish after disable: expected rejection, got success")
	}
}

// TestDisableInvalidatesIssuedCode pins that a code minted before a disable
// stops redeeming, and reports exactly the same error as an unknown code so
// it cannot be used as an oracle.
func TestDisableInvalidatesIssuedCode(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	code, err := flow.NewAuthCode("acme", "conn-oidc",
		normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
	if err != nil {
		t.Fatalf("NewAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, code); err != nil {
		t.Fatalf("IssueCode: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}

	_, knownErr := svc.Redeem(ctx, code.Code, "https://app.example/callback")
	_, unknownErr := svc.Redeem(ctx, "no-such-code", "https://app.example/callback")
	if knownErr == nil {
		t.Fatalf("disabled code redeemed successfully")
	}
	if unknownErr == nil {
		t.Fatalf("unknown code unexpectedly redeemed")
	}
	if knownErr.Error() != unknownErr.Error() {
		t.Errorf("disabled-code error %q differs from unknown-code error %q", knownErr, unknownErr)
	}
}

// TestDeleteRemovesFlowRecords pins that deleting a connection reclaims its
// pending logins and issued codes instead of leaving them to a TTL, so
// repeated delete/retry churn cannot grow the database.
func TestDeleteRemovesFlowRecords(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-oidc", Protocol: connection.ConnectionTypeOIDC,
		State: "state-delete", Nonce: "nonce-1",
		RedirectURI: "https://app.example/callback", Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}
	code, err := flow.NewAuthCode("acme", "conn-oidc",
		normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
	if err != nil {
		t.Fatalf("NewAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, code); err != nil {
		t.Fatalf("IssueCode: %v", err)
	}
	if err := store.DeleteConnection(ctx, "conn-oidc"); err != nil {
		t.Fatalf("DeleteConnection: %v", err)
	}
	if _, err := store.GetAuthRequest(ctx, req.ID); err != flow.ErrNotFound {
		t.Errorf("pending login survived delete: err = %v", err)
	}
	if _, err := svc.FinishOIDC(ctx, "conn-oidc", "idp-code", "state-delete"); err == nil {
		t.Errorf("finish after delete: expected rejection, got success")
	}
	if _, err := svc.Redeem(ctx, code.Code, "https://app.example/callback"); err == nil {
		t.Errorf("code survived delete and redeemed")
	}
}

// TestReenableRestoresFreshLogins pins the recovery path: after a disable
// and re-activate, newly started logins work and old invalidated records do
// not interfere.
func TestReenableRestoresFreshLogins(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	for _, status := range []connection.ConnectionStatus{
		connection.ConnectionStatusDisabled, connection.ConnectionStatusActive,
	} {
		if err := store.UpdateConnectionStatus(ctx, "conn-oidc", status); err != nil {
			t.Fatalf("set %s: %v", status, err)
		}
	}
	if _, err := svc.StartLogin(ctx, "acme", "https://app.example/callback", "conn-oidc", ""); err != nil {
		t.Fatalf("StartLogin after re-enable: %v", err)
	}
}

// TestConcurrentDisableNeverMintsAfterSuccess is the concurrency guarantee
// at the storage boundary: while one goroutine finishes a login, another
// disables the connection. Once disable returns, no code from that login may
// be live.
func TestConcurrentDisableNeverMintsAfterSuccess(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	for round := 0; round < 25; round++ {
		state := fmt.Sprintf("state-race-%d", round)
		req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
			ConnectionID: "conn-oidc", Protocol: connection.ConnectionTypeOIDC,
			State: state, Nonce: fmt.Sprintf("nonce-%d", round),
			RedirectURI: "https://app.example/callback", Now: time.Now()})
		if err != nil {
			t.Fatalf("NewAuthRequest: %v", err)
		}
		if err := store.SaveAuthRequest(ctx, req); err != nil {
			t.Fatalf("SaveAuthRequest: %v", err)
		}
		code, err := flow.NewLoginAuthCode("acme", "conn-oidc", req.ID,
			normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
		if err != nil {
			t.Fatalf("NewLoginAuthCode: %v", err)
		}

		var wg sync.WaitGroup
		var issueErr, disableErr error
		wg.Add(2)
		go func() { defer wg.Done(); issueErr = store.IssueCode(ctx, code) }()
		go func() {
			defer wg.Done()
			disableErr = store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled)
		}()
		wg.Wait()
		if disableErr != nil {
			t.Fatalf("round %d: disable: %v", round, disableErr)
		}
		// Disable has returned. Whatever code may exist must be dead: the
		// pending login is gone and redemption fails.
		if _, err := store.GetAuthRequest(ctx, req.ID); err != flow.ErrNotFound {
			t.Fatalf("round %d: pending login survived disable (issueErr=%v)", round, issueErr)
		}
		if _, err := svc.Redeem(ctx, code.Code, "https://app.example/callback"); err == nil {
			t.Fatalf("round %d: a code issued during the race redeemed after disable", round)
		}
		if err := store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusActive); err != nil {
			t.Fatalf("round %d: re-enable: %v", round, err)
		}
	}
}
