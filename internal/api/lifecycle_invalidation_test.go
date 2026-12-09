package api

// Lifecycle invalidation at the HTTP boundary: disabling or deleting a
// connection must stop logins already in flight and codes already issued,
// while keeping the existing JSON error shape and not distinguishing a
// revoked code from an unknown one.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	"keyway/internal/normalize"
)

// TestDisableMidLoginStopsCallback pins that a login started before a
// disable cannot finish: the callback rejects and no code reaches the app.
func TestDisableMidLoginStopsCallback(t *testing.T) {
	server, store, _, idpKey, idpCert := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-saml", Protocol: connection.ConnectionTypeSAML,
		State: "relay-mid", SAMLRequestID: "req-mid",
		RedirectURI: apiApp, Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}

	if rec := doPost(t, routes, "/admin/connections/conn-saml/disable", ``); rec.Code != http.StatusOK {
		t.Fatalf("disable status = %d: %s", rec.Code, rec.Body.String())
	}

	responseB64, relay := apiMint(t, idpKey, idpCert, "req-mid", "relay-mid")
	form := url.Values{"SAMLResponse": {responseB64}, "RelayState": {relay}}
	rec := httptestRecord(t, routes, httptestNewPostForm(t, "/callback/saml/conn-saml", form))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("callback after disable: status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Errorf("callback after disable redirected to %q; expected no code", loc)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body["error"] != "login_failed" || body["error_description"] == "" {
		t.Errorf("error body = %v, want login_failed with description", body)
	}
	for _, key := range []string{"code", "connection_id", "status"} {
		if _, present := body[key]; present {
			t.Errorf("error body grew a new field %q: %v", key, body)
		}
	}
}

// TestRevokedCodeIndistinguishableFromUnknown pins the token contract:
// a code invalidated by a disable returns invalid_grant with the exact same
// body as an unknown code, so the endpoint is not an existence oracle.
func TestRevokedCodeIndistinguishableFromUnknown(t *testing.T) {
	server, store, _, _, _ := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	code, err := flow.NewAuthCode("acme", "conn-saml",
		normalize.Identity{Email: "ada@example.com"}, apiApp, time.Now())
	if err != nil {
		t.Fatalf("NewAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, code); err != nil {
		t.Fatalf("IssueCode: %v", err)
	}
	if rec := doPost(t, routes, "/admin/connections/conn-saml/disable", ``); rec.Code != http.StatusOK {
		t.Fatalf("disable status = %d", rec.Code)
	}

	tokenForm := url.Values{"code": {code.Code}, "redirect_uri": {apiApp}}
	revoked := httptestRecord(t, routes, httptestNewPostForm(t, "/token", tokenForm))
	unknownForm := url.Values{"code": {"never-issued"}, "redirect_uri": {apiApp}}
	unknown := httptestRecord(t, routes, httptestNewPostForm(t, "/token", unknownForm))

	if revoked.Code != http.StatusBadRequest {
		t.Fatalf("revoked code status = %d, want 400", revoked.Code)
	}
	if revoked.Body.String() != unknown.Body.String() {
		t.Errorf("revoked body %q differs from unknown body %q",
			revoked.Body.String(), unknown.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(revoked.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body["error"] != "invalid_grant" {
		t.Errorf("error = %q, want invalid_grant", body["error"])
	}
}

// TestDeleteMidLoginStopsCallback pins the delete variant of the same
// guarantee.
func TestDeleteMidLoginStopsCallback(t *testing.T) {
	server, store, _, idpKey, idpCert := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-saml", Protocol: connection.ConnectionTypeSAML,
		State: "relay-del", SAMLRequestID: "req-del",
		RedirectURI: apiApp, Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}
	if rec := httptestRecord(t, routes, httptestNewDelete(t, "/admin/connections/conn-saml")); rec.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d", rec.Code)
	}

	responseB64, relay := apiMint(t, idpKey, idpCert, "req-del", "relay-del")
	form := url.Values{"SAMLResponse": {responseB64}, "RelayState": {relay}}
	rec := httptestRecord(t, routes, httptestNewPostForm(t, "/callback/saml/conn-saml", form))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("callback after delete: status = %d, want 400", rec.Code)
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Errorf("callback after delete redirected to %q", loc)
	}
}
