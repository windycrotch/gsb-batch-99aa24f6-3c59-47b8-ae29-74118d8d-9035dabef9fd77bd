package api

// connect_callback_gateway_test.go — the API side of the dual-number callback
// state chain: POST /v1/calls/connect is a thin tenant-authenticated proxy to
// the gateway's loopback /control/connect. When the gateway refuses a second
// callback for an agent that already has one in flight (HTTP 409,
// errConnectInFlight in internal/media/signaling), gatewayPlace must forward
// that status and message to the console instead of masking it as a 502.
//
// This constructs the api Server with only the gateway-client fields
// gatewayPlace uses, so it needs no Postgres (unlike the router-level tests
// in handlers_connect_test.go, which dbtest.Setup skips without TRING_TEST_DSN).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/shridarpatil/tring/internal/authtoken"
)

func TestConnectCallbackConflictPassesThroughGateway(t *testing.T) {
	secret := []byte("api-gateway-test-secret-at-least-32-bytes!!")
	tenant := uuid.New()
	callID := uuid.New()

	var calls atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The API mints a 30s control token per placement; the gateway scope
		// is what keeps one tenant's callbacks off another's.
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		c, err := authtoken.ParseControl(tok, secret)
		if err != nil || c.TenantID != tenant {
			t.Errorf("gateway control token: c=%+v err=%v", c, err)
		}
		if r.URL.Path != "/control/connect" {
			t.Errorf("gateway path = %q, want /control/connect", r.URL.Path)
		}
		var body connectCallRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.AgentNumber != "9876543210" || body.ClientNumber != "9812345678" {
			t.Errorf("gateway body = %+v", body)
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]uuid.UUID{"call_id": callID})
			return
		}
		// The duplicate for the same agent is the per-agent in-flight conflict.
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "agent already has a callback in progress"})
	}))
	defer gw.Close()

	s := &Server{
		jwtSecret:         secret,
		gatewayControlURL: gw.URL,
		gatewayHTTP:       http.DefaultClient,
	}

	// Minting directly also verifies the token shape the gateway parses above.
	tok, err := s.issueControlToken(tenant)
	if err != nil {
		t.Fatalf("issueControlToken: %v", err)
	}
	if c, err := authtoken.ParseControl(tok, secret); err != nil || c.TenantID != tenant {
		t.Fatalf("issued token = %+v err=%v", c, err)
	}

	ctx := context.Background()
	req := connectCallRequest{AgentNumber: "9876543210", ClientNumber: "9812345678"}

	id, code, msg := s.gatewayPlace(ctx, tenant, "/control/connect", req)
	if code != 0 || id != callID {
		t.Fatalf("first place: id=%v code=%d msg=%q, want %v/0", id, code, msg, callID)
	}

	_, code, msg = s.gatewayPlace(ctx, tenant, "/control/connect", req)
	if code != http.StatusConflict {
		t.Fatalf("duplicate place: code=%d, want 409 (msg=%q)", code, msg)
	}
	if msg != "agent already has a callback in progress" {
		t.Fatalf("conflict message = %q, want the gateway's reason passed through", msg)
	}
}
