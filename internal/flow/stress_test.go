package flow_test

// Stress and latency tests mirroring the acceptance criteria: concurrent
// logins racing a disable must yield zero issuances after disable returns,
// cleanup must leave zero invalidated residue, and redemption must stay
// fast.

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	"keyway/internal/normalize"
)

// TestStressDisableUnderConcurrentFinishes runs many finishes concurrently
// with one disable and asserts the post-condition: once disable returns, no
// code minted in that window is redeemable, and cleanup leaves zero invalidated
// residue.
func TestStressDisableUnderConcurrentFinishes(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	const logins = 200
	requests := make([]flow.AuthRequest, logins)
	for i := 0; i < logins; i++ {
		req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
			ConnectionID: "conn-oidc", Protocol: connection.ConnectionTypeOIDC,
			State: fmt.Sprintf("stress-state-%d", i), Nonce: fmt.Sprintf("stress-nonce-%d", i),
			RedirectURI: "https://app.example/callback", Now: time.Now()})
		if err != nil {
			t.Fatalf("NewAuthRequest %d: %v", i, err)
		}
		if err := store.SaveAuthRequest(ctx, req); err != nil {
			t.Fatalf("SaveAuthRequest %d: %v", i, err)
		}
		requests[i] = req
	}

	var mu sync.Mutex
	var minted []string
	var wg sync.WaitGroup
	for i := 0; i < logins; i++ {
		req := requests[i]
		wg.Add(1)
		go func(req flow.AuthRequest) {
			defer wg.Done()
			c, err := flow.NewLoginAuthCode("acme", "conn-oidc", req.ID,
				normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
			if err != nil {
				return
			}
			if err := store.IssueCode(ctx, c); err == nil {
				mu.Lock()
				minted = append(minted, c.Code)
				mu.Unlock()
			}
		}(req)
	}
	var disableErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		disableErr = store.UpdateConnectionStatus(ctx, "conn-oidc", connection.ConnectionStatusDisabled)
	}()
	wg.Wait()
	if disableErr != nil {
		t.Fatalf("disable: %v", disableErr)
	}

	// Every code that was minted during the race — including any that
	// committed before the disable's transaction — must now be dead.
	liveAfterDisable := 0
	for _, code := range minted {
		if _, err := svc.Redeem(ctx, code, "https://app.example/callback"); err == nil {
			liveAfterDisable++
		}
	}
	if liveAfterDisable != 0 {
		t.Errorf("%d codes redeemable after disable returned", liveAfterDisable)
	}
	for _, req := range requests {
		if _, err := store.GetAuthRequest(ctx, req.ID); err != flow.ErrNotFound {
			t.Errorf("pending login %q survived disable", req.ID)
		}
	}

	// The transactional purge already reclaimed everything, so a cleanup
	// pass finds nothing to remove.
	removed, err := svc.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if removed != 0 {
		t.Errorf("cleanup removed %d records after disable purge; want 0 residue", removed)
	}
	t.Logf("finishes that minted during the race (all now dead): %d/%d", len(minted), logins)
}

// TestRedeemLatencyP95 pins the single-exchange latency budget: over many
// exchanges, the 95th percentile must stay under 50ms. The bound is generous
// for CI; the point is that redemption stays a single indexed DELETE.
func TestRedeemLatencyP95(t *testing.T) {
	ctx := context.Background()
	store := testStore(t)
	seedTenant(t, store)
	seedOIDC(t, store, "conn-oidc", testOIDCIssuer(t))
	svc := testService(t, store)

	const samples = 200
	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		code, err := flow.NewAuthCode("acme", "conn-oidc",
			normalize.Identity{Email: "ada@example.com"}, "https://app.example/callback", time.Now())
		if err != nil {
			t.Fatalf("NewAuthCode: %v", err)
		}
		if err := store.IssueCode(ctx, code); err != nil {
			t.Fatalf("IssueCode: %v", err)
		}
		start := time.Now()
		if _, err := svc.Redeem(ctx, code.Code, "https://app.example/callback"); err != nil {
			t.Fatalf("Redeem: %v", err)
		}
		durations = append(durations, time.Since(start))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[(len(durations)*95)/100]
	if p95 > 50*time.Millisecond {
		t.Errorf("redeem P95 = %v, want <= 50ms", p95)
	}
	t.Logf("redeem P95 = %v over %d exchanges", p95, samples)
}
