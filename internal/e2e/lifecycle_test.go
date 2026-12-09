// SPDX-FileCopyrightText: Copyright 2026 SAP SE or an SAP affiliate company
//
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestEndpointLifecycleAcceptance drives the full endpoint lifecycle through
// the real REST stack and real PostgreSQL. It is the local stand-in for the
// task's A1-A9 acceptance checks.
func TestEndpointLifecycleAcceptance(t *testing.T) {
	if os.Getenv("ARCHER_E2E") != "1" {
		t.Skip("set ARCHER_E2E=1 (and optionally ARCHER_E2E_DSN) to run the HTTP acceptance harness")
	}

	h := newHarness(t)
	ctx := context.Background()

	t.Run("A1_create_counts_quota_and_query_behavior", func(t *testing.T) {
		proj := "proj-a1"
		h.putQuota(t, proj, 100, 100)
		svc := h.createService(t, proj, false)

		require.Equal(t, int64(0), h.quotaUsage(t, proj))

		res := h.createEndpoint(proj, svc, map[string]any{"network": epNetID})
		require.Equal(t, http.StatusCreated, res.Status, "create: %s", res.Raw)
		epID, _ := res.Body["id"].(string)
		require.NotEmpty(t, epID)
		require.Equal(t, "PENDING_CREATE", res.Body["status"])
		require.Equal(t, int64(1), h.quotaUsage(t, proj), "new PENDING_CREATE endpoint must count")

		// Existing query/get behavior is unchanged.
		g := h.getEndpoint(proj, epID)
		require.Equal(t, http.StatusOK, g.Status, g.Raw)
		require.Equal(t, epID, g.Body["id"])

		lst := h.call(http.MethodGet,
			"/endpoint?service_id="+svc+"&status=PENDING_CREATE&connection_mirroring=false", proj, nil)
		require.Equal(t, http.StatusOK, lst.Status, lst.Raw)
		items, ok := lst.Body["items"].([]any)
		require.True(t, ok)
		require.Len(t, items, 1)

		// Update tags/name through the existing PUT path.
		upd := h.call(http.MethodPut, "/endpoint/"+epID, proj,
			map[string]any{"tags": []string{"tag-a", "tag-b"}, "name": "renamed"})
		require.Equal(t, http.StatusOK, upd.Status, "update: %s", upd.Raw)
		tags, _ := upd.Body["tags"].([]any)
		require.ElementsMatch(t, []any{"tag-a", "tag-b"}, tags)
		require.Equal(t, "renamed", upd.Body["name"])

		// Delete converges and releases quota at cleanup completion.
		d := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusAccepted, d.Status, d.Raw)
		h.waitEndpointGone(t, epID, 10*time.Second)
		require.Equal(t, int64(0), h.quotaUsage(t, proj))
	})

	t.Run("A2_pending_approval_not_counted_until_accepted", func(t *testing.T) {
		proj := "proj-a2"
		h.putQuota(t, proj, 100, 100)
		svc := h.createService(t, proj, true)

		res := h.createEndpoint(proj, svc, map[string]any{"network": epNetID})
		require.Equal(t, http.StatusCreated, res.Status, "create: %s", res.Raw)
		epID, _ := res.Body["id"].(string)
		require.Equal(t, "PENDING_APPROVAL", res.Body["status"])
		require.Equal(t, int64(0), h.quotaUsage(t, proj), "PENDING_APPROVAL must not count")

		acc := h.acceptEndpoints(proj, svc, []string{epID})
		require.Equal(t, http.StatusOK, acc.Status, "accept: %s", acc.Raw)
		consumers, ok := acc.Payload.([]any)
		require.True(t, ok, "accept response must be a list, got %T", acc.Payload)
		require.Len(t, consumers, 1)
		require.Equal(t, "PENDING_CREATE", consumers[0].(map[string]any)["status"])

		require.Equal(t, int64(1), h.quotaUsage(t, proj), "accepted PENDING_CREATE must count")
		g := h.getEndpoint(proj, epID)
		require.Equal(t, http.StatusOK, g.Status)
		require.Equal(t, "PENDING_CREATE", g.Body["status"])

		d := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusAccepted, d.Status)
		h.waitEndpointGone(t, epID, 10*time.Second)
		require.Equal(t, int64(0), h.quotaUsage(t, proj))
	})

	t.Run("A3_concurrent_same_port_single_winner_400", func(t *testing.T) {
		proj := "proj-a3"
		h.putQuota(t, proj, 1000, 1000)
		svc := h.createService(t, proj, false)

		for i := 0; i < 30; i++ {
			sharedPort := uuid.NewString()
			h.stub.seedPort(sharedPort, proj)

			results := make([]callResult, 2)
			b := newBarrier(2)
			var wg sync.WaitGroup
			wg.Add(2)
			for k := 0; k < 2; k++ {
				go func(k int) {
					defer wg.Done()
					b.wait()
					results[k] = h.createEndpoint(proj, svc, map[string]any{"port": sharedPort})
				}(k)
			}
			b.release()
			wg.Wait()

			statuses := []int{results[0].Status, results[1].Status}
			require.ElementsMatch(t, []int{http.StatusCreated, http.StatusBadRequest}, statuses,
				"iter %d: statuses=%d/%d raw0=%s raw1=%s", i, results[0].Status, results[1].Status,
				results[0].Raw, results[1].Raw)

			var loser callResult
			var winnerID string
			for _, r := range results {
				if r.Status == http.StatusBadRequest {
					loser = r
				}
				if r.Status == http.StatusCreated {
					winnerID, _ = r.Body["id"].(string)
				}
			}
			msg, _ := loser.Body["message"].(string)
			require.Contains(t, msg, "already used", "iter %d message: %q", i, msg)

			// Exactly one endpoint_port row and one endpoint reference the port;
			// the losing request left no endpoint or endpoint_port record.
			require.Equal(t, int64(1), h.dbInt(t, `SELECT COUNT(*) FROM endpoint_port WHERE port_id=$1`, sharedPort))
			require.Equal(t, int64(1), h.dbInt(t, `
				SELECT COUNT(*) FROM endpoint e
				JOIN endpoint_port ep ON ep.endpoint_id = e.id
				WHERE ep.port_id = $1`, sharedPort))

			d := h.deleteEndpoint(proj, winnerID)
			require.Equal(t, http.StatusAccepted, d.Status, d.Raw)
			h.waitEndpointGone(t, winnerID, 10*time.Second)
		}
	})

	t.Run("A4_repeated_delete_idempotent_quota_once", func(t *testing.T) {
		proj := "proj-a4"
		h.putQuota(t, proj, 100, 100)
		svc := h.createService(t, proj, false)

		// Freeze the backend cleaner so the duplicate-delete window is deterministic.
		h.cleaner.Pause()
		defer h.cleaner.Resume()

		res := h.createEndpoint(proj, svc, map[string]any{"network": epNetID})
		require.Equal(t, http.StatusCreated, res.Status, res.Raw)
		epID, _ := res.Body["id"].(string)
		target, _ := res.Body["target"].(map[string]any)
		portID, _ := target["port"].(string)
		require.NotEmpty(t, portID)

		d1 := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusAccepted, d1.Status, d1.Raw)
		d2 := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusAccepted, d2.Status, "repeat delete must stay 202, got %s", d2.Raw)

		require.Equal(t, int64(1), h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE id=$1`, epID))
		require.Equal(t, "PENDING_DELETE", h.dbStatus(t, epID))
		// While cleanup is pending the quota is still occupied; release happens at completion.
		require.Equal(t, int64(1), h.quotaUsage(t, proj))

		h.cleaner.Resume()
		h.waitEndpointGone(t, epID, 10*time.Second)
		require.Equal(t, int64(0), h.quotaUsage(t, proj))

		// A third delete after the row is gone is a clean 404, never a 5xx.
		d3 := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusNotFound, d3.Status, d3.Raw)

		// The owned Neutron port was deleted by the cleaner exactly once.
		require.Equal(t, 1, h.stub.deleteAttemptCount(portID), "port %s delete attempts", portID)
	})

	t.Run("A5_delete_vs_accept_race_ends_pending_delete", func(t *testing.T) {
		proj := "proj-a5"
		h.putQuota(t, proj, 1000, 1000)
		svc := h.createService(t, proj, true)

		// Keep rows around until each race assertion has observed the state.
		h.cleaner.Pause()
		defer h.cleaner.Resume()

		for i := 0; i < 50; i++ {
			cr := h.createEndpoint(proj, svc, map[string]any{"network": epNetID})
			require.Equal(t, http.StatusCreated, cr.Status, cr.Raw)
			epID, _ := cr.Body["id"].(string)
			require.Equal(t, "PENDING_APPROVAL", cr.Body["status"])

			var dRes, aRes callResult
			b := newBarrier(2)
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				b.wait()
				dRes = h.deleteEndpoint(proj, epID)
			}()
			go func() {
				defer wg.Done()
				b.wait()
				aRes = h.acceptEndpoints(proj, svc, []string{epID})
			}()
			b.release()
			wg.Wait()

			require.NoError(t, dRes.Err)
			require.NoError(t, aRes.Err)
			require.Equal(t, http.StatusAccepted, dRes.Status, "delete iter %d: %s", i, dRes.Raw)
			// The accept either wins the guard (200 -> PENDING_CREATE, then delete
			// overwrites) or loses the row-lock race (0 rows -> 404). Both are safe.
			require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, aRes.Status,
				"accept iter %d: %s", i, aRes.Raw)

			status := h.dbStatus(t, epID)
			require.Equal(t, "PENDING_DELETE", status,
				"iter %d: delete/accept race regressed to %s (accept=%d)", i, status, aRes.Status)
		}

		h.cleaner.Resume()
		h.waitProjectCount(t, proj, 0, 20*time.Second)
		require.Equal(t, int64(0), h.quotaUsage(t, proj))
	})

	t.Run("A6_cleanup_failure_retry_releases_quota_once", func(t *testing.T) {
		proj := "proj-a6"
		h.putQuota(t, proj, 100, 100)
		svc := h.createService(t, proj, false)

		h.cleaner.Pause()
		defer h.cleaner.Resume()

		res := h.createEndpoint(proj, svc, map[string]any{"network": epNetID})
		require.Equal(t, http.StatusCreated, res.Status, res.Raw)
		epID, _ := res.Body["id"].(string)
		target, _ := res.Body["target"].(map[string]any)
		portID, _ := target["port"].(string)

		d := h.deleteEndpoint(proj, epID)
		require.Equal(t, http.StatusAccepted, d.Status)

		// First cleanup attempt: Neutron DELETE fails. The row and quota stay.
		h.stub.failDeleteOnce(portID)
		require.NoError(t, h.cleaner.Sweep(ctx))
		require.Equal(t, "PENDING_DELETE", h.dbStatus(t, epID))
		require.Equal(t, int64(1), h.quotaUsage(t, proj))
		require.Equal(t, 1, h.stub.deleteAttemptCount(portID))

		// Retry: the port delete succeeds and the guarded row delete runs once.
		require.NoError(t, h.cleaner.Sweep(ctx))
		h.waitEndpointGone(t, epID, 5*time.Second)
		require.Equal(t, int64(0), h.quotaUsage(t, proj))
		require.Equal(t, 2, h.stub.deleteAttemptCount(portID))

		// Further retries must not release anything again (row already gone).
		require.NoError(t, h.cleaner.Sweep(ctx))
		require.Equal(t, int64(0), h.quotaUsage(t, proj))
	})

	t.Run("A7_A8_200_mixed_load_three_rounds", func(t *testing.T) {
		h.runLoadRounds(t)
	})

	// Cross-scenario invariant: every endpoint row has its endpoint_port row
	// (the port-conflict loser is rolled back atomically).
	require.Equal(t, int64(0), h.dbInt(t, `
		SELECT COUNT(*) FROM endpoint e
		LEFT JOIN endpoint_port ep ON ep.endpoint_id = e.id
		WHERE ep.endpoint_id IS NULL`), "orphan endpoint without endpoint_port")
}

func uuidString() string {
	return uuid.NewString()
}
