// SPDX-FileCopyrightText: Copyright 2026 SAP SE or an SAP affiliate company
//
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// runLoadRounds executes the task's A7/A8 workload: three rounds of a 200
// endpoint concurrent create/delete mixed load against real HTTP + Postgres
// + the Neutron stub, measuring create and quota latencies and asserting that
// quota usage equals the live endpoint count with zero error after each round.
func (h *harness) runLoadRounds(t *testing.T) {
	t.Helper()

	const project = "proj-load"
	const rounds = 3
	const burst = 100 // 100 creates + 100 deletes in the mixed phase = 200 requests

	h.putQuota(t, project, 100000, 100000)
	svcID := h.createService(t, project, false)

	var (
		createLatMu sync.Mutex
		createLats  []time.Duration
		quotaLatMu  sync.Mutex
		quotaLats   []time.Duration
	)
	addCreateLat := func(d time.Duration) {
		createLatMu.Lock()
		createLats = append(createLats, d)
		createLatMu.Unlock()
	}
	addQuotaLat := func(d time.Duration) {
		quotaLatMu.Lock()
		quotaLats = append(quotaLats, d)
		quotaLatMu.Unlock()
	}

	for round := 1; round <= rounds; round++ {
		// Phase A: a pure concurrent create burst of 100 endpoints.
		batchA := h.concurrentCreateBurst(t, project, svcID, burst, addCreateLat)
		require.Len(t, batchA, burst)

		// Phase B: the mixed 200-request burst — 100 new creates, 100 deletes
		// of batch A, and 50 concurrent quota reads — all released together.
		b := newBarrier(0)
		var wg sync.WaitGroup

		batchBIDs := make([]string, burst)
		createStatus := make([]int, burst)
		for i := 0; i < burst; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				b.wait()
				res := h.createEndpoint(project, svcID, map[string]any{"network": epNetID})
				addCreateLat(res.Duration)
				createStatus[i] = res.Status
				if res.Status == http.StatusCreated {
					batchBIDs[i], _ = res.Body["id"].(string)
				}
			}(i)
		}

		deleteStatus := make([]int, burst)
		for i := 0; i < burst; i++ {
			id := batchA[i]
			wg.Add(1)
			go func(i int, id string) {
				defer wg.Done()
				b.wait()
				res := h.deleteEndpoint(project, id)
				deleteStatus[i] = res.Status
			}(i, id)
		}

		quotaStatus := make([]int, 50)
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				b.wait()
				res := h.call(http.MethodGet, "/quotas/"+project, project, nil)
				addQuotaLat(res.Duration)
				quotaStatus[i] = res.Status
			}(i)
		}

		b.release()
		wg.Wait()

		for i, st := range createStatus {
			require.Equal(t, http.StatusCreated, st, "round %d batchB create %d", round, i)
			require.NotEmpty(t, batchBIDs[i])
		}
		for i, st := range deleteStatus {
			require.Equal(t, http.StatusAccepted, st, "round %d delete %d", round, i)
		}
		for i, st := range quotaStatus {
			require.Equal(t, http.StatusOK, st, "round %d quota read %d", round, i)
		}

		// Wait for the cleaner to finish deleting batch A.
		require.Eventually(t, func() bool {
			return h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE id = ANY($1::uuid[])`, batchA) == 0
		}, 20*time.Second, 50*time.Millisecond, "round %d batch A cleanup", round)

		// The surviving live endpoints are exactly batch B (100 rows). Quota
		// usage read through the quota API must match the DB count exactly.
		dbAlive := h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE project_id = $1`, project)
		used := h.quotaUsage(t, project)
		require.Equal(t, int64(burst), dbAlive, "round %d alive count", round)
		require.Equal(t, dbAlive, used,
			"round %d quota usage (%d) != live endpoints (%d)", round, used, dbAlive)
		t.Logf("round %d: quota in_use_endpoint=%d db alive=%d (error=0)", round, used, dbAlive)

		// Tear down batch B so the next round starts from zero.
		var delWg sync.WaitGroup
		for _, id := range batchBIDs {
			delWg.Add(1)
			go func(id string) {
				defer delWg.Done()
				_ = h.deleteEndpoint(project, id)
			}(id)
		}
		delWg.Wait()
		h.waitProjectCount(t, project, 0, 20*time.Second)
		require.Eventually(t, func() bool { return h.quotaUsage(t, project) == 0 },
			10*time.Second, 50*time.Millisecond, "round %d quota reset", round)
	}

	// Final three-round invariant.
	require.Equal(t, int64(0), h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE project_id=$1`, project))
	require.Equal(t, int64(0), h.quotaUsage(t, project))

	p95 := percentile(createLats, 0.95)
	p99 := percentile(createLats, 0.99)
	qp95 := percentile(quotaLats, 0.95)
	t.Logf("CREATE latency samples=%d P50=%v P95=%v P99=%v (budget P95<=300ms P99<=800ms)",
		len(createLats), percentile(createLats, 0.50), p95, p99)
	t.Logf("QUOTA  latency samples=%d P95=%v (budget P95<=150ms)", len(quotaLats), qp95)

	require.LessOrEqual(t, p95, 300*time.Millisecond, "create P95 %v exceeds 300ms", p95)
	require.LessOrEqual(t, p99, 800*time.Millisecond, "create P99 %v exceeds 800ms", p99)
	require.LessOrEqual(t, qp95, 150*time.Millisecond, "quota P95 %v exceeds 150ms", qp95)
}

// concurrentCreateBurst fires n create requests at a shared barrier and
// returns the created endpoint IDs in worker order.
func (h *harness) concurrentCreateBurst(t *testing.T, project, svcID string, n int,
	recordLat func(time.Duration)) []string {
	t.Helper()
	ids := make([]string, n)
	statuses := make([]int, n)
	b := newBarrier(n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			b.wait()
			res := h.createEndpoint(project, svcID, map[string]any{"network": epNetID})
			if recordLat != nil {
				recordLat(res.Duration)
			}
			statuses[i] = res.Status
			if res.Status == http.StatusCreated {
				ids[i], _ = res.Body["id"].(string)
			}
		}(i)
	}
	b.release()
	wg.Wait()
	for i, st := range statuses {
		require.Equal(t, http.StatusCreated, st, "burst create %d", i)
		require.NotEmpty(t, ids[i])
	}
	return ids
}
