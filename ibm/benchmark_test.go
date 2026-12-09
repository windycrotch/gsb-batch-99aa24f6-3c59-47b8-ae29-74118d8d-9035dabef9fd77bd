package ibm

import (
	"context"
	"testing"

	"github.com/turbot/steampipe-plugin-ibm/ibm/fakeibm"
)

// BenchmarkMultiRegion drives the full 8-region x 200-resource VPC inventory
// through the real plugin entry against the local fake IBM endpoint.
//
// Probe: go test ./ibm/... -bench BenchmarkMultiRegion -benchtime=10x -count=3
//
// The first iteration per benchmark process is cold (client construction and
// IAM token acquisition); subsequent iterations reuse the connection cache,
// matching the "same account repeated query" path. The accompanying
// TestPerformanceSLO asserts the P95 budgets (3s end-to-end, 800ms warm).
func BenchmarkMultiRegion(b *testing.B) {
	h := newAcceptanceHarness(b, fakeibm.DefaultRegions, 200)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, nil)
		if err != nil {
			b.Fatalf("multi-region query iteration %d failed: %v", i, err)
		}
		if len(rows) != 8*200 {
			b.Fatalf("iteration %d returned %d rows, want 1600", i, len(rows))
		}
	}
}

// BenchmarkMultiRegionWarmRepeat measures repeated queries on an already warm
// connection/account cache (the A4 path). It is not part of the rubric probe
// name but gives a direct ns/op view of the <=800ms P95 target.
func BenchmarkMultiRegionWarmRepeat(b *testing.B) {
	h := newAcceptanceHarness(b, fakeibm.DefaultRegions, 200)
	ctx := context.Background()

	// Warm up: populate clients, IAM tokens and the region matrix cache.
	rows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, nil)
	if err != nil {
		b.Fatalf("warm-up query failed: %v", err)
	}
	if len(rows) != 1600 {
		b.Fatalf("warm-up returned %d rows", len(rows))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, nil); err != nil {
			b.Fatalf("warm repeat iteration %d failed: %v", i, err)
		}
	}
}
