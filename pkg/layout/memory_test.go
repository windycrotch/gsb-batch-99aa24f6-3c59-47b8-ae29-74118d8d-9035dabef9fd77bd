package layout_test

import (
	"runtime"
	"testing"

	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/layout"
)

// TestReflowMemoryStable runs 500 reflows of a 300-item tree and asserts that
// retained heap memory does not grow beyond the 8MB acceptance budget. Trees
// become garbage after each iteration, so steady-state retained memory should
// stay flat rather than climbing with iteration count.
func TestReflowMemoryStable(t *testing.T) {
	const iterations = 500
	const budgetBytes = 8 * 1024 * 1024

	surface := fake.NewSurface()

	runtime.GC()
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)

	// Warm up to populate any one-time allocations.
	for i := 0; i < 10; i++ {
		layout.Layout(build300ItemTree(), surface)
	}
	runtime.GC()
	runtime.ReadMemStats(&baseline)

	for i := 0; i < iterations; i++ {
		root := build300ItemTree()
		layout.Layout(root, surface)
	}

	runtime.GC()
	var final runtime.MemStats
	runtime.ReadMemStats(&final)

	growth := int64(final.HeapAlloc) - int64(baseline.HeapAlloc)
	if growth > budgetBytes {
		t.Fatalf("retained heap grew by %d bytes over %d reflows; budget is %d",
			growth, iterations, budgetBytes)
	}
}
