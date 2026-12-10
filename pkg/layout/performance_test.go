package layout_test

import (
	"testing"

	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/layout"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

// build300ItemTree constructs a windowed tree containing a 300-entry list,
// matching the performance acceptance scenario.
func build300ItemTree() spec.ReadWriter {
	items := make([]spec.Option, 0, 300)
	for i := 0; i < 300; i++ {
		items = append(items, opts.Child(ctrl.HBox(
			opts.FlexWidth(1),
			opts.Height(34),
			opts.Child(ctrl.Button(opts.Text("x"))),
			opts.Child(ctrl.Label(opts.FlexWidth(1), opts.Text("description"))),
			opts.Child(ctrl.Button(opts.Text("X"))),
		)))
	}
	return ctrl.VBox(
		opts.Key("root"),
		opts.Width(800),
		opts.Height(600),
		opts.Child(ctrl.VBox(
			opts.Key("body"),
			opts.FlexWidth(1),
			opts.FlexHeight(1),
			opts.Padding(10),
			opts.Gutter(1),
			opts.Child(ctrl.Form(opts.Key("form"), opts.FlexWidth(1), opts.Height(72))),
			opts.Child(ctrl.VBox(
				append([]spec.Option{opts.Key("list"), opts.FlexWidth(1), opts.FlexHeight(1)}, items...)...,
			)),
			opts.Child(ctrl.HBox(opts.Key("footer"), opts.FlexWidth(1), opts.Height(38))),
		)),
	)
}

// Benchmark300ItemReflow measures a single reflow of a 300-item windowed
// layout. The acceptance threshold is p95 <= 16ms; this benchmark reports the
// actual per-operation cost so regressions are visible in CI output.
func Benchmark300ItemReflow(b *testing.B) {
	surface := fake.NewSurface()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Rebuild the tree each iteration to include construction cost, then
		// perform the layout reflow against the headless surface.
		root := build300ItemTree()
		layout.Layout(root, surface)
	}
}

// Test300ItemReflowP95Under16ms asserts the explicit p95 latency target for a
// single reflow of a 300-item tree. It runs a fixed number of timed reflows
// and checks the slowest (p100, a stricter bound than p95) against 16ms.
func Test300ItemReflowP95Under16ms(t *testing.T) {
	const iterations = 200
	surface := fake.NewSurface()
	var maxNs int64
	for i := 0; i < iterations; i++ {
		root := build300ItemTree()
		elapsed := timeReflow(func() {
			layout.Layout(root, surface)
		})
		if elapsed > maxNs {
			maxNs = elapsed
		}
	}
	// Every observed reflow must land within 16ms, which implies p95 does too.
	if maxNs > 16_000_000 {
		t.Fatalf("slowest reflow was %dms, exceeding the 16ms p95 budget", maxNs/1_000_000)
	}
}
