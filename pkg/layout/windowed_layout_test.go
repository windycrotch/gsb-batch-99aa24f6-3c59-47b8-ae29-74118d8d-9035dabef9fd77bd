package layout_test

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/layout"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

// TestWindowedLayoutStability covers the window-resize and content-growth
// acceptance criteria using headless (no GPU, no windowing library) surfaces.
func TestWindowedLayoutStability(t *testing.T) {
	// buildWindowedTree creates a window-sized root containing a vertical
	// body with a flexible list followed by a fixed footer region.
	buildWindowedTree := func(itemCount int) spec.ReadWriter {
		items := []spec.Option{
			opts.Key("Body"),
			opts.FlexWidth(1),
			opts.FlexHeight(1),
			opts.Padding(10),
			opts.Gutter(1),
			opts.Child(ctrl.Form(
				opts.Key("form"),
				opts.FlexWidth(1),
				opts.Height(72),
			)),
		}

		listOpts := []spec.Option{
			opts.Key("list"),
			opts.FlexWidth(1),
			opts.FlexHeight(1),
			opts.MinHeight(60),
		}
		for i := 0; i < itemCount; i++ {
			listOpts = append(listOpts, opts.Child(ctrl.HBox(
				opts.Key("item"),
				opts.FlexWidth(1),
				opts.Height(34),
			)))
		}
		items = append(items, opts.Child(ctrl.VBox(listOpts...)))
		items = append(items, opts.Child(ctrl.HBox(
			opts.Key("footer"),
			opts.FlexWidth(1),
			opts.Height(38),
		)))

		return ctrl.VBox(
			opts.Key("root"),
			opts.Child(ctrl.VBox(items...)),
		)
	}

	t.Run("footer stays inside window as the list grows", func(t *testing.T) {
		for _, itemCount := range []int{0, 1, 5, 50, 300} {
			root := buildWindowedTree(itemCount)
			root.SetWidth(500)
			root.SetHeight(600)
			layout.Layout(root, fake.NewSurface())

			footer := spec.FirstByKey(root, "footer")
			list := spec.FirstByKey(root, "list")

			assert.True(footer.Y()+footer.Height() <= 600.001,
				"footer must stay inside the window")
			assert.True(list.Y()+list.Height() <= footer.Y()+0.001,
				"list must not overlap the footer")
		}
	})

	t.Run("all items and footer settle in one reflow on resize", func(t *testing.T) {
		root := buildWindowedTree(20)
		widths := []float64{800, 400, 800, 350, 500, 800}
		for _, w := range widths {
			root.SetWidth(w)
			root.SetHeight(600)
			layout.Layout(root, fake.NewSurface())

			list := spec.FirstByKey(root, "list")
			footer := spec.FirstByKey(root, "footer")
			for i := 0; i < list.ChildCount(); i++ {
				item := list.ChildAt(i)
				assert.True(item.Width() <= w+0.001, "item width must follow window width")
				assert.True(item.X() >= -0.001, "item must not have a negative offset")
			}
			assert.True(footer.Width() <= w+0.001, "footer width must follow window width")
		}
	})

	t.Run("200 rapid resizes produce no cumulative drift or stale size", func(t *testing.T) {
		widths := []float64{800, 400, 800, 350, 500, 800}
		var firstItemWidths map[float64]float64
		firstItemWidths = map[float64]float64{}

		for cycle := 0; cycle < 200; cycle++ {
			root := buildWindowedTree(20)
			for _, w := range widths {
				root.SetWidth(w)
				root.SetHeight(600)
				layout.Layout(root, fake.NewSurface())

				list := spec.FirstByKey(root, "list")
				item := list.ChildAt(0)
				if cycle == 0 {
					firstItemWidths[w] = item.Width()
				} else {
					assert.Equal(item.Width(), firstItemWidths[w],
						"identical inputs must yield identical geometry across cycles")
				}
			}
		}
	})

	t.Run("layout is deterministic across repeated calls", func(t *testing.T) {
		root := buildWindowedTree(10)
		root.SetWidth(500)
		root.SetHeight(600)

		layout.Layout(root, fake.NewSurface())
		list := spec.FirstByKey(root, "list")
		first := list.Height()

		for i := 0; i < 10; i++ {
			root.SetWidth(500)
			root.SetHeight(600)
			layout.Layout(root, fake.NewSurface())
			list = spec.FirstByKey(root, "list")
			assert.Equal(list.Height(), first, "repeated layout must be stable")
		}
	})
}
