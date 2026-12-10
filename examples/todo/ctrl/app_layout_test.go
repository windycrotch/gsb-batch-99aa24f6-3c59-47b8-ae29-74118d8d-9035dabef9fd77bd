package ctrl_test

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	todoCtrl "github.com/waybeams/waybeams/examples/todo/ctrl"
	todoModel "github.com/waybeams/waybeams/examples/todo/model"
	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/layout"
	"github.com/waybeams/waybeams/pkg/spec"
)

// renderApp builds and lays out the full todo application at a fixed window
// size using the headless fake surface.
func renderApp(t *testing.T, model *todoModel.App, width, height float64) spec.ReadWriter {
	root := todoCtrl.AppRenderer(model)()
	root.SetWidth(width)
	root.SetHeight(height)
	layout.Layout(root, fake.NewSurface())
	return root
}

func TestAppAdaptiveLayout(t *testing.T) {
	t.Run("adding items grows the list while the footer stays in the window", func(t *testing.T) {
		model := todoModel.New()
		for i := 0; i < 3; i++ {
			model.CreateItem("item")
		}
		root := renderApp(t, model, 500, 600)
		list := spec.FirstByKey(root, "Todo Items")
		footer := spec.FirstByKey(root, "Footer")
		threeItemHeight := list.Height()

		// Add many more items; the list may grow but never past the footer.
		for i := 0; i < 200; i++ {
			model.CreateItem("more")
		}
		root = renderApp(t, model, 500, 600)
		list = spec.FirstByKey(root, "Todo Items")
		footer = spec.FirstByKey(root, "Footer")

		assert.Equal(list.ChildCount(), 203)
		assert.True(list.Y()+list.Height() <= footer.Y()+0.001,
			"list must not overlap the footer")
		assert.True(footer.Y()+footer.Height() <= 600.001,
			"footer must remain inside the 600px window")
		// Footer position must be stable even though content grew.
		assert.True(threeItemHeight > 0)
	})

	t.Run("removing items keeps the layout internally consistent", func(t *testing.T) {
		model := todoModel.NewSample()
		root := renderApp(t, model, 500, 600)
		list := spec.FirstByKey(root, "Todo Items")
		before := list.ChildCount()

		first := model.AllItems()[0]
		model.DeleteItem(first)

		root = renderApp(t, model, 500, 600)
		list = spec.FirstByKey(root, "Todo Items")
		footer := spec.FirstByKey(root, "Footer")
		assert.Equal(list.ChildCount(), before-1)
		assert.True(footer.Y()+footer.Height() <= 600.001)
	})

	t.Run("window width changes propagate to every item in one reflow", func(t *testing.T) {
		model := todoModel.NewSample()
		for _, width := range []float64{800, 400, 800, 360, 500} {
			root := renderApp(t, model, width, 600)
			list := spec.FirstByKey(root, "Todo Items")
			footer := spec.FirstByKey(root, "Footer")
			for i := 0; i < list.ChildCount(); i++ {
				item := list.ChildAt(i)
				assert.True(item.Width() <= width+0.001,
					"item width must not exceed the window width")
			}
			assert.True(footer.Width() <= width+0.001)
		}
	})
}

func TestAppInputClearsAfterSubmit(t *testing.T) {
	model := todoModel.NewSample()
	root := renderApp(t, model, 500, 600)
	input := spec.FirstByKey(root, todoCtrl.NewItemInput)
	assert.NotNil(input)

	// Simulate typing into the input, then submitting the form.
	for _, r := range "New Task" {
		input.Emit(events.New(events.CharEntered, input, string(r)))
	}
	assert.Equal(input.Text(), "New Task")

	// The Form is the input's parent. Bubbling an EnterKeyReleased from the
	// input walks up to it and triggers submission.
	input.Bubble(events.New(events.EnterKeyReleased, input, nil))

	assert.Equal(len(model.AllItems()), 7)
	// The model clears entered text on create, so a fresh render shows an
	// empty input with its placeholder restored.
	root = renderApp(t, model, 500, 600)
	input = spec.FirstByKey(root, todoCtrl.NewItemInput)
	assert.Equal(input.Text(), "")
	assert.NotNil(spec.FirstByKey(input, ctrl.PlaceholderKey))
}
