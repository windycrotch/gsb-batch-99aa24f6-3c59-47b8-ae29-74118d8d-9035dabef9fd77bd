package spec_test

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

func countTreeHandlers(r spec.ReadWriter) int {
	total := r.HandlerCount()
	for _, child := range r.Children() {
		total += countTreeHandlers(child)
	}
	return total
}

func TestUnsubTreeReleasesSubscriptions(t *testing.T) {
	t.Run("releases every handler in a subtree", func(t *testing.T) {
		root := ctrl.VBox(
			opts.Key("root"),
			opts.Child(ctrl.TextInput(opts.Key("a"))),
			opts.Child(ctrl.Button(opts.Key("b"))),
		)
		root.On(events.Invalidated, func(events.Event) {})

		assert.True(countTreeHandlers(root) > 0, "tree should start with handlers")

		spec.UnsubTree(root)

		assert.Equal(countTreeHandlers(root), 0,
			"UnsubTree must release all subscriptions in the subtree")
	})

	t.Run("repeated build and teardown cycles do not accumulate handlers", func(t *testing.T) {
		var baseline int
		for cycle := 0; cycle < 50; cycle++ {
			root := ctrl.VBox(
				opts.Key("root"),
				opts.Child(ctrl.TextInput(opts.Key("input"))),
				opts.Child(ctrl.Button(opts.Key("button"))),
			)
			root.On(events.Invalidated, func(events.Event) {})

			if cycle == 0 {
				baseline = countTreeHandlers(root)
				assert.True(baseline > 0)
			} else {
				assert.Equal(countTreeHandlers(root), baseline,
					"fresh trees must carry a constant number of handlers")
			}

			spec.UnsubTree(root)
			assert.Equal(countTreeHandlers(root), 0)
		}
	})
}
