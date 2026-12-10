package ctrl_test

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

// applyState re-applies the option set for the current state, mirroring how
// the framework resolves state-driven styling.
func applyState(rw spec.ReadWriter) {
	for _, option := range rw.OptionsForState(rw.State()) {
		option(rw)
	}
}

func TestTextInputVisualState(t *testing.T) {
	t.Run("border color strictly follows focus/blur/default state", func(t *testing.T) {
		input := ctrl.TextInput(
			ctrl.Placeholder("Description"),
			opts.Key("stateful-input"),
		)

		// Resting default state.
		assert.Equal(input.State(), "default")
		defaultStroke := input.StrokeColor()

		// Focus applies the focused border.
		input.Emit(events.New(events.Focused, input, nil))
		assert.Equal(input.State(), "focused")
		applyState(input)
		focusedStroke := input.StrokeColor()
		assert.True(focusedStroke != defaultStroke, "focus must change the border color")

		// Blur restores a distinct active border rather than leaving the
		// focused color stuck.
		input.Emit(events.New(events.Blurred, input, nil))
		assert.Equal(input.State(), "active")
		applyState(input)
		blurredStroke := input.StrokeColor()
		assert.True(blurredStroke != focusedStroke, "blur must restore the inactive border")
	})

	t.Run("placeholder never overlaps text and reappears when cleared", func(t *testing.T) {
		input := ctrl.TextInput(
			ctrl.Placeholder("Description"),
			opts.Key("placeholder-input"),
		)

		// Empty input shows exactly one placeholder child.
		assert.Equal(input.ChildCount(), 1)
		placeholder := spec.FirstByKey(input, ctrl.PlaceholderKey)
		assert.NotNil(placeholder)

		// Entering text removes the placeholder so it cannot overlap content.
		input.Emit(events.New(events.CharEntered, input, "h"))
		input.Emit(events.New(events.CharEntered, input, "i"))
		assert.Equal(input.Text(), "hi")
		assert.True(spec.FirstByKey(input, ctrl.PlaceholderKey) == nil,
			"placeholder must be removed while text is present")

		// Clearing restores the placeholder exactly once (no duplicates).
		input.SetText("")
		assert.Equal(input.Text(), "")
		restored := spec.FirstByKey(input, ctrl.PlaceholderKey)
		assert.NotNil(restored)
		assert.Equal(restored.Text(), "Description")
		assert.Equal(input.ChildCount(), 1)

		// Re-entering text removes it again, confirming the toggle is stable.
		input.SetText("again")
		assert.True(spec.FirstByKey(input, ctrl.PlaceholderKey) == nil)
	})

	t.Run("SetState re-applies styling without extra handlers", func(t *testing.T) {
		input := ctrl.TextInput(opts.Key("no-handler-leak"))
		before := input.HandlerCount()
		input.Emit(events.New(events.Focused, input, nil))
		input.Emit(events.New(events.Blurred, input, nil))
		input.Emit(events.New(events.Focused, input, nil))
		assert.Equal(input.HandlerCount(), before,
			"state changes must not register additional handlers")
	})
}
