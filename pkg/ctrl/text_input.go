package ctrl

import (
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
	"github.com/waybeams/waybeams/pkg/views"
)

const PlaceholderKey = "TextInput.Placeholder"
const TextKey = "TextInput.Text"

// Text input visual states.
const (
	// inputStateDefault is the resting, unfocused state.
	inputStateDefault = "default"
	// inputStateActive is the blurred state after the control was focused
	// at least once.
	inputStateActive = "active"
	// inputStateFocused is the state while the control holds focus.
	inputStateFocused = "focused"
)

type TextInputSpec struct {
	LabelSpec

	placeholder string
}

func (t *TextInputSpec) Placeholder() string {
	return t.placeholder
}

// syncPlaceholder ensures the placeholder child exists exactly when the
// input is empty and a placeholder string was configured. It is safe to run
// repeatedly: it neither duplicates an existing placeholder nor leaves one
// behind after text is entered, so the placeholder can never overlap real
// content and always reappears once the field is cleared.
func (t *TextInputSpec) syncPlaceholder() {
	existing := spec.FirstByKey(t, PlaceholderKey)
	shouldShow := t.Text() == "" && t.placeholder != ""

	if shouldShow && existing == nil {
		placeholder := Label(
			opts.IsFocusable(false),
			opts.FontColor(0x666666ff),
			opts.Key(PlaceholderKey),
			opts.Text(t.placeholder),
			opts.IsMeasured(false),
		)
		t.SetChildren(append(t.Children(), placeholder))
		placeholder.SetParent(t)
		return
	}

	if !shouldShow && existing != nil {
		remaining := make([]spec.ReadWriter, 0, len(t.Children()))
		for _, child := range t.Children() {
			if child == existing {
				continue
			}
			remaining = append(remaining, child)
		}
		t.SetChildren(remaining)
	}
}

// SetText updates the text content and reconciles the placeholder so that
// clearing the input restores the placeholder immediately.
func (t *TextInputSpec) SetText(text string) {
	t.LabelSpec.SetText(text)
	t.syncPlaceholder()
}

// TextInput is a control that allows the user to input text.
var TextInput = func(options ...spec.Option) spec.ReadWriter {
	input := &TextInputSpec{}

	var charEnteredHandler = func(e events.Event) {
		target := e.Target().(spec.ReadWriter)
		updatedText := target.Text() + e.Payload().(string)
		target.SetText(updatedText)
		target.Emit(events.New(events.TextChanged, target, updatedText))
	}

	// Border color must strictly follow the current state. Register all
	// three states up front and drive them exclusively through focus events
	// so a blur always restores the inactive border color.
	input.PushUnsub(input.On(events.Blurred, opts.OptionsHandler(opts.SetState(inputStateActive))))
	input.PushUnsub(input.On(events.CharEntered, charEnteredHandler))
	input.PushUnsub(input.On(events.Focused, opts.OptionsHandler(opts.SetState(inputStateFocused))))
	input.SetBgColor(0xfefefeff)
	input.SetHAlign(spec.AlignLeft)
	input.SetIsFocusable(true)
	input.SetIsMeasured(true)
	input.SetIsTextInput(true)
	input.SetLayoutType(spec.StackLayoutType)
	input.SetSpecName("TextInput")
	input.SetStrokeSize(1)
	input.SetView(views.LabelView)

	// The default state is applied first; it also establishes the initial
	// currentState so later state switches resolve through OptionsForState.
	opts.OnState(inputStateDefault, opts.StrokeColor(0x999999ff))(input)
	opts.OnState(inputStateActive, opts.StrokeColor(0x666666ff))(input)
	opts.OnState(inputStateFocused, opts.StrokeColor(0x44d9e6ff))(input)
	input.SetState(inputStateDefault)

	spec.Apply(input, options...)

	// Build the placeholder from the initial (option-configured) text value.
	input.syncPlaceholder()

	return input
}

// Placeholder Option that only works with TextInputSpec instances. This text
// will appear in the text input whenever the Text property is empty.
func Placeholder(text string) spec.Option {
	return func(d spec.ReadWriter) {
		d.(*TextInputSpec).placeholder = text
	}
}
