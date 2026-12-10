package scheduler

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

// countTreeHandlers sums registered handlers across a spec tree.
func countTreeHandlers(r spec.ReadWriter) int {
	if r == nil {
		return 0
	}
	total := r.HandlerCount()
	for _, child := range r.Children() {
		total += countTreeHandlers(child)
	}
	return total
}

func lifecycleTree() spec.ReadWriter {
	return ctrl.VBox(
		opts.Child(ctrl.TextInput(opts.Key("lifecycle-input"))),
	)
}

// TestCloseReleasesWindowSubscriptionAndTree verifies the window-close
// acceptance criterion directly: after Close, the window's resize handler and
// every spec-tree event handler must be released. The frame loop is not
// started, so the fake clock's blocking sleep cannot make this test flaky.
func TestCloseReleasesWindowSubscriptionAndTree(t *testing.T) {
	win := fake.NewWindow()
	surface := fake.NewSurface()
	s := New(
		win,
		surface,
		lifecycleTree,
		nil,
	)

	// Mimic Listen registering the resize handler.
	s.resizeUnsub = win.OnResize(func(events.Event) {})
	assert.Equal(win.HandlerCount(), 1)

	// Mimic renderSpecs storing a tree with its own handlers.
	root := lifecycleTree()
	root.On(events.Invalidated, func(events.Event) {})
	s.root = root
	assert.True(countTreeHandlers(root) > 0)

	s.Close()

	assert.Equal(win.HandlerCount(), 0,
		"Close must release the window resize subscription")
	assert.Equal(countTreeHandlers(root), 0,
		"Close must release the spec tree's event handlers")
	assert.True(s.isClosed, "Close must mark the scheduler closed")
}

// TestCloseIsIdempotent ensures a second Close does not panic or re-release
// resources incorrectly.
func TestCloseIsIdempotent(t *testing.T) {
	win := fake.NewWindow()
	surface := fake.NewSurface()
	s := New(win, surface, lifecycleTree, nil)
	s.resizeUnsub = win.OnResize(func(events.Event) {})

	s.Close()
	s.Close() // must not panic
	assert.Equal(win.HandlerCount(), 0)
}

// TestRenderReleasesPreviousTree verifies that rebuilding the spec tree on
// invalidation releases the previous tree's subscriptions rather than
// accumulating them over the window's lifetime.
func TestRenderReleasesPreviousTree(t *testing.T) {
	win := fake.NewWindow()
	surface := fake.NewSurface()
	s := New(win, surface, lifecycleTree, nil)
	win.SetWidth(800)
	win.SetHeight(600)

	s.shouldRender = true
	s.renderSpecs()
	first := s.root
	assert.True(countTreeHandlers(first) > 0)

	// Trigger another render; the first tree must be fully released.
	s.shouldRender = true
	s.renderSpecs()

	assert.Equal(countTreeHandlers(first), 0,
		"re-rendering must release the previous spec tree's handlers")
	assert.True(s.root != first, "a new tree must replace the old one")
}
