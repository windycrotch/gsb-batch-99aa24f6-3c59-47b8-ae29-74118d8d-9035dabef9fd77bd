package scheduler

import (
	"github.com/waybeams/waybeams/pkg/clock"
	"github.com/waybeams/waybeams/pkg/events"
	"github.com/waybeams/waybeams/pkg/layout"
	"github.com/waybeams/waybeams/pkg/spec"
)

const shouldPollEvents = true

// Scheduler manages Specification lifecycle and rendering interactions with
// the host environment.
type Scheduler struct {
	clock            clock.Clock
	factory          spec.Factory
	isClosed         bool
	lastWindowHeight float64
	lastWindowWidth  float64
	root             spec.ReadWriter
	resizeUnsub      events.Unsubscriber
	shouldRender     bool
	shouldLayout     bool
	shouldDraw       bool
	surface          spec.Surface
	window           spec.Window
}

func (s *Scheduler) specInvalidatedHandler(e events.Event) {
	s.shouldRender = true
}

func (s *Scheduler) renderSpecs() {
	if s.shouldRender {
		// Release the previous tree's subscriptions before replacing it. Each
		// invalidation rebuilds the whole spec tree; without releasing the old
		// one, its per-node handlers would remain reachable through the event
		// emitters and accumulate over the lifetime of the window.
		if s.root != nil {
			spec.UnsubTree(s.root)
		}

		w, h := s.window.Width(), s.window.Height()
		s.lastWindowHeight = h
		s.lastWindowWidth = w

		// Create a new Spec tree and store it.
		root := s.factory()
		s.root = root
		root.On(events.Invalidated, s.specInvalidatedHandler)
	}
}

func (s *Scheduler) layoutSpecs() {
	if s.shouldRender || s.shouldLayout {
		s.root.SetWidth(s.window.Width())
		s.root.SetHeight(s.window.Height())

		layout.Layout(s.root, s.surface)
	}
}

func (s *Scheduler) drawSpecs() {
	if s.shouldRender || s.shouldLayout {
		layout.Draw(s.root, s.surface)
	}
}

func (s *Scheduler) Listen() {
	s.window.Init()
	// Retain the resize unsubscriber so Close can release the window-level
	// subscription and repeated open/close cycles cannot grow its handler
	// count.
	s.resizeUnsub = s.window.OnResize(s.windowResizedHandler)

	s.surface.Init()

	defer s.Close()

	s.clock.OnFrame(func() bool {
		return s.frameHandler(shouldPollEvents)
	}, s.window.FrameRate())
}

func (s *Scheduler) windowResizedHandler(e events.Event) {
	s.shouldLayout = true
}

func (s *Scheduler) frameHandler(pollEvents bool) bool {
	if s.shouldRender || s.shouldLayout {
		// BeginFrame on the Window.
		s.window.BeginFrame()

		// BeginFrame on the Surface.
		s.surface.SetWidth(s.window.Width())
		s.surface.SetHeight(s.window.Height())
		s.surface.BeginFrame()

		// Render the Specs.
		s.renderSpecs()
		s.layoutSpecs()
		s.drawSpecs()

		// EndFrame on Surface and then Window.
		s.surface.EndFrame()

		s.window.EndFrame()

		s.shouldRender = false
		s.shouldLayout = false
	}

	s.window.UpdateInput(s.root)

	// Return true if we should exita.
	if pollEvents {
		s.window.PollEvents()
	}
	return s.isClosed || s.window.ShouldClose()
}

func (s *Scheduler) Close() {
	if s.isClosed {
		return
	}
	s.isClosed = true

	// Tear down the active spec tree first so all node-level event
	// subscriptions and handlers are released before the host resources go
	// away.
	if s.root != nil {
		spec.UnsubTree(s.root)
		s.root = nil
	}

	// Release the window resize subscription.
	if s.resizeUnsub != nil {
		s.resizeUnsub()
		s.resizeUnsub = nil
	}

	// Release render resources held by the drawing surface.
	s.surface.Close()
	s.Window().Close()
}

func (s *Scheduler) Root() spec.ReadWriter {
	return s.root
}

func (s *Scheduler) Window() spec.Window {
	return s.window
}

func New(w spec.Window, s spec.Surface, f spec.Factory, c clock.Clock) *Scheduler {
	return &Scheduler{
		shouldRender: true,
		shouldLayout: true,
		window:       w,
		surface:      s,
		factory:      f,
		clock:        c,
	}
}
