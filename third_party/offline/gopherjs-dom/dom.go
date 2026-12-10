// Package dom is a local, pure-Go, headless re-implementation of the subset
// of github.com/oskca/gopherjs-dom consumed by this repository.
//
// The upstream package wraps browser DOM objects and only runs under
// gopherjs. This stub preserves the window wrapper and event-listener
// registration surface so the browser environment compiles and is testable
// with the native Go toolchain.
package dom

import "github.com/gopherjs/gopherjs/js"

// Event is a headless stand-in for a DOM event.
type Event struct {
	object *js.Object
}

// EventHandler is invoked when a registered event fires.
type EventHandler func(event *Event)

// Win wraps a browser window object and retains any listeners registered
// against it.
type Win struct {
	object    *js.Object
	listeners map[string][]EventHandler
}

// WrapWindow wraps the provided JS window object.
func WrapWindow(object *js.Object) *Win {
	return &Win{object: object, listeners: map[string][]EventHandler{}}
}

// AddEventListener registers a handler for the named DOM event. The
// headless implementation retains the handler so tests can invoke it
// deterministically through Emit.
func (w *Win) AddEventListener(name string, handler EventHandler, useCapture bool) {
	w.listeners[name] = append(w.listeners[name], handler)
}

// Emit dispatches an event to every handler registered for name. It is a
// test helper with no upstream equivalent.
func (w *Win) Emit(name string, event *Event) {
	for _, handler := range w.listeners[name] {
		handler(event)
	}
}

// NewEvent creates a headless event wrapping the provided JS object.
func NewEvent(object *js.Object) *Event {
	return &Event{object: object}
}
