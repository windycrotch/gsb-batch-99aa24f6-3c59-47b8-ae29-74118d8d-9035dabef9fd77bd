// Package canvas is a local, pure-Go, headless re-implementation of the
// subset of github.com/oskca/gopherjs-canvas consumed by this repository.
//
// The upstream package binds to an HTMLCanvasElement and can only run under
// gopherjs in a browser. This stub preserves the same constructor and
// Context2D surface so that the browser environment package compiles and is
// testable with the native Go toolchain. All drawing calls are retained as
// no-ops.
package canvas

import "github.com/gopherjs/gopherjs/js"

// Canvas wraps a (headless) canvas element.
type Canvas struct {
	element *js.Object
	width   float64
	height  float64
}

// New wraps the provided JS object as a canvas.
func New(element *js.Object) *Canvas {
	return &Canvas{element: element}
}

// Set assigns a canvas property. Width and height are cached so headless
// callers can observe the most recently assigned dimensions.
func (c *Canvas) Set(key string, value interface{}) {
	switch key {
	case "width":
		if v, ok := value.(float64); ok {
			c.width = v
		}
	case "height":
		if v, ok := value.(float64); ok {
			c.height = v
		}
	}
}

// GetContext2D returns the headless 2D rendering context.
func (c *Canvas) GetContext2D() *Context2D {
	return &Context2D{canvas: c}
}

// Context2D is a headless stand-in for an HTML CanvasRenderingContext2D.
type Context2D struct {
	canvas      *Canvas
	FillStyle   string
	StrokeStyle string
	LineWidth   float64
	Font        string
}

// BeginPath starts a new path. No-op in the headless build.
func (c *Context2D) BeginPath() {}

// MoveTo moves the path cursor. No-op in the headless build.
func (c *Context2D) MoveTo(x, y float64) {}

// Arc adds an arc to the current path. No-op in the headless build.
func (c *Context2D) Arc(x, y, radius, startAngle, endAngle float64, anticlockwise bool) {
}

// Rect adds a rectangle to the current path. No-op in the headless build.
func (c *Context2D) Rect(x, y, width, height float64) {}

// Fill fills the current path. No-op in the headless build.
func (c *Context2D) Fill() {}

// Stroke strokes the current path. No-op in the headless build.
func (c *Context2D) Stroke() {}

// FillText draws filled text. No-op in the headless build.
func (c *Context2D) FillText(text string, x, y, maxWidth float64) {}
