// Package nanovgo is a local, pure-Go, headless re-implementation of the
// subset of github.com/shibukawa/nanovgo consumed by this repository.
//
// The upstream package wraps a native NanoVG/NanoVGO rendering library and
// requires an OpenGL context at runtime. This stub preserves the exact
// signatures used by the application so that pkg/env/nano compiles and is
// testable in offline, headless environments. Drawing calls are recorded
// only as no-ops; text measurement is delegated to the in-tree
// fontstashmini stub, which provides deterministic metrics.
package nanovgo

// CreateFlags selects context creation behavior. Values are distinct bit
// flags so combinations round-trip through bitwise OR.
type CreateFlags int

const (
	// AntiAlias requests anti-aliased rendering.
	AntiAlias CreateFlags = 1 << iota
	// StencilStrokes requests stencil-buffered stroke rendering.
	StencilStrokes
	// Debug requests additional diagnostics.
	Debug
)

// Direction selects arc winding.
type Direction int

const (
	// CounterClockwise winds an arc counter-clockwise.
	CounterClockwise Direction = 1
	// Clockwise winds an arc clockwise.
	Clockwise Direction = 2
)

// Color is a normalized RGBA color with components in the range [0, 1].
type Color struct {
	R, G, B, A float32
}

// Context is a headless stand-in for a NanoVG context. It retains the
// configured fonts and current draw state but performs no rendering.
type Context struct {
	flags     CreateFlags
	fonts     map[string]string
	fontFace  string
	fontSize  float32
	closed    bool
}

// NewContext returns a headless context for the provided flags.
func NewContext(flags CreateFlags) (*Context, error) {
	return &Context{flags: flags, fonts: map[string]string{}}, nil
}

// Delete releases the headless context.
func (c *Context) Delete() {
	c.closed = true
}

// BeginFrame starts a rendering frame. No-op in the headless build.
func (c *Context) BeginFrame(width, height int, pixelRatio float32) {}

// EndFrame ends a rendering frame. No-op in the headless build.
func (c *Context) EndFrame() {}

// CreateFont registers a font by name and source path. Missing files are
// accepted in the headless build so tests need not ship font binaries.
func (c *Context) CreateFont(name, path string) int {
	if c.fonts == nil {
		c.fonts = map[string]string{}
	}
	c.fonts[name] = path
	return len(c.fonts) - 1
}

// SetFontFace selects the active font face.
func (c *Context) SetFontFace(face string) {
	c.fontFace = face
}

// SetFontSize selects the active font size.
func (c *Context) SetFontSize(size float32) {
	c.fontSize = size
}

// SetFillColor sets the active fill color. No-op in the headless build.
func (c *Context) SetFillColor(color Color) {}

// SetStrokeColor sets the active stroke color. No-op in the headless build.
func (c *Context) SetStrokeColor(color Color) {}

// SetStrokeWidth sets the active stroke width. No-op in the headless build.
func (c *Context) SetStrokeWidth(width float32) {}

// BeginPath begins a new draw path. No-op in the headless build.
func (c *Context) BeginPath() {}

// MoveTo moves the path cursor. No-op in the headless build.
func (c *Context) MoveTo(x, y float32) {}

// Arc adds an arc to the current path. No-op in the headless build.
func (c *Context) Arc(x, y, radius, angle1, angle2 float32, direction Direction) {}

// Rect adds a rectangle to the current path. No-op in the headless build.
func (c *Context) Rect(x, y, width, height float32) {}

// RoundedRect adds a rounded rectangle to the current path. No-op.
func (c *Context) RoundedRect(x, y, width, height, radius float32) {}

// Fill fills the current path. No-op in the headless build.
func (c *Context) Fill() {}

// Stroke strokes the current path. No-op in the headless build.
func (c *Context) Stroke() {}

// Text draws a text string. No-op in the headless build.
func (c *Context) Text(x, y float32, text string) {}

// DebugDumpPathCache is retained for signature parity. No-op here.
func (c *Context) DebugDumpPathCache() {}
