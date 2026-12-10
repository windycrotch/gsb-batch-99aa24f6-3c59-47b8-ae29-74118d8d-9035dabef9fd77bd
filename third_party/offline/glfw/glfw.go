// Package glfw is a local, pure-Go, headless re-implementation of the
// subset of github.com/go-gl/glfw/v3.3/glfw consumed by this repository.
//
// The upstream package binds to a native GLFW shared library and therefore
// cannot be compiled or exercised in offline, headless CI environments. This
// stub preserves the exact type and function signatures the code depends on
// so that packages compile unchanged and input/window logic can be driven
// deterministically from tests. No real windowing resources are allocated.
package glfw

// Hint identifies a window creation hint.
type Hint int

// Window and context hints referenced by the application.
const (
	Focused               Hint = 0x00020001
	Resizable             Hint = 0x00020003
	Visible               Hint = 0x00020004
	Floating              Hint = 0x00020007
	DoubleBuffer          Hint = 0x00021010
	ContextVersionMajor   Hint = 0x00022002
	ContextVersionMinor   Hint = 0x00022003
	OpenGLProfile         Hint = 0x00022008
	OpenGLForwardCompatible Hint = 0x00022006
)

// OpenGl profile and boolean hint values.
const (
	OpenGLCoreProfile = 0x00032001
	True              = 1
)

// Action represents a key or button action (press, release, repeat).
type Action int

const (
	Release Action = 0
	Press   Action = 1
	Repeat  Action = 2
)

// Key identifies a keyboard key.
type Key int

// KeyEnter is the only key the application branches on.
const KeyEnter Key = 257

// MouseButton identifies a mouse button.
type MouseButton int

// MouseButton1 is the primary (left) mouse button.
const MouseButton1 MouseButton = 0

// ModifierKey is a bitmask of modifier keys held during an input event.
type ModifierKey int

// StandardCursor identifies a system cursor shape.
type StandardCursor int

const (
	ArrowCursor StandardCursor = iota
	IBeamCursor
	HandCursor
)

// FramebufferSizeCallback mirrors the native GLFW framebuffer callback.
type FramebufferSizeCallback func(w *Window, width int, height int)

// KeyCallback mirrors the native GLFW key callback.
type KeyCallback func(w *Window, key Key, scancode int, action Action, mods ModifierKey)

// CharCallback mirrors the native GLFW character callback.
type CharCallback func(w *Window, r rune)

// MouseButtonCallback mirrors the native GLFW mouse button callback.
type MouseButtonCallback func(w *Window, button MouseButton, action Action, mod ModifierKey)

// Window is a headless stand-in for a native GLFW window. Dimensions and
// registered callbacks are retained so tests can drive resize and input
// events without any platform windowing support.
type Window struct {
	width          int
	height         int
	title          string
	shouldClose    bool
	framebufferCb  FramebufferSizeCallback
	keyCb          KeyCallback
	charCb         CharCallback
	mouseCb        MouseButtonCallback
	cursorX        float64
	cursorY        float64
}

// CreateWindow records the requested geometry and returns a headless window.
func CreateWindow(width, height int, title string, monitor, share *Window) (*Window, error) {
	return &Window{width: width, height: height, title: title}, nil
}

// MakeContextCurrent is a no-op in the headless implementation.
func (w *Window) MakeContextCurrent() {}

// SwapBuffers is a no-op in the headless implementation.
func (w *Window) SwapBuffers() {}

// Destroy releases the headless window and marks it for closure.
func (w *Window) Destroy() {
	w.shouldClose = true
}

// ShouldClose reports whether Destroy (or SetShouldClose) was called.
func (w *Window) ShouldClose() bool {
	return w.shouldClose
}

// SetShouldClose toggles the close flag.
func (w *Window) SetShouldClose(value bool) {
	w.shouldClose = value
}

// GetSize returns the configured window size.
func (w *Window) GetSize() (int, int) {
	return w.width, w.height
}

// GetFramebufferSize returns the framebuffer size, which in the headless
// implementation matches the window size.
func (w *Window) GetFramebufferSize() (int, int) {
	return w.width, w.height
}

// SetSize updates the stored geometry and invokes any resize callback.
func (w *Window) SetSize(width, height int) {
	w.width, w.height = width, height
	if w.framebufferCb != nil {
		w.framebufferCb(w, width, height)
	}
}

// GetCursorPos returns the simulated cursor position.
func (w *Window) GetCursorPos() (float64, float64) {
	return w.cursorX, w.cursorY
}

// SetCursorPos sets the simulated cursor position.
func (w *Window) SetCursorPos(x, y float64) {
	w.cursorX, w.cursorY = x, y
}

// SetCursor is a no-op; the argument is retained only for signature parity.
func (w *Window) SetCursor(cursor *Cursor) {
	// no-op: headless environments have no system cursor.
}

// SetFramebufferSizeCallback stores the callback for later simulation.
func (w *Window) SetFramebufferSizeCallback(cb FramebufferSizeCallback) {
	w.framebufferCb = cb
}

// SetKeyCallback stores the key callback.
func (w *Window) SetKeyCallback(cb KeyCallback) {
	w.keyCb = cb
}

// SetCharCallback stores the character callback.
func (w *Window) SetCharCallback(cb CharCallback) {
	w.charCb = cb
}

// SetMouseButtonCallback stores the mouse button callback.
func (w *Window) SetMouseButtonCallback(cb MouseButtonCallback) {
	w.mouseCb = cb
}

// EmitKey invokes the registered key callback; used by headless tests.
func (w *Window) EmitKey(key Key, scancode int, action Action, mods ModifierKey) {
	if w.keyCb != nil {
		w.keyCb(w, key, scancode, action, mods)
	}
}

// EmitChar invokes the registered character callback.
func (w *Window) EmitChar(r rune) {
	if w.charCb != nil {
		w.charCb(w, r)
	}
}

// EmitMouseButton invokes the registered mouse button callback.
func (w *Window) EmitMouseButton(button MouseButton, action Action, mod ModifierKey) {
	if w.mouseCb != nil {
		w.mouseCb(w, button, action, mod)
	}
}

// Cursor represents a system cursor. Only the identity is retained.
type Cursor struct {
	Shape StandardCursor
}

// CreateStandardCursor returns a cursor descriptor for the given shape.
func CreateStandardCursor(shape StandardCursor) *Cursor {
	return &Cursor{Shape: shape}
}

// Init is a no-op in the headless implementation.
func Init() error {
	return nil
}

// Terminate is a no-op in the headless implementation.
func Terminate() {}

// PollEvents is a no-op in the headless implementation.
func PollEvents() {}

// WindowHint is a no-op in the headless implementation.
func WindowHint(hint Hint, value int) {}

// SwapInterval is a no-op in the headless implementation.
func SwapInterval(interval int) {}
