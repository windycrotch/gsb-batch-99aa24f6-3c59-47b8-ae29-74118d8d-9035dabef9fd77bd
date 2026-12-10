// Package gl is a local, pure-Go, headless re-implementation of the
// subset of github.com/go-gl/gl (OpenGL 2.1 bindings) consumed by this
// repository. Every call is a no-op so that the GLFW window package
// compiles and runs in offline environments without a GPU driver.
package gl

// Capability and bit constants referenced by the application. Values mirror
// the canonical OpenGL constants for readability, but no GL context is
// required because every entry point below is a no-op.
const (
	BLEND              = 0x0BE2
	CULL_FACE          = 0x0B44
	DEPTH_TEST         = 0x0B71
	SRC_ALPHA          = 0x0302
	ONE_MINUS_SRC_ALPHA = 0x0303

	COLOR_BUFFER_BIT   = 0x4000
	DEPTH_BUFFER_BIT   = 0x0100
	STENCIL_BUFFER_BIT = 0x0400
)

// Init stands in for gl.Init; it always succeeds in the headless build.
func Init() error {
	return nil
}

// ClearColor records nothing in the headless implementation.
func ClearColor(r, g, b, a float32) {}

// Clear is a no-op.
func Clear(mask uint32) {}

// Enable is a no-op.
func Enable(capability uint32) {}

// Disable is a no-op.
func Disable(capability uint32) {}

// BlendFunc is a no-op.
func BlendFunc(sfactor, dfactor uint32) {}

// Viewport is a no-op.
func Viewport(x, y int32, width, height int32) {}
