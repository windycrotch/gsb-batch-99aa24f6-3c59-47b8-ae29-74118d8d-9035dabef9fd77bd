module github.com/waybeams/waybeams

go 1.14

require (
	github.com/benbjohnson/clock v1.3.5
	github.com/go-gl/gl v0.0.0-20260331235117-4566fea9a276
	github.com/go-gl/glfw/v3.3/glfw v0.0.0-20200420212212-258d9bec320e
	github.com/gopherjs/gopherjs v0.0.0-20181017120253-0766667cb4d1
	github.com/oskca/gopherjs-canvas v0.0.0-20180117053031-a5c176020cfd
	github.com/oskca/gopherjs-dom v0.0.0-20170212055251-32ec7beb35cf
	github.com/shibukawa/nanovgo v0.0.0-20160822101109-9141d09b3652
	github.com/waybeams/assert v0.0.0-20181231000649-69532e74c4f3
	golang.org/x/image v0.14.0
)

// Offline replacements. The pinned upstream versions bind to native
// libraries or are absent from the local module cache. The directories
// below provide API-compatible, pure-Go, headless implementations so that
// the full build and test suite runs without network access.
replace (
	github.com/go-gl/gl => ./third_party/offline/gl
	github.com/go-gl/glfw/v3.3/glfw => ./third_party/offline/glfw
	github.com/oskca/gopherjs-canvas => ./third_party/offline/gopherjs-canvas
	github.com/oskca/gopherjs-dom => ./third_party/offline/gopherjs-dom
	github.com/shibukawa/nanovgo => ./third_party/offline/nanovgo
	github.com/waybeams/assert => ./third_party/offline/assert
)
