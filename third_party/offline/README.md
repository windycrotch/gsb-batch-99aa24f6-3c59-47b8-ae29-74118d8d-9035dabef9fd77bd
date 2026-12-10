# Offline, headless dependency replacements

This directory contains pure-Go, headless re-implementations of the native
third-party libraries the application depends on. They exist so the full
build and test suite — including the layout, rendering, input and lifecycle
code — runs with **no network access and no GPU/windowing library**.

## Why

The pinned upstream modules either bind to native shared libraries
(GLFW, OpenGL, NanoVG) or are not present in a restricted Go module cache
(`github.com/waybeams/assert`, the `oskca/gopherjs-*` DOM wrappers). They are
wired into the build through `replace` directives in the root `go.mod`, so no
application import path changes.

| Module path                    | Replacement here              | Purpose                                            |
| ------------------------------ | ----------------------------- | -------------------------------------------------- |
| `github.com/waybeams/assert`   | `assert/`                     | Offline test assertion helpers                     |
| `github.com/go-gl/gl/v2.1/gl`  | `gl/v2.1/gl/`                 | No-op OpenGL constants/entry points                |
| `github.com/go-gl/glfw/v3.3/…` | `glfw/`                       | Headless window/input types with testable callbacks |
| `github.com/shibukawa/nanovgo` | `nanovgo/`                    | Headless draw surface + `fontstashmini` font metrics |
| `github.com/oskca/gopherjs-…`  | `gopherjs-canvas/`, `gopherjs-dom/` | Native-Go stand-ins for browser DOM/canvas   |

## Font metrics

`nanovgo/fontstashmini` parses the real Roboto TrueType font shipped under
`third_party/fonts` using `golang.org/x/image/font/sfnt`. Glyph advances,
bounds and vertical metrics are therefore genuine font metrics computed in
pure Go, rather than values tied to a native rasterizer version. No glyph
rasterization occurs.

## Running offline

The `Makefile` exports `GOPROXY=off` and `GOSUMDB=off`, so `make test` and
`go test ./...` use only the local module cache plus these replacements.

If the default volume is low on disk, point the Go caches at another drive:

```sh
export GOCACHE=/path/with/space/gocache
export GOTMPDIR=/path/with/space/tmp
```
