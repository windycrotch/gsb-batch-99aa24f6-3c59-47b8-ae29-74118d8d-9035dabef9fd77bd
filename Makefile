# Build file for Waybeams workspace
#
# Offline support: the pinned upstream GLFW/OpenGL/NanoVG/GopherJS DOM
# dependencies bind to native libraries or are absent from a restricted
# module cache. API-compatible, pure-Go, headless re-implementations live
# under third_party/offline and are wired in via replace directives in
# go.mod, so `go build` and `go test` work with no network access.
#
# GOFLAGS below force module mode and disable the checksum database/proxy so
# the suite runs fully offline. Override GOCACHE/GOTMPDIR when the default
# volume is low on space.

GOFLAGS ?= -mod=mod
export GOFLAGS
export GOPROXY ?= off
export GOSUMDB ?= off

GOPATH="${HOME}/go:${CURDIR}"
GOPHERJS="${HOME}/go/bin/gopherjs"

dev-install:
	go mod download

clean:
	rm -rf bin/*

test:
	go test ./... | ./script/colorize

test-v:
	go test -v ./... | ./script/colorize

bench:
	go test ./... -bench=. | ./script/colorize


# Example Tasks
run: run-desktop

build: build-desktop build-js

run-desktop:
	go run ./examples/todo/cmd/desktop/main.go

build-desktop:
	go build -ldflags="-s -w" -o bin/desktop ./examples/todo/cmd/desktop/...

serve:
	${GOPHERJS} serve ./examples/todo/cmd/browser/main.go

run-js:
	${GOPHERJS} run ./examples/todo/cmd/browser/main.go

build-js:
	GO111MODULE=on GOPATH=${GOPATH} ${GOPHERJS} build -m -o bin/todo.min.js ./examples/todo/cmd/browser/main.go
	# gopherjs build -m -o bin/todo.min.js ./todo/cmd/browser/main.go
	rm -f bin/todo.min.gz
	gzip -c -8 bin/todo.min.js > bin/todo.min.gz
	ls -la bin/
