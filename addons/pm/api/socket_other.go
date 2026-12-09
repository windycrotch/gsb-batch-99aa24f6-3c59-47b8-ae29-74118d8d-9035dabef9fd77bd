//go:build !linux

package api

import (
	"net"
	"os"
	"strings"
)

// defaultTCPListenAddr is used on platforms where the pm daemon's native
// Unix-socket transport is not implemented. It is a loopback-only TCP
// endpoint suitable for local development and acceptance tests; tests that
// need an ephemeral port should pass their own net.Listener to
// server.NewHTTPWithListener.
const defaultTCPListenAddr = "127.0.0.1:27182"

// ListenAddr returns the daemon listen address on non-Linux platforms. The
// GDEV_PM_LISTEN environment variable may override it as either "host:port"
// or "tcp://host:port".
func ListenAddr() net.Addr {
	addr := os.Getenv("GDEV_PM_LISTEN")
	if addr == "" {
		addr = defaultTCPListenAddr
	}
	addr = strings.TrimPrefix(addr, "tcp://")
	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil || tcpAddr == nil {
		// Fall back to the compiled default rather than panicking so that
		// packages which only use the address type (e.g. client tests) load.
		tcpAddr, _ = net.ResolveTCPAddr("tcp", defaultTCPListenAddr)
	}
	return tcpAddr
}
