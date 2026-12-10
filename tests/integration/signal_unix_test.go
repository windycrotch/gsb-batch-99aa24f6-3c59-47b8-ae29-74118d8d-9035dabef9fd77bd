//go:build integration && !windows
// +build integration,!windows

package integration

import "syscall"

// newProcessSysProcAttr is a no-op on Unix.
func newProcessSysProcAttr() *syscall.SysProcAttr {
	return nil
}

// signalTerminate sends SIGTERM, which core.Run handles for graceful shutdown.
func signalTerminate(pid int) error {
	return syscall.Kill(pid, syscall.SIGTERM)
}
