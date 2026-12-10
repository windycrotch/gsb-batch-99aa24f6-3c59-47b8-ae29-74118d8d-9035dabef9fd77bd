//go:build integration && windows
// +build integration,windows

package integration

import (
	"syscall"
)

// newProcessSysProcAttr places the child in its own process group so a
// generated console control event targets only the proxy, never the test
// runner.
func newProcessSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: 0x00000200} // CREATE_NEW_PROCESS_GROUP
}

// signalTerminate asks the proxy to shut down gracefully. On Windows there is
// no SIGTERM; a CTRL_BREAK_EVENT to the child's process group is delivered to
// the Go runtime as os.Interrupt, which core.Run listens for.
func signalTerminate(pid int) error {
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	proc := kernel32.NewProc("GenerateConsoleCtrlEvent")
	r1, _, err := proc.Call(1, uintptr(pid)) // CTRL_BREAK_EVENT = 1
	if r1 == 0 {
		return err
	}
	return nil
}
