//go:build !windows

package main

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// setNewProcessGroup places the child in a new process group so signals can
// be targeted at it.
func setNewProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// sendShutdownSignal sends SIGTERM, which the expose CLI handles via its
// signal.Notify context.
func sendShutdownSignal(cmd *exec.Cmd) error {
	return cmd.Process.Signal(syscall.SIGTERM)
}

// processRSSKB reads resident set size in kibibytes from `ps -o rss=`.
func processRSSKB(pid int) (int64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return 0, fmt.Errorf("ps returned no RSS for pid %d", pid)
	}
	return strconv.ParseInt(fields[0], 10, 64)
}
