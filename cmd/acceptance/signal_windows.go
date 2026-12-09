//go:build windows

package main

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// setNewProcessGroup puts the relay (and tunnel) child into its own process
// group so a CTRL_BREAK can be delivered to exactly that group without
// signalling the acceptance harness or its shell.
func setNewProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= 0x00000200 // CREATE_NEW_PROCESS_GROUP
}

// sendShutdownSignal delivers CTRL_BREAK_EVENT to the child's process group.
// The expose CLI registers os.Interrupt handling and performs graceful
// cancellation -> Server.Stop (listener close + connection cleanup).
func sendShutdownSignal(cmd *exec.Cmd) error {
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	proc := kernel32.NewProc("GenerateConsoleCtrlEvent")
	r1, _, callErr := proc.Call(1 /* CTRL_BREAK_EVENT */, uintptr(cmd.Process.Pid))
	if r1 == 0 {
		return fmt.Errorf("GenerateConsoleCtrlEvent failed: %w", callErr)
	}
	return nil
}

// processRSSKB reads the working-set size (resident memory) of pid via
// tasklist CSV output. Parsing digits from the memory field makes it robust
// to locale-specific thousands separators.
func processRSSKB(pid int) (int64, error) {
	out, err := exec.Command("tasklist", "/FI", "PID eq "+strconv.Itoa(pid), "/FO", "CSV", "/NH").Output()
	if err != nil {
		return 0, err
	}
	records, err := csv.NewReader(bytes.NewReader(out)).ReadAll()
	if err != nil || len(records) == 0 || len(records[0]) == 0 {
		return 0, fmt.Errorf("tasklist returned no row for pid %d: %q", pid, strings.TrimSpace(string(out)))
	}
	memField := records[0][len(records[0])-1]
	var digits strings.Builder
	for _, r := range memField {
		if r >= '0' && r <= '9' {
			digits.WriteRune(r)
		}
	}
	if digits.Len() == 0 {
		return 0, fmt.Errorf("could not parse memory field %q", memField)
	}
	return strconv.ParseInt(digits.String(), 10, 64)
}
