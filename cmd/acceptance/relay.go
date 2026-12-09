package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// resolveBinary returns the path to the relay binary, building it with
// `go build ./cmd/expose` when no explicit binary was supplied.
func resolveBinary(explicit, repoRoot string) (string, error) {
	if explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			return "", fmt.Errorf("binary %q not found: %w", explicit, err)
		}
		return explicit, nil
	}

	binName := "expose-accept"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	dir, err := os.MkdirTemp("", "expose-accept-build-")
	if err != nil {
		return "", err
	}
	binPath := filepath.Join(dir, binName)

	build := exec.Command("go", "build", "-o", binPath, "./cmd/expose")
	build.Dir = repoRoot
	build.Env = os.Environ()
	var out strings.Builder
	build.Stdout = &out
	build.Stderr = &out
	if err := build.Run(); err != nil {
		return "", fmt.Errorf("go build ./cmd/expose failed: %w\n%s", err, out.String())
	}
	return binPath, nil
}

// freePort asks the OS for a free TCP port and releases it immediately.
func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

// relayProcess is a running real `expose server` subprocess.
type relayProcess struct {
	cmd         *exec.Cmd
	logFile     *os.File
	logPath     string
	pid         int
	controlPort int
	publicPort  int
}

type relayConfig struct {
	controlTimeout string // e.g. "1s"; empty uses the binary default (60s)
	token          string
	extraArgs      []string
}

// startRelay launches the relay binary on random loopback ports and waits
// until both listeners accept TCP connections.
func startRelay(binary, domain string, cfg relayConfig) (*relayProcess, error) {
	ctrlPort, err := freePort()
	if err != nil {
		return nil, err
	}
	pubPort, err := freePort()
	if err != nil {
		return nil, err
	}

	logDir := filepath.Join(os.TempDir(), "expose-accept-logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return nil, err
	}
	logPath := filepath.Join(logDir, fmt.Sprintf("relay-%d-%d.log", time.Now().UnixNano(), pubPort))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}

	args := []string{
		"server",
		"--domain", domain,
		"--control-port", strconv.Itoa(ctrlPort),
		"--public-port", strconv.Itoa(pubPort),
	}
	if cfg.controlTimeout != "" && !omitControlTimeoutFlag {
		args = append(args, "--control-timeout", cfg.controlTimeout)
	}
	if cfg.token != "" {
		args = append(args, "--token", cfg.token)
	}
	args = append(args, cfg.extraArgs...)

	cmd := exec.Command(binary, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	setNewProcessGroup(cmd)

	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start relay: %w", err)
	}

	rp := &relayProcess{
		cmd:         cmd,
		logFile:     logFile,
		logPath:     logPath,
		pid:         cmd.Process.Pid,
		controlPort: ctrlPort,
		publicPort:  pubPort,
	}

	if err := rp.waitReady(15 * time.Second); err != nil {
		rp.dumpLog(os.Stderr, 4000)
		_ = rp.Kill()
		return nil, err
	}
	return rp, nil
}

func (rp *relayProcess) controlAddr() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(rp.controlPort))
}

func (rp *relayProcess) waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if portDialable(rp.controlPort) && portDialable(rp.publicPort) {
			// Give the accept loops a moment to be fully scheduled.
			time.Sleep(50 * time.Millisecond)
			return nil
		}
		if rp.cmd.ProcessState != nil {
			return fmt.Errorf("relay exited early; log:\n%s", rp.tailLog(4000))
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("relay not ready within %s", timeout)
}

func portDialable(port int) bool {
	c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 200*time.Millisecond)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// signalGraceful asks the relay to shut down through its signal handler and
// waits for exit. Returns nil when the process exited cleanly.
func (rp *relayProcess) signalGraceful(timeout time.Duration) error {
	if err := sendShutdownSignal(rp.cmd); err != nil {
		return fmt.Errorf("send shutdown signal: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- rp.cmd.Wait() }()
	select {
	case err := <-done:
		_ = rp.logFile.Close()
		return err
	case <-time.After(timeout):
		_ = rp.Kill()
		return fmt.Errorf("relay did not exit within %s after signal", timeout)
	}
}

// Kill force-terminates the relay (used for cleanup of non-shutdown modes).
func (rp *relayProcess) Kill() error {
	if rp.cmd.Process == nil {
		return nil
	}
	err := rp.cmd.Process.Kill()
	_ = rp.cmd.Wait()
	_ = rp.logFile.Close()
	return err
}

func (rp *relayProcess) tailLog(max int) string {
	data, err := os.ReadFile(rp.logPath)
	if err != nil {
		return fmt.Sprintf("(no log: %v)", err)
	}
	if len(data) > max {
		data = data[len(data)-max:]
	}
	return string(data)
}

func (rp *relayProcess) dumpLog(w io.Writer, max int) {
	fmt.Fprintf(w, "--- relay log (%s) ---\n%s\n--- end log ---\n", rp.logPath, rp.tailLog(max))
}

// residentRSSKB returns the process resident set size in kibibytes.
func (rp *relayProcess) residentRSSKB() (int64, error) {
	return processRSSKB(rp.pid)
}

// sampleRSSKB takes n samples spaced by gap and returns the maximum observed
// resident set size (working set), which is the conservative memory metric.
func (rp *relayProcess) sampleRSSKB(n int, gap time.Duration) int64 {
	var max int64
	for i := 0; i < n; i++ {
		if kb, err := rp.residentRSSKB(); err == nil && kb > max {
			max = kb
		}
		time.Sleep(gap)
	}
	return max
}
