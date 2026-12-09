package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// runSmoke exercises the REAL CLI client (`expose tunnel`) against the REAL
// relay process and a real local HTTP backend, proving the shipped client
// works with the converged server over the unchanged handshake.
func runSmoke(bin string, rep *reporter) {
	rep.Section("smoke: real `expose tunnel` client -> relay -> local backend")
	before := rep.FailureCount()

	rp, err := startRelay(bin, "localhost", relayConfig{controlTimeout: "60s"})
	if err != nil {
		rep.Failf("start relay: %v", err)
		return
	}
	defer func() { _ = rp.Kill() }()

	backend, err := startEchoBackend()
	if err != nil {
		rep.Failf("start backend: %v", err)
		return
	}
	defer backend.close()

	const sub = "smoke-demo"

	logPath := filepath.Join(os.TempDir(), fmt.Sprintf("expose-tunnel-%d.log", time.Now().UnixNano()))
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		rep.Failf("open tunnel log: %v", err)
		return
	}
	defer logFile.Close()

	tunnelCmd := exec.Command(bin,
		"tunnel",
		"--provider", "selfhosted",
		"--server", rp.controlAddr(),
		"--subdomain", sub,
		"--port", itoa(backend.port()),
	)
	setNewProcessGroup(tunnelCmd)

	stdout, err := tunnelCmd.StdoutPipe()
	if err != nil {
		rep.Failf("tunnel stdout pipe: %v", err)
		return
	}
	stderr, err := tunnelCmd.StderrPipe()
	if err != nil {
		rep.Failf("tunnel stderr pipe: %v", err)
		return
	}
	if err := tunnelCmd.Start(); err != nil {
		rep.Failf("start tunnel client: %v", err)
		return
	}

	urlRe := regexp.MustCompile(`Public URL:\s*(\S+)`)
	urlCh := make(chan string, 1)
	scan := func(r io.Reader) {
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			line := sc.Text()
			_, _ = logFile.WriteString(line + "\n")
			if m := urlRe.FindStringSubmatch(line); len(m) == 2 {
				select {
				case urlCh <- m[1]:
				default:
				}
			}
		}
	}
	go scan(stdout)
	go scan(stderr)

	var publicURL string
	select {
	case publicURL = <-urlCh:
	case <-time.After(15 * time.Second):
		rep.Failf("tunnel client did not advertise a Public URL within 15s; log:\n%s", tailFile(logPath, 4000))
		_ = tunnelCmd.Process.Kill()
		return
	}
	rep.Check(strings.Contains(publicURL, sub+"."), "tunnel advertised public URL %q for %s", publicURL, sub)
	rep.Log("tunnel log: %s", logPath)

	// Give the client's data-connection pool a moment to park.
	time.Sleep(1500 * time.Millisecond)

	results := burstVisitors(rp, sub, "smoke", 10)
	ok := assertBurst(rep, "real-client smoke", results)
	rep.Check(ok == 10, "real expose tunnel client forwarded 10/10 requests to the local backend")

	// Gracefully stop the real client via the same signal path the CLI wires.
	sigErr := sendShutdownSignal(tunnelCmd)
	if sigErr != nil {
		rep.Check(false, "send shutdown signal to tunnel: %v", sigErr)
		_ = tunnelCmd.Process.Kill()
		return
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- tunnelCmd.Wait() }()
	select {
	case err := <-waitDone:
		rep.Check(err == nil, "real tunnel client exited cleanly after signal (wait err=%v)", err)
	case <-time.After(8 * time.Second):
		rep.Check(false, "real tunnel client did not exit within 8s of signal")
		_ = tunnelCmd.Process.Kill()
	}

	dumpLogOnFailure(rep, before, rp)
	if rep.FailureCount() > before {
		fmt.Printf("--- tunnel log (%s) ---\n%s\n--- end tunnel log ---\n", logPath, tailFile(logPath, 6000))
	}
}

func tailFile(path string, max int) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(no log: %v)", err)
	}
	if len(data) > max {
		data = data[len(data)-max:]
	}
	return string(data)
}
