//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// buildExporter compiles the actual server binary once for the integration
// tests.  These tests exercise the real signal/shutdown entrypoint in
// main.go, which a plain httptest handler cannot reach.
func buildExporter(t testing.TB, mockDir string) string {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot resolve test source path")
	}

	root := filepath.Dir(thisFile)
	binary := filepath.Join(t.TempDir(), "exporter"+exeSuffix())

	cmd := exec.Command("go", "build", "-o", binary, ".")
	cmd.Dir = root

	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build exporter: %v: %s", err, out)
	}

	return binary
}

func exeSuffix() string {
	if runtime.GOOS == "windows" {
		return ".exe"
	}

	return ""
}

// freePort asks the OS for an unused TCP port.
func freePort(t testing.TB) int {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	defer listener.Close()

	return listener.Addr().(*net.TCPAddr).Port
}

// startExporter launches the real binary with the mock conntrack on PATH and
// returns a running command plus its base URL.
func startExporter(t *testing.T, mockDir string, extraArgs ...string) (*exec.Cmd, string) {
	t.Helper()

	port := freePort(t)
	binary := buildExporter(t, mockDir)

	args := append([]string{
		"-addr", "127.0.0.1:" + strconv.Itoa(port),
		"-timeout-gathering", "5s",
		"-timeout-shutdown", "2s",
		"-timeout-http", "10s",
	}, extraArgs...)

	cmd := exec.Command(binary, args...)
	cmd.Env = append(os.Environ(), "PATH="+mockDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start exporter: %v", err)
	}

	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	baseURL := "http://127.0.0.1:" + strconv.Itoa(port)
	waitForReady(t, baseURL)

	return cmd, baseURL
}

func waitForReady(t *testing.T, baseURL string) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	client := &http.Client{Timeout: time.Second}

	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/metrics")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()

			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("exporter did not become ready in time")
}

// TestGracefulShutdownWaitsForInFlightScrape sends SIGTERM while a scrape is
// in flight and asserts the process waits for it to finish rather than
// hard-closing the connection, then exits with the signal-based code.
func TestGracefulShutdownWaitsForInFlightScrape(t *testing.T) {
	if runtime.GOOS == "windows" {
		// SIGTERM semantics and os.Process.Signal are not portable to Windows;
		// the deployment target is Linux.
		t.Skip("signal-based graceful shutdown is a linux-only test")
	}

	mockDir := installMockOnPath(t)
	// Make the mock slow enough that a scrape is definitely in flight when the
	// signal arrives, but well within the 2s shutdown budget.
	t.Setenv("CONNTRACK_MOCK_SLEEP", "500ms")

	cmd, baseURL := startExporter(t, mockDir)

	client := &http.Client{Timeout: 10 * time.Second}

	// Start a scrape and wait until it is established.
	respDone := make(chan error, 1)
	go func() {
		resp, err := client.Get(baseURL + "/metrics")
		if err != nil {
			respDone <- err

			return
		}
		defer resp.Body.Close()

		_, err = io.Copy(io.Discard, resp.Body)
		respDone <- err
	}()

	// Give the request time to reach the handler and spawn the tool.
	time.Sleep(100 * time.Millisecond)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	// The in-flight scrape must complete successfully (connection not hard-cut).
	select {
	case err := <-respDone:
		if err != nil {
			t.Fatalf("in-flight scrape was interrupted by shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight scrape never completed after SIGTERM")
	}

	// The process should exit within the shutdown budget plus a small margin.
	waitErr := waitForExit(cmd, 4*time.Second)
	if waitErr != nil {
		t.Fatalf("process did not exit after graceful shutdown: %v", waitErr)
	}

	// Exit code convention: 128 + signal number (SIGTERM = 15 -> 143).
	code := cmd.ProcessState.ExitCode()
	if code != 128+int(syscall.SIGTERM) {
		t.Errorf("exit code = %d, want %d", code, 128+int(syscall.SIGTERM))
	}
}

// TestShutdownBudgetCancelsOverlongScrape makes a scrape outlast the shutdown
// budget and asserts the process still exits on time by canceling it, instead
// of waiting for the full HTTP timeout.
func TestShutdownBudgetCancelsOverlongScrape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signal-based graceful shutdown is a linux-only test")
	}

	mockDir := installMockOnPath(t)
	// The tool sleeps far longer than the 1s shutdown budget configured below.
	t.Setenv("CONNTRACK_MOCK_SLEEP", "30s")

	port := freePort(t)
	binary := buildExporter(t, mockDir)

	cmd := exec.Command(binary,
		"-addr", "127.0.0.1:"+strconv.Itoa(port),
		"-timeout-gathering", "60s",
		"-timeout-shutdown", "1s",
	)
	cmd.Env = append(os.Environ(), "PATH="+mockDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	baseURL := "http://127.0.0.1:" + strconv.Itoa(port)
	waitForReady(t, baseURL)

	client := &http.Client{Timeout: 60 * time.Second}

	go func() {
		resp, err := client.Get(baseURL + "/metrics")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	time.Sleep(100 * time.Millisecond)

	start := time.Now()

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	if err := waitForExit(cmd, 5*time.Second); err != nil {
		t.Fatalf("process did not exit within bound after budget: %v", err)
	}

	elapsed := time.Since(start)

	// It must leave well before the 30s tool sleep / 60s gather timeout and
	// close to the 1s shutdown budget (allowing scheduler margin).
	if elapsed > 4*time.Second {
		t.Errorf("exited after %v, expected roughly the 1s shutdown budget", elapsed)
	}

	t.Logf("overlong-scrape shutdown took %v, stderr:\n%s", elapsed, stderr.String())
}

// TestStopsAcceptingNewConnectionsAfterSIGTERM verifies that after the signal,
// a brand-new connection cannot start a fresh scrape while in-flight work is
// draining.
func TestStopsAcceptingNewConnectionsAfterSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signal-based graceful shutdown is a linux-only test")
	}

	mockDir := installMockOnPath(t)
	t.Setenv("CONNTRACK_MOCK_SLEEP", "500ms")

	cmd, baseURL := startExporter(t, mockDir)

	// Keep one scrape in flight so shutdown is in its draining phase.
	go func() {
		resp, err := http.Get(baseURL + "/metrics")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	time.Sleep(100 * time.Millisecond)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	// A new connection after SIGTERM should be refused or fail, not served.
	deadline := time.Now().Add(3 * time.Second)
	accepted := false

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/metrics", http.NoBody)

		resp, err := http.DefaultClient.Do(req)
		cancel()

		if err == nil {
			// The listener may accept a connection that was queued just before
			// shutdown; only count fully-served 200 responses as "accepted".
			if resp.StatusCode == http.StatusOK {
				accepted = true
			}

			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	if err := waitForExit(cmd, 4*time.Second); err != nil {
		t.Fatal(err)
	}

	if accepted {
		t.Error("server served a new scrape after SIGTERM; it should stop accepting new connections")
	}
}

// TestServesRealMetricsOverHTTP is a portable integration test that runs the
// actual compiled binary and verifies it serves a complete, well-formed scrape
// over a real TCP socket.  It gives non-Linux platforms genuine end-to-end
// coverage even though the signal-driven shutdown tests are Linux-only.
func TestServesRealMetricsOverHTTP(t *testing.T) {
	mockDir := installMockOnPath(t)

	cmd, baseURL := startExporter(t, mockDir)

	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Contains(body, []byte("# TYPE conntrack_stats_scrape_error counter")) {
		t.Error("response missing scrape_error metric header")
	}

	if !bytes.Contains(body, []byte(`conntrack_stats_count{netns=""} 434`)) {
		t.Error("response missing count metric")
	}

	// A second scrape must be byte-identical to the first for identical input.
	resp2, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}

	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if !bytes.Equal(body, body2) {
		t.Error("two scrapes of identical input produced different output")
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}

	_ = cmd.Wait()
}

func waitForExit(cmd *exec.Cmd, bound time.Duration) error {
	done := make(chan error, 1)

	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		return err
	case <-time.After(bound):
		return fmt.Errorf("timeout after %s", bound)
	}
}
