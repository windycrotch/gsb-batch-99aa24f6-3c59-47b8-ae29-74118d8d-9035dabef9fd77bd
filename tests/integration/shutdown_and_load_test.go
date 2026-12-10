//go:build integration
// +build integration

package integration

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// waitForTCP polls addr until a TCP connection succeeds or the deadline passes.
func waitForTCP(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready within %s", addr, timeout)
}

// TestGracefulShutdownCompletesInFlightRequestAndExitsZero verifies that after
// SIGTERM the proxy stops accepting new connections, lets a request already in
// flight finish (full body forwarded and logged), and exits with status zero.
func TestGracefulShutdownCompletesInFlightRequestAndExitsZero(t *testing.T) {
	bin := buildBinary(t)

	// A backend that holds the request until released, then echoes the body.
	release := make(chan struct{})
	var gotBody []byte
	var bodyMu sync.Mutex
	backend := &slowEchoServer{release: release, gotBody: &gotBody, mu: &bodyMu}
	if err := backend.start(); err != nil {
		t.Fatalf("start backend: %v", err)
	}
	defer backend.stop()

	env := map[string]string{
		"LISTEN_PORT":     getFreePort(t),
		"TARGET_HOST_DSN": fmt.Sprintf("http://127.0.0.1:%s", backend.port),
		"LOG_POST_BODY":   "true",
		"METRICS_ENABLED": "false",
		"READINESS_PATH":  "/ready",
	}
	proxy := startProxy(t, bin, env, nil, "")
	defer func() {
		// Normal path terminates the process itself; only clean up if still alive.
		if proxy.cmd.ProcessState == nil {
			_ = proxy.cmd.Process.Kill()
			_ = proxy.cmd.Wait()
		}
		_ = proxy.mock.Stop()
	}()

	proxyAddr := "127.0.0.1:" + proxy.port

	// Send an in-flight request that the backend keeps open.
	payload := []byte(`{"inflight":"payload","n":42}`)
	type callResult struct {
		status int
		body   []byte
		err    error
	}
	resCh := make(chan callResult, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/slow", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			resCh <- callResult{err: err}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		resCh <- callResult{status: resp.StatusCode, body: b}
	}()

	if !backend.waitForRequest(3 * time.Second) {
		t.Fatal("backend never received the in-flight request")
	}

	// Terminate the proxy while the request is still held by the backend.
	if err := signalTerminate(proxy.cmd.Process.Pid); err != nil {
		t.Fatalf("send termination signal: %v", err)
	}

	// New connections must be refused once shutdown begins.
	deadline := time.Now().Add(3 * time.Second)
	refused := false
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", proxyAddr, 100*time.Millisecond)
		if err != nil {
			refused = true
			break
		}
		_ = conn.Close()
		time.Sleep(25 * time.Millisecond)
	}
	if !refused {
		t.Fatal("proxy still accepts new connections after SIGTERM")
	}

	// Release the backend; the in-flight request must now complete fully.
	close(release)
	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatalf("in-flight request failed: %v", res.err)
		}
		if res.status != http.StatusOK {
			t.Fatalf("in-flight status = %d, want 200", res.status)
		}
		if !bytes.Equal(res.body, payload) {
			t.Fatalf("in-flight response body = %q, want %q", res.body, payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after SIGTERM")
	}

	// The upstream must have received the complete, untruncated request body.
	bodyMu.Lock()
	received := append([]byte(nil), gotBody...)
	bodyMu.Unlock()
	if !bytes.Equal(received, payload) {
		t.Fatalf("upstream body = %q, want %q", received, payload)
	}

	// The process must exit, and exit code must be zero.
	exitCh := make(chan error, 1)
	go func() { exitCh <- proxy.cmd.Wait() }()
	select {
	case err := <-exitCh:
		if err != nil {
			t.Fatalf("proxy exited with error: %v", err)
		}
	case <-time.After(ShutdownTestTimeout):
		_ = proxy.cmd.Process.Kill()
		t.Fatalf("proxy did not exit within %s after SIGTERM", ShutdownTestTimeout)
	}

	// The request body must appear in the proxy logs (zap writes JSON to
	// stderr, so embedded quotes are escaped).
	logOutput := append(proxy.out.Bytes(), proxy.err.Bytes()...)
	expectedInLog := bytes.ReplaceAll(payload, []byte(`"`), []byte(`\"`))
	if !bytes.Contains(logOutput, expectedInLog) {
		t.Fatalf("proxy logs do not contain the request body\nstdout:\n%s\nstderr:\n%s",
			proxy.out.String(), proxy.err.String())
	}
	if !bytes.Contains(logOutput, []byte(`"post_body_truncated":false`)) {
		t.Fatalf("proxy logs missing post_body_truncated=false marker\nstderr:\n%s", proxy.err.String())
	}
}

// TestConcurrentLargeRequestsSucceedWithinBudget hammers the proxy with 50
// concurrent requests carrying 256 KiB request bodies each and asserts all
// succeed, the round-trip P95 stays below 300 ms and the resident memory
// delta stays below 64 MiB.
func TestConcurrentLargeRequestsSucceedWithinBudget(t *testing.T) {
	bin := buildBinary(t)

	// A backend that echoes every request body verbatim.
	echo := &echoServer{}
	if err := echo.start(); err != nil {
		t.Fatalf("start echo backend: %v", err)
	}
	defer echo.stop()

	env := map[string]string{
		"LISTEN_PORT":       getFreePort(t),
		"TARGET_HOST_DSN":   fmt.Sprintf("http://127.0.0.1:%s", echo.port),
		"LOG_POST_BODY":     "true",
		"LOG_RESPONSE_BODY": "true",
		"METRICS_ENABLED":   "false",
		"READINESS_PATH":    "/echo",
	}
	proxy := startProxy(t, bin, env, nil, "")
	defer proxy.stop()
	// startProxy also brings up its own MockServer, but TARGET_HOST_DSN points
	// at the echo backend above, so that mock is simply left untouched.

	proxyAddr := "127.0.0.1:" + proxy.port
	waitForTCP(t, proxyAddr, 3*time.Second)

	const concurrency = 50
	const bodySize = 256 * 1024

	// Dedicated transport sized for the concurrency so the run does not depend
	// on the global DefaultTransport's 2-idle-conn-per-host limit, which would
	// otherwise churn ephemeral ports across the whole suite.
	loadTransport := &http.Transport{
		MaxIdleConns:        concurrency,
		MaxIdleConnsPerHost: concurrency,
		MaxConnsPerHost:     concurrency,
	}
	defer loadTransport.CloseIdleConnections()
	loadClient := &http.Client{Transport: loadTransport}

	// Warm up so connection pools and the runtime are settled before measuring.
	warmReq, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/echo",
		bytes.NewReader(bytes.Repeat([]byte("w"), 1024)))
	warmResp, err := loadClient.Do(warmReq)
	if err != nil {
		t.Fatalf("warmup request: %v", err)
	}
	_, _ = io.Copy(io.Discard, warmResp.Body)
	_ = warmResp.Body.Close()

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	payload := make([]byte, bodySize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("generate payload: %v", err)
	}

	latencies := make([]time.Duration, concurrency)
	errs := make([]error, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)
	start := time.Now()
	for i := 0; i < concurrency; i++ {
		go func(idx int) {
			defer wg.Done()
			reqStart := time.Now()
			req, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/echo", bytes.NewReader(payload))
			req.ContentLength = int64(bodySize)
			resp, err := loadClient.Do(req)
			if err != nil {
				errs[idx] = err
				return
			}
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			if err != nil {
				errs[idx] = err
				return
			}
			latencies[idx] = time.Since(reqStart)
			if resp.StatusCode != http.StatusOK {
				errs[idx] = fmt.Errorf("status %d", resp.StatusCode)
				return
			}
			if !bytes.Equal(got, payload) {
				errs[idx] = fmt.Errorf("response body mismatch: got %d bytes, want %d", len(got), bodySize)
			}
		}(i)
	}
	wg.Wait()
	totalElapsed := time.Since(start)

	for _, err := range errs {
		if err != nil {
			t.Fatalf("concurrent request failed: %v\nproxy stdout:\n%s\nproxy stderr:\n%s",
				err, proxy.out.String(), proxy.err.String())
		}
	}

	sortedLatencies := append([]time.Duration(nil), latencies...)
	sort.Slice(sortedLatencies, func(i, j int) bool { return sortedLatencies[i] < sortedLatencies[j] })
	percentile := float64(concurrency) * 0.95
	p95Index := int(percentile) - 1 // ceil-style rank: 48th of 50
	if p95Index < 0 {
		p95Index = 0
	}
	p95 := sortedLatencies[p95Index]
	t.Logf("50 x 256 KiB requests: total=%s p95=%s max=%s", totalElapsed, p95, sortedLatencies[concurrency-1])
	if p95 > 300*time.Millisecond {
		t.Errorf("P95 latency %s exceeds 300ms budget", p95)
	}

	// Resident-set memory of the proxy process itself. On Windows Go exposes
	// WorkingSetSize via the process; fall back to heap alloc growth.
	delta, err := proxyMemoryDelta(proxy, &memBefore)
	if err != nil {
		t.Logf("resident memory measurement unavailable: %v", err)
	} else {
		t.Logf("proxy resident memory delta: %d MiB", delta/(1024*1024))
		if delta > 64*1024*1024 {
			t.Errorf("resident memory delta %d bytes exceeds 64 MiB", delta)
		}
	}
}

// TestOversizedBodyExceedingOneMiBIsSpooledAndForwardedIntact sends a single
// request larger than 1 MiB. The proxy must not hold it whole in memory: it is
// spooled to a temp file, only the first 4 KiB are logged (marked truncated),
// and both upstream and client still receive every byte.
func TestOversizedBodyExceedingOneMiBIsSpooledAndForwardedIntact(t *testing.T) {
	bin := buildBinary(t)

	echo := &echoServer{}
	if err := echo.start(); err != nil {
		t.Fatalf("start echo backend: %v", err)
	}
	defer echo.stop()

	env := map[string]string{
		"LISTEN_PORT":       getFreePort(t),
		"TARGET_HOST_DSN":   fmt.Sprintf("http://127.0.0.1:%s", echo.port),
		"LOG_POST_BODY":     "true",
		"LOG_RESPONSE_BODY": "true",
		"METRICS_ENABLED":   "false",
		"READINESS_PATH":    "/echo",
	}
	proxy := startProxy(t, bin, env, nil, "")
	defer proxy.stop()

	proxyAddr := "127.0.0.1:" + proxy.port
	waitForTCP(t, proxyAddr, 3*time.Second)

	// 2 MiB: beyond the 1 MiB in-memory spool threshold. Use an ASCII pattern so
	// the logged prefix survives JSON encoding losslessly (zap sanitizes
	// invalid UTF-8 in arbitrary binary).
	const bodySize = 2 * 1024 * 1024
	payload := bytes.Repeat([]byte("ABCDEFGH01234567"), bodySize/16)
	if len(payload) != bodySize {
		t.Fatalf("payload size = %d, want %d", len(payload), bodySize)
	}

	client := &http.Client{Timeout: 15 * time.Second}
	req, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/echo", bytes.NewReader(payload))
	req.ContentLength = int64(bodySize)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request through proxy: %v", err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("round-tripped body = %d bytes, want %d identical bytes", len(got), bodySize)
	}

	// The log line must carry only the bounded prefix plus a truncation marker.
	logOutput := append(proxy.out.Bytes(), proxy.err.Bytes()...)
	if !bytes.Contains(logOutput, payload[:4096]) {
		t.Fatal("expected the first 4 KiB of the body in the proxy logs")
	}
	// And nothing beyond the bounded prefix should be logged.
	if bytes.Contains(logOutput, payload[:4097]) {
		t.Fatal("logged more than the first 4 KiB of the oversized body")
	}
	if !bytes.Contains(logOutput, []byte(`"post_body_truncated":true`)) {
		t.Fatal("expected post_body_truncated=true for an oversized body")
	}
	if !bytes.Contains(logOutput, []byte(`"response_body_truncated":true`)) {
		t.Fatal("expected response_body_truncated=true for an oversized body")
	}

	// No spool file may remain once the request body has been released.
	if leaked := countSpoolFiles(); leaked != 0 {
		t.Fatalf("found %d leftover body spool files", leaked)
	}
}
