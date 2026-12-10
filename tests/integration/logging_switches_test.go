//go:build integration
// +build integration

package integration

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

// TestBodyLoggingDisabledForwardsAllButOmitsBodyFields starts the proxy with
// both body-logging switches off and verifies the upstream and the client
// still receive the complete bytes while the structured log carries no body.
func TestBodyLoggingDisabledForwardsAllButOmitsBodyFields(t *testing.T) {
	bin := buildBinary(t)

	echo := &echoServer{}
	if err := echo.start(); err != nil {
		t.Fatalf("start echo backend: %v", err)
	}
	defer echo.stop()

	env := map[string]string{
		"LISTEN_PORT":       getFreePort(t),
		"TARGET_HOST_DSN":   fmt.Sprintf("http://127.0.0.1:%s", echo.port),
		"LOG_POST_BODY":     "false",
		"LOG_RESPONSE_BODY": "false",
		"METRICS_ENABLED":   "false",
		"READINESS_PATH":    "/echo",
	}
	proxy := startProxy(t, bin, env, nil, "")
	defer proxy.stop()

	proxyAddr := "127.0.0.1:" + proxy.port
	waitForTCP(t, proxyAddr, 3*time.Second)

	payload := bytes.Repeat([]byte("keep-me-"), 500) // 4000 bytes
	req, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/echo", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/octet-stream")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request through proxy: %v", err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("client got %d bytes, want %d identical bytes", len(got), len(payload))
	}

	logOutput := append(proxy.out.Bytes(), proxy.err.Bytes()...)
	// The request still gets a structured log line...
	if !bytes.Contains(logOutput, []byte(`"request":"/echo"`)) {
		t.Fatalf("expected a structured log entry for the request\n%s", logOutput)
	}
	// ...but both body fields must be empty.
	if !bytes.Contains(logOutput, []byte(`"post_body":""`)) {
		t.Fatalf("expected empty post_body when logging switch is off\n%s", logOutput)
	}
	if !bytes.Contains(logOutput, []byte(`"response_body":""`)) {
		t.Fatalf("expected empty response_body when logging switch is off\n%s", logOutput)
	}
	// The actual payload must not appear anywhere in the logs.
	if bytes.Contains(logOutput, payload) {
		t.Fatal("payload must not be logged when body logging is disabled")
	}
}

// TestExcludeRegexpOmitsOnlyMatchingBody verifies the exclude-post-body
// regular expression leaves the forwarded bytes intact while suppressing only
// the request-body log field.
func TestExcludeRegexpOmitsOnlyMatchingBody(t *testing.T) {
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
		"EXCLUDE_POST_BODY": "/hidden",
	}
	proxy := startProxy(t, bin, env, nil, "")
	defer proxy.stop()

	proxyAddr := "127.0.0.1:" + proxy.port
	waitForTCP(t, proxyAddr, 3*time.Second)

	secret := []byte(`{"secret":"do-not-log-me"}`)
	req, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/hidden", bytes.NewReader(secret))
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("request through proxy: %v", err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	if !bytes.Equal(got, secret) {
		t.Fatalf("client got %q, want full payload %q", got, secret)
	}

	logOutput := append(proxy.out.Bytes(), proxy.err.Bytes()...)
	// The request body field must be empty for the excluded path...
	if !bytes.Contains(logOutput, []byte(`"post_body":""`)) {
		t.Fatalf("expected empty post_body for excluded path\n%s", logOutput)
	}
	// ...and the secret may only appear inside response_body (forwarding is
	// untouched). It must never show up in a request-body field.
	if bytes.Contains(logOutput, []byte(`"post_body":"`+string(secret))) {
		t.Fatal("excluded request body leaked into the post_body log field")
	}
}
