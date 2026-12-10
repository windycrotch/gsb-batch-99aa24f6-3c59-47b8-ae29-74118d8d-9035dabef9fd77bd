package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"testing"

	"github.com/restinthemiddle/restinthemiddle/pkg/core/bodycapture"
	config "github.com/restinthemiddle/restinthemiddle/pkg/core/config"
	"github.com/restinthemiddle/restinthemiddle/pkg/core/transport"
)

// newEndToEndServer wires a target backend, a fully configured proxy.Server
// and the given ModifyResponse hook (the same hook core.Run installs).
func newEndToEndServer(t *testing.T, cfg *config.TranslatedConfig, modify func(*http.Response) error) (*proxyFixture, func()) {
	t.Helper()

	var upstreamBody []byte
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamBody, _ = io.ReadAll(r.Body)
		_ = r.Body.Close()

		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(upstreamBody) // echo the request body back
	}))

	backendURL, _ := url.Parse(backend.URL)
	cfg.TargetURL = backendURL

	server, err := NewServer(cfg)
	if err != nil {
		backend.Close()
		t.Fatalf("NewServer: %v", err)
	}
	if modify != nil {
		server.SetModifyResponse(modify)
	}

	return &proxyFixture{server: server, upstreamBody: func() []byte { return upstreamBody }}, backend.Close
}

type proxyFixture struct {
	server       *Server
	upstreamBody func() []byte
}

func captureFromContext(t *testing.T, r *http.Request, key transport.ProfilingContextKey) *bodycapture.CapturedBody {
	t.Helper()
	v := r.Context().Value(key)
	if v == nil {
		return nil
	}
	capture, ok := v.(*bodycapture.CapturedBody)
	if !ok {
		t.Fatalf("context value for %s is not a CapturedBody", key)
	}
	return capture
}

func TestEndToEndForwardsRequestAndResponseBodiesUnchanged(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody:     true,
		LogResponseBody: true,
	}

	var loggedResp *http.Response
	fixture, cleanup := newEndToEndServer(t, cfg, func(resp *http.Response) error {
		loggedResp = resp
		return loggingModifyResponse(resp)
	})
	defer cleanup()

	payload := bytes.Repeat([]byte("payload-"), 100) // 800 bytes
	req := httptest.NewRequest("POST", "/echo", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))
	w := httptest.NewRecorder()

	fixture.server.ServeHTTP(w, req)

	if !bytes.Equal(fixture.upstreamBody(), payload) {
		t.Fatalf("upstream got %d bytes, want %d", len(fixture.upstreamBody()), len(payload))
	}
	if !bytes.Equal(w.Body.Bytes(), payload) {
		t.Fatalf("client got %d bytes, want %d", w.Body.Len(), len(payload))
	}
	if loggedResp == nil {
		t.Fatal("ModifyResponse was not invoked")
	}

	reqCapture := captureFromContext(t, loggedResp.Request, transport.RequestBodyCaptureKey)
	if reqCapture == nil || !bytes.Equal(reqCapture.Snapshot(), payload) {
		t.Fatal("request body capture missing or wrong")
	}
	if reqCapture.Truncated() {
		t.Error("request body under 4 KiB must not be truncated")
	}

	respCapture := captureFromContext(t, loggedResp.Request, transport.ResponseBodyCaptureKey)
	if respCapture == nil || !bytes.Equal(respCapture.Snapshot(), payload) {
		t.Fatal("response body capture missing or wrong")
	}
}

func TestEndToEndLargeRequestBodyOnlyPrefixRetainedButFullyForwarded(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody:     true,
		LogResponseBody: true,
	}

	var loggedResp *http.Response
	fixture, cleanup := newEndToEndServer(t, cfg, func(resp *http.Response) error {
		loggedResp = resp
		return loggingModifyResponse(resp)
	})
	defer cleanup()

	// 2 MiB: well beyond the 1 MiB whole-body buffering limit and the 4 KiB
	// capture limit.
	payload := bytes.Repeat([]byte("0123456789abcdef"), 128*1024)
	if len(payload) != 2*1024*1024 {
		t.Fatalf("test payload size = %d", len(payload))
	}
	req := httptest.NewRequest("POST", "/big", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))
	w := httptest.NewRecorder()

	fixture.server.ServeHTTP(w, req)

	if !bytes.Equal(fixture.upstreamBody(), payload) {
		t.Fatalf("upstream got %d bytes, want %d", len(fixture.upstreamBody()), len(payload))
	}
	if !bytes.Equal(w.Body.Bytes(), payload) {
		t.Fatalf("client got %d bytes, want %d", w.Body.Len(), len(payload))
	}

	reqCapture := captureFromContext(t, loggedResp.Request, transport.RequestBodyCaptureKey)
	if reqCapture == nil {
		t.Fatal("request body capture missing")
	}
	if len(reqCapture.Snapshot()) != bodycapture.MaxCapturedBodyBytes {
		t.Fatalf("retained %d bytes, want %d", len(reqCapture.Snapshot()), bodycapture.MaxCapturedBodyBytes)
	}
	if !reqCapture.Truncated() {
		t.Error("oversized request body must be marked truncated")
	}
	if !bytes.Equal(reqCapture.Snapshot(), payload[:bodycapture.MaxCapturedBodyBytes]) {
		t.Error("retained prefix does not match payload start")
	}
}

func TestEndToEndLargeResponseBodyFullyDeliveredWithTruncatedLog(t *testing.T) {
	// Backend streams a large response instead of echoing the request.
	largeResponse := bytes.Repeat([]byte("Z"), 256*1024)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, bytes.NewReader(largeResponse))
	}))
	defer backend.Close()

	backendURL, _ := url.Parse(backend.URL)
	cfg := &config.TranslatedConfig{
		TargetURL:       backendURL,
		LogResponseBody: true,
	}
	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	var loggedResp *http.Response
	server.SetModifyResponse(func(resp *http.Response) error {
		loggedResp = resp
		return loggingModifyResponse(resp)
	})

	req := httptest.NewRequest("GET", "/large-response", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if !bytes.Equal(w.Body.Bytes(), largeResponse) {
		t.Fatalf("client got %d bytes, want %d", w.Body.Len(), len(largeResponse))
	}

	respCapture := captureFromContext(t, loggedResp.Request, transport.ResponseBodyCaptureKey)
	if respCapture == nil {
		t.Fatal("response body capture missing")
	}
	if len(respCapture.Snapshot()) != bodycapture.MaxCapturedBodyBytes || !respCapture.Truncated() {
		t.Fatalf("capture len=%d truncated=%v", len(respCapture.Snapshot()), respCapture.Truncated())
	}
}

func TestEndToEndLoggingDisabledLeavesCapturesEmptyButForwardsAll(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody:     false,
		LogResponseBody: false,
	}

	var loggedResp *http.Response
	fixture, cleanup := newEndToEndServer(t, cfg, func(resp *http.Response) error {
		loggedResp = resp
		return nil // mirrors core behavior when LoggingEnabled path is exercised directly
	})
	defer cleanup()

	payload := []byte("forward me untouched")
	req := httptest.NewRequest("POST", "/quiet", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))
	w := httptest.NewRecorder()
	fixture.server.ServeHTTP(w, req)

	if !bytes.Equal(fixture.upstreamBody(), payload) {
		t.Fatalf("upstream got %q, want %q", fixture.upstreamBody(), payload)
	}
	if !bytes.Equal(w.Body.Bytes(), payload) {
		t.Fatalf("client got %q, want %q", w.Body.Bytes(), payload)
	}
	if got := captureFromContext(t, loggedResp.Request, transport.RequestBodyCaptureKey); got != nil {
		t.Errorf("request capture should be absent, got %v", got)
	}
	if got := captureFromContext(t, loggedResp.Request, transport.ResponseBodyCaptureKey); got != nil {
		t.Errorf("response capture should be absent, got %v", got)
	}
}

func TestEndToEndExcludeRegexpsSuppressOnlyTheMatchingBody(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody:               true,
		LogResponseBody:           true,
		ExcludePostBodyRegexp:     regexp.MustCompile("/secret-request"),
		ExcludeResponseBodyRegexp: regexp.MustCompile("/secret-response"),
	}

	var loggedResp *http.Response
	fixture, cleanup := newEndToEndServer(t, cfg, func(resp *http.Response) error {
		loggedResp = resp
		return loggingModifyResponse(resp)
	})
	defer cleanup()

	// Request-body exclusion hits; response-body exclusion does not.
	payload := []byte("classified request bytes")
	req := httptest.NewRequest("POST", "/secret-request", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))
	w := httptest.NewRecorder()
	fixture.server.ServeHTTP(w, req)

	if !bytes.Equal(fixture.upstreamBody(), payload) {
		t.Fatalf("upstream got %q, want %q", fixture.upstreamBody(), payload)
	}
	if !bytes.Equal(w.Body.Bytes(), payload) {
		t.Fatalf("client got %q, want %q", w.Body.Bytes(), payload)
	}
	if got := captureFromContext(t, loggedResp.Request, transport.RequestBodyCaptureKey); got != nil && got.String() != "" {
		t.Errorf("request body should not be captured for excluded path, got %q", got.String())
	}
	respCapture := captureFromContext(t, loggedResp.Request, transport.ResponseBodyCaptureKey)
	if respCapture == nil || respCapture.String() != string(payload) {
		t.Errorf("response body should still be captured, got %v", respCapture)
	}
}

// loggingModifyResponse mirrors core.logResponse's body wrapping so the
// proxy-level tests exercise the real response capture wrapper without
// pulling in the core package's global state.
func loggingModifyResponse(resp *http.Response) error {
	capture := &bodycapture.CapturedBody{}
	resp.Request = resp.Request.WithContext(
		context.WithValue(resp.Request.Context(), transport.ResponseBodyCaptureKey, capture),
	)
	resp.Body = bodycapture.NewReader(resp.Body, capture)
	return nil
}
