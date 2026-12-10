package transport

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/restinthemiddle/restinthemiddle/pkg/core/bodycapture"
	config "github.com/restinthemiddle/restinthemiddle/pkg/core/config"
)

type stubRoundTripper struct {
	req *http.Request
}

func (s *stubRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	s.req = r
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("ok")),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

// getBodyRoundTripper records whether a working GetBody is available, which
// is what allows http.Transport to retry safely on a stale keep-alive
// connection.
type getBodyRoundTripper struct {
	sawGetBody bool
}

func (s *getBodyRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	s.sawGetBody = r.GetBody != nil
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("ok")),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

func TestProfilingTransportProvidesWorkingGetBodyForSafeRetry(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody: true,
	}
	rt := &ProfilingTransport{cfg: cfg}
	stub := &getBodyRoundTripper{}
	rt.roundTripper = stub

	payload := strings.Repeat("retry-", 100) // 600 bytes
	req := httptest.NewRequest("POST", "http://example.com/retry", strings.NewReader(payload))
	req.ContentLength = int64(len(payload))

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	_ = resp.Body.Close()

	if !stub.sawGetBody {
		t.Fatal("expected a working GetBody so the transport can retry on stale connections")
	}

	// Drive GetBody exactly like http.Transport would on a retry, and assert
	// the replayed body is complete and still captured.
	replayed, err := req.GetBody()
	if err != nil {
		t.Fatalf("GetBody: %v", err)
	}
	b, err := io.ReadAll(replayed)
	_ = replayed.Close()
	if err != nil {
		t.Fatalf("read replay: %v", err)
	}
	if string(b) != payload {
		t.Fatalf("replayed body = %d bytes, want %d", len(b), len(payload))
	}

	capture, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody)
	if capture == nil || capture.String() != payload {
		t.Errorf("capture = %v, want full payload", capture)
	}
}

func TestProfilingTransportLeavesBodyUntouchedWhenLoggingDisabled(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody: false,
	}
	rt := &ProfilingTransport{cfg: cfg}
	stub := &stubRoundTripper{}
	rt.roundTripper = stub

	req := httptest.NewRequest("POST", "http://example.com/x", strings.NewReader("data"))
	req.ContentLength = 4
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	b, _ := io.ReadAll(stub.req.Body)
	if string(b) != "data" {
		t.Fatalf("upstream body = %q, want data", b)
	}
}

func TestProfilingTransportRespectsLogPostBody(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody: false,
	}
	transport := &ProfilingTransport{
		cfg: cfg,
	}
	stub := &stubRoundTripper{}
	transport.roundTripper = stub

	req := httptest.NewRequest("POST", "http://example.com/test", strings.NewReader("secret"))
	req.ContentLength = int64(len("secret"))

	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip returned error: %v", err)
	}

	if val, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody); val != nil && val.String() != "" {
		t.Errorf("Expected no captured request body when LogPostBody is false, got %q", val.String())
	}

	bodyBytes, _ := io.ReadAll(stub.req.Body)
	if string(bodyBytes) != "secret" {
		t.Errorf("Expected upstream to receive original body, got %q", string(bodyBytes))
	}
}

func TestProfilingTransportCapturesRequestBodyWhenEnabled(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody: true,
	}
	transport := &ProfilingTransport{
		cfg: cfg,
	}
	stub := &stubRoundTripper{}
	transport.roundTripper = stub

	req := httptest.NewRequest("POST", "http://example.com/test", strings.NewReader("secret payload"))
	req.ContentLength = int64(len("secret payload"))

	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip returned error: %v", err)
	}

	// The capture is populated lazily as the upstream consumes the body.
	bodyBytes, _ := io.ReadAll(stub.req.Body)
	if string(bodyBytes) != "secret payload" {
		t.Errorf("Expected upstream to receive original body, got %q", string(bodyBytes))
	}

	capture, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody)
	if capture == nil {
		t.Fatal("Expected captured request body in context")
	}
	if capture.String() != "secret payload" {
		t.Errorf("Expected captured body %q, got %q", "secret payload", capture.String())
	}
	if capture.Truncated() {
		t.Error("Small body must not be marked truncated")
	}
}

func TestProfilingTransportStreamsLargeBodyWithoutBuffering(t *testing.T) {
	payload := bytes.Repeat([]byte("ab"), 3*1024) // 6 KiB > 4 KiB capture limit
	cfg := &config.TranslatedConfig{
		LogPostBody: true,
	}
	transport := &ProfilingTransport{
		cfg: cfg,
	}
	stub := &stubRoundTripper{}
	transport.roundTripper = stub

	req := httptest.NewRequest("POST", "http://example.com/big", bytes.NewReader(payload))
	req.ContentLength = int64(len(payload))

	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip returned error: %v", err)
	}

	// Upstream still receives every byte, even though only the prefix was logged.
	bodyBytes, _ := io.ReadAll(stub.req.Body)
	if !bytes.Equal(bodyBytes, payload) {
		t.Errorf("Upstream received %d bytes, want %d", len(bodyBytes), len(payload))
	}

	capture, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody)
	if capture == nil {
		t.Fatal("Expected captured request body in context")
	}
	if len(capture.Snapshot()) != bodycapture.MaxCapturedBodyBytes {
		t.Errorf("Expected %d captured bytes, got %d", bodycapture.MaxCapturedBodyBytes, len(capture.Snapshot()))
	}
	if !capture.Truncated() {
		t.Error("Body beyond 4 KiB must be marked truncated")
	}
}

func TestProfilingTransportRespectsExcludePostBodyRegexp(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody:           true,
		ExcludePostBodyRegexp: regexp.MustCompile("/skip"),
	}
	transport := &ProfilingTransport{
		cfg: cfg,
	}
	stub := &stubRoundTripper{}
	transport.roundTripper = stub

	req := httptest.NewRequest("POST", "http://example.com/skip", strings.NewReader("secret"))
	req.ContentLength = int64(len("secret"))

	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip returned error: %v", err)
	}

	capture, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody)
	if capture != nil && capture.String() != "" {
		t.Errorf("Expected empty capture for excluded path, got %q", capture.String())
	}

	bodyBytes, _ := io.ReadAll(stub.req.Body)
	if string(bodyBytes) != "secret" {
		t.Errorf("Expected upstream to receive original body, got %q", string(bodyBytes))
	}
}

func TestProfilingTransportCapturesChunkedBody(t *testing.T) {
	cfg := &config.TranslatedConfig{
		LogPostBody: true,
	}
	transport := &ProfilingTransport{
		cfg: cfg,
	}
	stub := &stubRoundTripper{}
	transport.roundTripper = stub

	// ContentLength -1 means chunked transfer encoding; such bodies used to
	// be skipped entirely and arrived empty upstream.
	req := httptest.NewRequest("POST", "http://example.com/chunked", strings.NewReader("chunked body"))
	req.ContentLength = -1

	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip returned error: %v", err)
	}

	bodyBytes, _ := io.ReadAll(stub.req.Body)
	if string(bodyBytes) != "chunked body" {
		t.Errorf("Expected upstream to receive chunked body, got %q", string(bodyBytes))
	}

	capture, _ := resp.Request.Context().Value(RequestBodyCaptureKey).(*bodycapture.CapturedBody)
	if capture == nil || capture.String() != "chunked body" {
		t.Errorf("Expected chunked body capture, got %v", capture)
	}
}
