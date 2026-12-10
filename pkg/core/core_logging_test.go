package core

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	config "github.com/restinthemiddle/restinthemiddle/pkg/core/config"
)

func TestLogResponseStillLogsWhenResponseBodyLoggingDisabled(t *testing.T) {
	targetURL, _ := url.Parse("http://example.com")
	cfg = &config.TranslatedConfig{
		LoggingEnabled:  true,
		LogResponseBody: false,
		TargetURL:       targetURL,
	}
	mockWriter := &MockWriter{}
	wrt = mockWriter

	req := httptest.NewRequest("GET", "/x", nil)
	resp := &http.Response{
		StatusCode: 200,
		Request:    req,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("forward me")),
	}

	if err := logResponse(resp); err != nil {
		t.Fatalf("logResponse: %v", err)
	}
	// The body must be forwarded fully and remain readable.
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(got) != "forward me" {
		t.Fatalf("body = %q, want %q", got, "forward me")
	}
	// The log is deferred until Close.
	if mockWriter.lastResponse != nil {
		t.Fatal("log should not be written before the body is closed")
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if mockWriter.lastResponse == nil {
		t.Fatal("structured log must still be written even with response-body logging off")
	}
}

func TestLogResponseExcludeRegexpSuppressesBodyButKeepsLogAndForwarding(t *testing.T) {
	targetURL, _ := url.Parse("http://example.com")
	cfg = &config.TranslatedConfig{
		LoggingEnabled:            true,
		LogResponseBody:           true,
		ExcludeResponseBodyRegexp: regexp.MustCompile("/secret"),
		TargetURL:                 targetURL,
	}
	mockWriter := &MockWriter{}
	wrt = mockWriter

	req := httptest.NewRequest("GET", "/secret", nil)
	resp := &http.Response{
		StatusCode: 200,
		Request:    req,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("classified")),
	}

	if err := logResponse(resp); err != nil {
		t.Fatalf("logResponse: %v", err)
	}
	got, _ := io.ReadAll(resp.Body)
	if string(got) != "classified" {
		t.Fatalf("body = %q, want %q", got, "classified")
	}
	_ = resp.Body.Close()

	if mockWriter.lastResponse == nil {
		t.Fatal("log entry expected even when the response body is excluded")
	}
}

func TestLogResponseNilBodyLogsImmediately(t *testing.T) {
	targetURL, _ := url.Parse("http://example.com")
	cfg = &config.TranslatedConfig{
		LoggingEnabled:  true,
		LogResponseBody: true,
		TargetURL:       targetURL,
	}
	mockWriter := &MockWriter{}
	wrt = mockWriter

	req := httptest.NewRequest("GET", "/empty", nil)
	resp := &http.Response{
		StatusCode: http.StatusNoContent,
		Request:    req,
		Header:     make(http.Header),
		Body:       nil,
	}

	if err := logResponse(resp); err != nil {
		t.Fatalf("logResponse: %v", err)
	}
	if mockWriter.lastResponse != resp {
		t.Fatal("nil-body response should be logged immediately")
	}
}
