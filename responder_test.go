package responder

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testSecret = "test-secret"

func signedRequest(t *testing.T, eventType, deliveryID string, payload []byte) *http.Request {
	t.Helper()

	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write(payload)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/gh-callback/test", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", eventType)
	req.Header.Set("X-GitHub-Delivery", deliveryID)
	req.Header.Set("X-Hub-Signature-256", sig)

	return req
}

func testResponder(handler HookHandler) *Responder {
	return &Responder{
		secret:   testSecret,
		executor: NewExecutor(5*time.Second, handler),
	}
}

func TestServeHTTPDuplicateDeliveryRunsOnce(t *testing.T) {
	t.Parallel()

	var runs atomic.Int32

	done := make(chan struct{})

	r := testResponder(func(_ context.Context, _, _ string, _ []byte) {
		runs.Add(1)
		close(done)
	})
	defer r.executor.Shutdown()

	payload := []byte(`{"action":"opened"}`)

	for range 3 {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, signedRequest(t, "push", "delivery-1", payload))

		// duplicates still report success
		assert.Equal(t, http.StatusNoContent, rec.Code)
	}

	<-done

	// allow any (erroneous) extra executions to surface
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), runs.Load())
}

func TestServeHTTPInvalidSignatureRejected(t *testing.T) {
	t.Parallel()

	r := testResponder(func(_ context.Context, _, _ string, _ []byte) {
		t.Error("handler must not run for invalid signatures")
	})
	defer r.executor.Shutdown()

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/gh-callback/test", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-GitHub-Delivery", "delivery-1")
	req.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// TestServeHTTPConcurrentDeliveries simulates 200 distinct deliveries, each
// with a ~50ms command, and asserts the callback response latencies stay
// within budget (P95 <= 200ms, P99 <= 500ms) and every delivery runs once.
func TestServeHTTPConcurrentDeliveries(t *testing.T) {
	t.Parallel()

	const deliveries = 200

	var runs atomic.Int32

	r := testResponder(func(_ context.Context, _, _ string, _ []byte) {
		runs.Add(1)
		time.Sleep(50 * time.Millisecond)
	})
	defer r.executor.Shutdown()

	payload := []byte(`{"action":"opened"}`)
	latencies := make([]time.Duration, deliveries)

	var wg sync.WaitGroup

	for i := range deliveries {
		wg.Add(1)

		go func() {
			defer wg.Done()

			rec := httptest.NewRecorder()
			start := time.Now()

			r.ServeHTTP(rec, signedRequest(t, "push", fmt.Sprintf("delivery-%d", i), payload))

			latencies[i] = time.Since(start)

			assert.Equal(t, http.StatusNoContent, rec.Code)
		}()
	}

	wg.Wait()
	r.executor.Shutdown()

	assert.Equal(t, int32(deliveries), runs.Load())

	sorted := make([]time.Duration, deliveries)
	copy(sorted, latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	p95 := sorted[int(float64(deliveries)*0.95)]
	p99 := sorted[int(float64(deliveries)*0.99)]

	t.Logf("P95=%v P99=%v", p95, p99)
	assert.LessOrEqual(t, p95, 200*time.Millisecond, "P95 response time over budget")
	assert.LessOrEqual(t, p99, 500*time.Millisecond, "P99 response time over budget")
}

func TestServeHTTPPingNotDeduplicated(t *testing.T) {
	t.Parallel()

	r := testResponder(func(_ context.Context, _, _ string, _ []byte) {
		t.Error("ping events must not reach the action handlers")
	})
	defer r.executor.Shutdown()

	payload := []byte(`{"zen":"Keep it logically awesome."}`)

	for range 2 {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, signedRequest(t, "ping", "delivery-ping", payload))

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "Keep it logically awesome.", rec.Body.String())
	}
}

func TestServeHTTPRejectsAfterShutdown(t *testing.T) {
	t.Parallel()

	r := testResponder(func(_ context.Context, _, _ string, _ []byte) {})
	r.executor.Shutdown()

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, signedRequest(t, "push", "delivery-1", []byte(`{}`)))

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

func TestHostOnly(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "example.com", hostOnly("example.com"))
	assert.Equal(t, "example.com", hostOnly("example.com:8080"))
}

func TestGetPath(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "/gh-callback/abc", getPath("https://example.com/gh-callback/abc"))
	assert.Equal(t, "not-a-url", getPath("not-a-url"))
}

func TestServersShutdownIdempotent(_ *testing.T) {
	// an empty Servers value (e.g. cert management failed) must shut down cleanly
	s := &Servers{}
	require.NoError(nil, s.Shutdown(context.Background()))
}
