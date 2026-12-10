package responder

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/certmagic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const e2eDeliveries = 200

// startTestServer starts a real HTTP server on a free port, with a ~50ms
// handler that counts executions in runs.
func startTestServer(t *testing.T, runs *atomic.Int32) (string, *Responder, *Servers) {
	t.Helper()

	t.Setenv("TLS_DISABLE", "true")

	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())

	certmagic.HTTPPort = port

	r := &Responder{
		secret:      testSecret,
		callbackURL: "http://localhost/gh-callback/test",
		executor: NewExecutor(5*time.Second, func(_ context.Context, _, _ string, _ []byte) {
			runs.Add(1)
			time.Sleep(50 * time.Millisecond)
		}),
	}

	servers := r.Listen(context.Background())
	base := fmt.Sprintf("http://127.0.0.1:%d", port)

	// wait for the server to come up
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, base+"/", nil)
		if err != nil {
			return false
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}

		_ = resp.Body.Close()

		return resp.StatusCode == http.StatusNotFound
	}, 5*time.Second, 10*time.Millisecond)

	return base, r, servers
}

// postDelivery sends a signed webhook delivery over HTTP and returns the
// response status and client-observed latency.
func postDelivery(t *testing.T, base, id string) (int, time.Duration) {
	t.Helper()

	payload := []byte(`{"action":"opened"}`)

	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write(payload)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		base+"/gh-callback/test", bytes.NewReader(payload))
	require.NoError(t, err)

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-GitHub-Delivery", id)
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))

	start := time.Now()

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	_ = resp.Body.Close()

	return resp.StatusCode, time.Since(start)
}

// postConcurrently fires count distinct deliveries concurrently and returns
// the observed latencies.
func postConcurrently(t *testing.T, base string, count int) []time.Duration {
	t.Helper()

	latencies := make([]time.Duration, count)

	var wg sync.WaitGroup

	for i := range count {
		wg.Add(1)

		go func() {
			defer wg.Done()

			code, lat := postDelivery(t, base, fmt.Sprintf("delivery-%d", i))
			assert.Equal(t, http.StatusNoContent, code)

			latencies[i] = lat
		}()
	}

	wg.Wait()

	return latencies
}

// checkLatencyBudget asserts P95 <= 200ms and P99 <= 500ms.
func checkLatencyBudget(t *testing.T, latencies []time.Duration) {
	t.Helper()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	p95 := latencies[int(float64(len(latencies))*0.95)]
	p99 := latencies[int(float64(len(latencies))*0.99)]

	t.Logf("client-observed P95=%v P99=%v", p95, p99)
	assert.LessOrEqual(t, p95, 200*time.Millisecond, "P95 response time over budget")
	assert.LessOrEqual(t, p99, 500*time.Millisecond, "P99 response time over budget")
}

func heapAlloc() uint64 {
	runtime.GC()

	var m runtime.MemStats

	runtime.ReadMemStats(&m)

	return m.HeapAlloc
}

// TestListenEndToEnd exercises the full stack over a real HTTP socket: 200
// distinct deliveries with ~50ms handlers, duplicate redeliveries, latency
// and memory budgets, and graceful shutdown semantics.
func TestListenEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end test in short mode")
	}

	var runs atomic.Int32

	base, r, servers := startTestServer(t, &runs)

	// memory baseline, then 200 distinct concurrent deliveries
	before := heapAlloc()
	latencies := postConcurrently(t, base, e2eDeliveries)

	// duplicate redeliveries: success, but no re-execution
	for i := range e2eDeliveries {
		code, _ := postDelivery(t, base, fmt.Sprintf("delivery-%d", i))
		assert.Equal(t, http.StatusNoContent, code)
	}

	r.executor.Shutdown()

	assert.Equal(t, int32(e2eDeliveries), runs.Load(), "each distinct delivery must run exactly once")
	checkLatencyBudget(t, latencies)

	// memory budget: resident heap growth from the load must stay under 64MB
	growth := int64(heapAlloc() - before) //nolint:gosec // test-only comparison
	t.Logf("heap growth during load: %d bytes", growth)
	assert.Less(t, growth, int64(64*1024*1024), "resident memory growth over budget")

	// graceful shutdown: servers stop accepting new callbacks
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, servers.Shutdown(shutdownCtx))

	_, err := postDeliveryRaw(base)
	require.Error(t, err, "server must refuse new callbacks after shutdown")
}

func postDeliveryRaw(base string) (int, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		base+"/gh-callback/test", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return 0, err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}

	_ = resp.Body.Close()

	return resp.StatusCode, nil
}
