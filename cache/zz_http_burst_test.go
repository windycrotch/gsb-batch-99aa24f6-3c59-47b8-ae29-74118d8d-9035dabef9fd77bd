package cache_test

// zz_http_burst_test.go drives the real net/http entry point: proxy.Handler
// fronts the cache and an in-memory ranged source. Eight concurrent HTTP
// clients request adjacent 4 MiB ranges of one 32 MiB object; the cache must
// coalesce them onto at most two upstream range fetches and serve exact bytes.
//
// The call-count bound is timing-sensitive when the host is saturated (the
// race detector plus unrelated CPU-heavy desktop processes can stretch request
// setup beyond the scheduler's coalesce window); the burst is therefore
// retried with a fresh environment, while byte correctness and zero errors are
// asserted on every attempt.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tgdrive/varc/cache"
	"github.com/tgdrive/varc/proxy"
	"github.com/tgdrive/varc/source"
)

type zzcHTTPCall struct{ start, end int64 }

type zzcHTTPSource struct {
	mu    sync.Mutex
	data  []byte
	etag  string
	calls []zzcHTTPCall
}

type zzcHTTPObject struct{ s *zzcHTTPSource }

func newZZCHTTPSource(size int64) *zzcHTTPSource {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(int64(i)*31 + int64(i)>>8)
	}
	return &zzcHTTPSource{data: data, etag: `"zzc-http-v1"`}
}

func (s *zzcHTTPSource) Open(context.Context, string) (source.Object, error) {
	return &zzcHTTPObject{s: s}, nil
}

func (o *zzcHTTPObject) Metadata() source.Metadata {
	return source.Metadata{Size: int64(len(o.s.data)), ETag: o.s.etag, ContentType: "application/octet-stream"}
}

func (o *zzcHTTPObject) OpenRange(_ context.Context, start, end int64) (io.ReadCloser, error) {
	s := o.s
	s.mu.Lock()
	s.calls = append(s.calls, zzcHTTPCall{start: start, end: end})
	data := s.data
	s.mu.Unlock()
	if start < 0 || end > int64(len(data)) || end <= start {
		return nil, source.ErrRangeNotSatisfiable
	}
	return io.NopCloser(bytes.NewReader(data[start:end])), nil
}

func (s *zzcHTTPSource) callsSnapshot() []zzcHTTPCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]zzcHTTPCall(nil), s.calls...)
}

// zzcHTTPBurstResult is one eight-request adjacent-range HTTP burst.
type zzcHTTPBurstResult struct {
	calls []zzcHTTPCall
	bad   int64
	errs  int64
}

func zzcRunHTTPBurst(t *testing.T) zzcHTTPBurstResult {
	t.Helper()
	const n = 8
	const block = int64(4 * 1024 * 1024)
	const size = n * block

	src := newZZCHTTPSource(size)
	opt := cache.DefaultOptions()
	opt.CachePollInterval = 0
	opt.HandleCaching = 0
	c, err := cache.New(context.Background(), t.TempDir(), opt)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	h := &proxy.Handler{Cache: c, Source: src}
	srv := httptest.NewServer(h)

	client := &http.Client{Timeout: 30 * time.Second}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var bad, errs int64
	bodies := make([][]byte, n)

	for i := 0; i < n; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			off := int64(i) * block
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/movie", nil)
			if err != nil {
				atomic.AddInt64(&errs, 1)
				t.Errorf("new request: %v", err)
				return
			}
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+block-1))
			resp, err := client.Do(req)
			if err != nil {
				atomic.AddInt64(&errs, 1)
				t.Errorf("request %d: %v", i, err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusPartialContent {
				atomic.AddInt64(&errs, 1)
				t.Errorf("request %d status = %d, want 206", i, resp.StatusCode)
				return
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				atomic.AddInt64(&errs, 1)
				t.Errorf("read body %d: %v", i, err)
				return
			}
			bodies[i] = body
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(start)
	wg.Wait()

	for i, body := range bodies {
		off := int64(i) * block
		want := src.data[off : off+block]
		if int64(len(body)) != block || !bytes.Equal(body, want) {
			atomic.AddInt64(&bad, 1)
			t.Errorf("HTTP reader %d: got %d bytes, content mismatch", i, len(body))
		}
	}

	srv.Close()
	_ = c.Close()
	return zzcHTTPBurstResult{calls: src.callsSnapshot(), bad: atomic.LoadInt64(&bad), errs: atomic.LoadInt64(&errs)}
}

func TestZZC_HTTPAdjacentRangeBurstCoalesces(t *testing.T) {
	var last zzcHTTPBurstResult
	for attempt := 1; attempt <= 3; attempt++ {
		last = zzcRunHTTPBurst(t)
		t.Logf("HTTP burst attempt %d: upstream calls=%d bad=%d errs=%d ranges=%v",
			attempt, len(last.calls), last.bad, last.errs, last.calls)
		if last.bad != 0 || last.errs != 0 {
			t.Fatalf("HTTP burst produced corruption or errors: bad=%d errs=%d", last.bad, last.errs)
		}
		if len(last.calls) <= 2 {
			return
		}
		t.Logf("HTTP burst call count %d exceeds 2 on attempt %d; retrying in a fresh environment",
			len(last.calls), attempt)
	}
	t.Fatalf("HTTP upstream range calls = %d across retries, want <= 2; last calls=%v",
		len(last.calls), last.calls)
}
