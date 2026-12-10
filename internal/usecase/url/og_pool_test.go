package url

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"

	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
)

// blockingFetcher blocks until the request context is cancelled (simulates a
// slow/unresponsive target site during shutdown).
type blockingFetcher struct {
	entered chan struct{}
	once    sync.Once
}

func newBlockingFetcher() *blockingFetcher {
	return &blockingFetcher{entered: make(chan struct{})}
}

func (f *blockingFetcher) FetchOgHTML(ctx context.Context, _ string) string {
	f.once.Do(func() { close(f.entered) })
	<-ctx.Done()
	return ""
}

// immediateFetcher returns OG HTML immediately and signals.
type immediateFetcher struct {
	calls int
}

func (f *immediateFetcher) FetchOgHTML(_ context.Context, _ string) string {
	f.calls++
	return `<meta property="og:title" content="Pool Test" />`
}

func testPoolLogger() *logrus.Entry {
	return logrus.NewEntry(logrus.StandardLogger())
}

// TestOGPool_CloseConvergesInTime verifies that cancelling the pool on shutdown
// aborts an in-flight slow fetch and Close returns well within the 5s budget.
func TestOGPool_CloseConvergesInTime(t *testing.T) {
	fetcher := newBlockingFetcher()
	repo := &repositoryMock{}
	pool := newOGPool(fetcher, repo, testPoolLogger())

	pool.submit(ogJob{token: "slow-token", originalURL: "http://slow.example.com"})

	select {
	case <-fetcher.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not pick up the job")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	err := pool.Close(closeCtx)
	elapsed := time.Since(start)

	assert.NoError(t, err)
	assert.Less(t, elapsed, 2*time.Second, "pool shutdown must converge promptly after cancellation")
	assert.Equal(t, 0, repo.updateCalls, "cancelled fetch must not reach the database write")
}

// TestOGPool_DiscardsWriteForDeletedURL verifies the pool surfaces the
// repository's URLNotFound guard and never writes a preview for a deleted row.
func TestOGPool_DiscardsWriteForDeletedURL(t *testing.T) {
	fetcher := &immediateFetcher{}
	repo := &repositoryMock{
		updateOGErr:  intErr.URLNotFoundErr,
		updateOGDone: make(chan struct{}),
	}
	pool := newOGPool(fetcher, repo, testPoolLogger())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Close(ctx)
	})

	pool.submit(ogJob{token: "deleted-token", originalURL: "http://example.com"})

	select {
	case <-repo.updateOGDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected the guarded OG update to be attempted")
	}

	assert.Equal(t, 1, repo.updateCalls)
}

// TestOGPool_WriteFailureDoesNotBlock verifies a failing write is logged and
// the worker keeps processing subsequent jobs.
func TestOGPool_WriteFailureDoesNotBlock(t *testing.T) {
	fetcher := &immediateFetcher{}
	repo := &repositoryMock{
		updateOGErr:  errors.New("db down"),
		updateOGDone: make(chan struct{}),
	}
	pool := newOGPool(fetcher, repo, testPoolLogger())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Close(ctx)
	})

	pool.submit(ogJob{token: "t1", originalURL: "http://example.com"})
	select {
	case <-repo.updateOGDone:
	case <-time.After(2 * time.Second):
		t.Fatal("first job did not process")
	}

	// Second job must still be processed by a healthy worker.
	repo.updateOGDone = make(chan struct{})
	pool.submit(ogJob{token: "t2", originalURL: "http://example.com"})
	select {
	case <-repo.updateOGDone:
	case <-time.After(2 * time.Second):
		t.Fatal("worker stalled after a write failure")
	}
}

// TestOGPool_SubmitNeverBlocksOnSaturatedQueue verifies a burst far larger than
// workers+queue returns immediately (excess jobs are dropped rather than
// spawning unbounded goroutines or blocking request latency).
func TestOGPool_SubmitNeverBlocksOnSaturatedQueue(t *testing.T) {
	fetcher := newBlockingFetcher()
	repo := &repositoryMock{}
	pool := newOGPool(fetcher, repo, testPoolLogger())

	// Start workers and let the first jobs block inside the fetcher.
	pool.startWorkers()
	for i := 0; i < ogWorkerCount; i++ {
		pool.submit(ogJob{token: "warm", originalURL: "http://slow.example.com"})
	}
	select {
	case <-fetcher.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not start")
	}

	done := make(chan struct{})
	go func() {
		for i := 0; i < ogQueueCapacity*2; i++ {
			pool.submit(ogJob{token: "burst", originalURL: "http://example.com"})
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("submit blocked on a saturated queue")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = pool.Close(ctx)
}

// TestOGPool_CloseIdempotent ensures repeated/concurrent Close calls are safe.
func TestOGPool_CloseIdempotent(t *testing.T) {
	pool := newOGPool(&immediateFetcher{}, &repositoryMock{}, testPoolLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	assert.NoError(t, pool.Close(ctx))
	assert.NoError(t, pool.Close(ctx))
}
