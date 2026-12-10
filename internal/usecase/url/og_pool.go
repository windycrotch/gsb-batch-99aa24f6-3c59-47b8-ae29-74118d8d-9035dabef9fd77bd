package url

import (
	"context"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	"github.com/majidgolshadi/url-shortner/internal/storage"
)

const (
	// ogWorkerCount bounds the number of concurrent preview fetches. External
	// target sites are slow and unreliable; without a pool every create would
	// spawn an unbounded goroutine holding an HTTP client response and a 1MB
	// body buffer, which is what drives memory growth under a mixed load.
	ogWorkerCount = 8

	// ogQueueCapacity bounds pending preview jobs. When the queue is full new
	// preview jobs are dropped (preview is best-effort and never blocks or
	// fails URL creation).
	ogQueueCapacity = 1024

	// ogJobTimeout is the outer bound for one fetch + its database write. The
	// fetcher's own HTTP client timeout usually fires first; the pool context is
	// additionally cancelled immediately on shutdown/delete-lifecycle teardown.
	ogJobTimeout = 30 * time.Second
)

// ogJob is a pending Open Graph preview fetch for a freshly created URL.
type ogJob struct {
	token       string
	originalURL string
}

// ogPool is a bounded worker pool that fetches Open Graph metadata in the
// background and writes it back through the repository.
//
// Lifecycle guarantees:
//   - submit is non-blocking and never delays the create request; a full queue
//     drops the job instead of accumulating goroutines.
//   - every write goes through Repository.UpdateOgHTML, which only updates rows
//     that still exist (row-locked), so a URL deleted while the fetch is in
//     flight never receives a preview write-back.
//   - Close cancels the pool context (aborting in-flight HTTP fetches and DB
//     writes) and waits for all workers to exit, so the process never leaves a
//     task still writing to the database.
type ogPool struct {
	fetcher OgFetcher
	repo    storage.Repository
	logger  *logrus.Entry

	jobs chan ogJob
	wg   sync.WaitGroup

	// lifecycle
	mu         sync.RWMutex
	closed     bool
	baseCtx    context.Context
	cancelBase context.CancelFunc
	startOnce  sync.Once
}

func newOGPool(fetcher OgFetcher, repo storage.Repository, logger *logrus.Entry) *ogPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &ogPool{
		fetcher:    fetcher,
		repo:       repo,
		logger:     logger,
		jobs:       make(chan ogJob, ogQueueCapacity),
		baseCtx:    ctx,
		cancelBase: cancel,
	}
}

// startWorkers launches the fixed worker set exactly once.
func (p *ogPool) startWorkers() {
	p.startOnce.Do(func() {
		for i := 0; i < ogWorkerCount; i++ {
			p.wg.Add(1)
			go p.runWorker(i)
		}
	})
}

// submit enqueues a preview job. It is safe for concurrent use and never blocks
// the caller: if the pool is closed or the queue is saturated the job is
// skipped.
func (p *ogPool) submit(job ogJob) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return
	}
	p.mu.RUnlock()

	p.startWorkers()

	select {
	case p.jobs <- job:
	default:
		p.logger.WithFields(logrus.Fields{
			"token": job.token,
			"url":   job.originalURL,
		}).Warn("OG preview queue is full; dropping preview job")
	}
}

// runWorker processes jobs until the pool context is cancelled.
func (p *ogPool) runWorker(workerID int) {
	defer p.wg.Done()

	for {
		// Promptly honor cancellation before picking up another queued job.
		select {
		case <-p.baseCtx.Done():
			return
		default:
		}

		select {
		case <-p.baseCtx.Done():
			return
		case job := <-p.jobs:
			p.processJob(workerID, job)
		}
	}
}

// processJob fetches the preview and persists it unless the URL is gone.
func (p *ogPool) processJob(workerID int, job ogJob) {
	ctx, cancel := context.WithTimeout(p.baseCtx, ogJobTimeout)
	defer cancel()

	log := p.logger.WithFields(logrus.Fields{
		"component": "og_pool",
		"worker":    workerID,
		"token":     job.token,
		"url":       job.originalURL,
	})

	log.Debug("fetching OG metadata asynchronously")

	ogHTML := p.fetcher.FetchOgHTML(ctx, job.originalURL)
	if ogHTML == "" {
		log.Debug("no OG metadata found or fetch failed")
		return
	}

	if err := p.repo.UpdateOgHTML(ctx, job.token, ogHTML); err != nil {
		if intErr.URLNotFoundErr.Is(err) {
			// The short link was deleted while the fetch was running. The
			// repository refused the write; nothing is resurrected.
			log.Debug("URL deleted before OG write; discarding preview")
			return
		}
		log.WithError(err).Error("failed to store OG metadata asynchronously")
		return
	}

	log.Debug("OG metadata stored successfully")
}

// Close shuts the pool down: it cancels all in-flight work and waits for every
// worker goroutine to finish. It returns ctx.Err() if workers do not converge
// before ctx expires. It is safe to call multiple times and concurrently with
// submit.
func (p *ogPool) Close(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		p.cancelBase()
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
