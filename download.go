package gotube

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultChunks    = 16
	defaultBufSize   = 256 * 1024 // 256 KB per read
	minChunkSize     = 512 * 1024 // don't split below 512 KB
	progressInterval = 250 * time.Millisecond
)

var (
	// progressMu guards both downloadProgress (the observable snapshot) and
	// progressEpochs (the ownership generation of each progress name).
	progressMu       sync.RWMutex
	downloadProgress = make(map[string]float64)
	progressEpochs   = make(map[string]uint64)

	// shared optimised transport for all downloads
	sharedTransport = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: false},
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 32,
		MaxConnsPerHost:     32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
		WriteBufferSize:     defaultBufSize,
		ReadBufferSize:      defaultBufSize,
		ForceAttemptHTTP2:   true,
	}

	sharedClient = &http.Client{
		Transport: sharedTransport,
		Timeout:   0, // no overall timeout; cancellation is driven by the request context
	}
)

// Download downloads the file at url to downloadPath using parallel HTTP range
// requests and reports progress under name.
func Download(downloadPath, url string, name string) (string, error) {
	return DownloadWithContext(context.Background(), downloadPath, url, name)
}

// DownloadWithContext is like Download but accepts a context for cancellation.
// Cancelling ctx stops every in-flight chunk promptly; on cancellation (or any
// other failure) no partial file and no stale progress entry is left behind.
func DownloadWithContext(ctx context.Context, downloadPath, url string, name string) (string, error) {
	return DownloadWithOptions(ctx, downloadPath, url, name, defaultChunks)
}

// DownloadWithOptions allows specifying the number of parallel chunks.
func DownloadWithOptions(ctx context.Context, downloadPath, url string, name string, numChunks int) (resultPath string, err error) {
	if numChunks < 1 {
		numChunks = 1
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Acquire ownership of the progress name for this invocation. A later
	// download using the same name bumps the epoch; this handle's reports and
	// its terminal settlement are then ignored, so an older task can never
	// overwrite or delete the newer task's progress.
	owner := acquireProgress(name)
	defer func() {
		// Single terminal settlement point: the inner download functions have
		// already joined all worker/reporter goroutines and removed any
		// temporary file before we get here.
		if err == nil {
			owner.settleSuccess()
		} else {
			owner.settleFailure()
		}
	}()

	// probe for total size & range support
	totalSize, supportsRange, err := probeURL(ctx, url)
	if err != nil {
		return "", fmt.Errorf("probe url: %w", err)
	}

	// fall back to single-stream when server doesn't support ranges or file is small
	if !supportsRange || totalSize <= 0 || totalSize < minChunkSize {
		return runSingleDownload(ctx, downloadPath, url, totalSize, owner)
	}

	return runParallelDownload(ctx, downloadPath, url, totalSize, numChunks, owner)
}

// probeURL sends a HEAD request to get Content-Length and check Accept-Ranges.
func probeURL(ctx context.Context, url string) (int64, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return 0, false, err
	}
	resp, err := sharedClient.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()

	size := resp.ContentLength
	supportsRange := false
	for _, v := range resp.Header.Values("Accept-Ranges") {
		if strings.Contains(strings.ToLower(v), "bytes") {
			supportsRange = true
			break
		}
	}
	return size, supportsRange, nil
}

// progressHandle is the generation token of one Download call for a name.
type progressHandle struct {
	name  string
	epoch uint64
}

// acquireProgress registers a fresh generation for name and publishes 0%.
func acquireProgress(name string) *progressHandle {
	progressMu.Lock()
	epoch := progressEpochs[name] + 1
	progressEpochs[name] = epoch
	downloadProgress[name] = 0
	progressMu.Unlock()
	return &progressHandle{name: name, epoch: epoch}
}

// report publishes pct only while this handle still owns the name.
func (h *progressHandle) report(pct float64) {
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	progressMu.Lock()
	if progressEpochs[h.name] == h.epoch {
		downloadProgress[h.name] = pct
	}
	progressMu.Unlock()
}

// settleSuccess leaves the name at 100% when this handle is still the owner.
func (h *progressHandle) settleSuccess() {
	progressMu.Lock()
	if progressEpochs[h.name] == h.epoch {
		downloadProgress[h.name] = 100
	}
	progressMu.Unlock()
}

// settleFailure removes the name from the progress list when this handle is
// still the owner. If a newer download has taken the name, this is a no-op so
// the older task can neither delete nor reset the newer task's entry.
func (h *progressHandle) settleFailure() {
	progressMu.Lock()
	if progressEpochs[h.name] == h.epoch {
		delete(downloadProgress, h.name)
		delete(progressEpochs, h.name)
	}
	progressMu.Unlock()
}

// removeTempFile removes a temporary download file. On Windows an external
// scanner (antivirus/indexer) can briefly hold a freshly closed handle, making
// DeleteFile fail with a sharing violation; retry briefly so a failed/canceled
// download never leaves its .part file behind.
func removeTempFile(path string) {
	delay := 20 * time.Millisecond
	for attempt := 0; attempt < 6; attempt++ {
		err := os.Remove(path)
		if err == nil || os.IsNotExist(err) {
			return
		}
		time.Sleep(delay)
		delay *= 2 // 20ms, 40ms, 80ms, 160ms, 320ms, then a final attempt
	}
	_ = os.Remove(path)
}

// newTempFile creates a temporary file in the same directory as finalPath so
// that the successful download can be atomically renamed into place. The
// caller owns the returned cleanup semantics via commit/abort.
func newTempFile(finalPath string) (tmp *os.File, tmpPath string, err error) {
	dir := filepath.Dir(finalPath)
	if dir == "" {
		dir = "."
	}
	if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
		return nil, "", fmt.Errorf("create destination directory: %w", mkErr)
	}
	base := filepath.Base(finalPath)
	tmp, err = os.CreateTemp(dir, base+".part-*")
	if err != nil {
		return nil, "", fmt.Errorf("create temporary file: %w", err)
	}
	return tmp, tmp.Name(), nil
}

// runParallelDownload splits the file in N chunks and downloads concurrently.
// It reports through the supplied generation-aware owner; the caller
// (DownloadWithOptions or the legacy downloadParallel wrapper) owns terminal
// progress settlement.
func runParallelDownload(ctx context.Context, finalPath, url string, totalSize int64, numChunks int, owner *progressHandle) (string, error) {
	chunkSize := totalSize / int64(numChunks)
	if chunkSize < minChunkSize {
		numChunks = int(totalSize / minChunkSize)
		if numChunks < 1 {
			numChunks = 1
		}
		chunkSize = totalSize / int64(numChunks)
	}

	tmpFile, tmpPath, err := newTempFile(finalPath)
	if err != nil {
		return "", err
	}

	// committed becomes true only after the temp file has been renamed to the
	// final destination. Until then the deferred cleanup closes and removes it,
	// guaranteeing no half-written file is ever left at the target path.
	committed := false
	defer func() {
		if !committed {
			_ = tmpFile.Close()
			removeTempFile(tmpPath)
		}
	}()

	// Pre-allocate the temp file so parallel writers don't collide.
	if err := tmpFile.Truncate(totalSize); err != nil {
		return "", fmt.Errorf("pre-allocate file: %w", err)
	}

	// dlCtx is canceled as soon as any chunk fails (fail-fast) and when the
	// parent context is canceled. Canceling it aborts every in-flight HTTP
	// request so workers stop within the network stack's cancellation latency
	// instead of draining their responses.
	dlCtx, cancelDownload := context.WithCancel(ctx)
	defer cancelDownload()

	var downloaded int64

	// Progress reporter goroutine: it is always stopped and joined before
	// downloadParallel returns, so no writer outlives the download.
	stopReporter := make(chan struct{})
	reporterDone := make(chan struct{})
	go func() {
		defer close(reporterDone)
		t := time.NewTicker(progressInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				d := atomic.LoadInt64(&downloaded)
				owner.report(float64(d) / float64(totalSize) * 100)
			case <-stopReporter:
				return
			case <-dlCtx.Done():
				return
			}
		}
	}()

	var wg sync.WaitGroup
	var firstErr error
	var failOnce sync.Once
	recordFailure := func(chunkErr error) {
		failOnce.Do(func() {
			firstErr = chunkErr
			// Unblock all sibling chunks immediately rather than waiting for
			// them to finish their ranges.
			cancelDownload()
		})
	}

	for i := 0; i < numChunks; i++ {
		start := int64(i) * chunkSize
		end := start + chunkSize - 1
		if i == numChunks-1 {
			end = totalSize - 1 // last chunk gets the remainder
		}

		wg.Add(1)
		go func(start, end int64) {
			defer wg.Done()
			if chunkErr := downloadChunk(dlCtx, tmpFile, url, start, end, &downloaded); chunkErr != nil {
				recordFailure(chunkErr)
			}
		}(start, end)
	}

	// Wait for every chunk goroutine to have stopped before closing the file
	// and touching the temporary path (required for safe cleanup on Windows).
	wg.Wait()

	close(stopReporter)
	<-reporterDone
	cancelDownload()

	// Prefer the caller's cancellation as the reported outcome when the parent
	// context went away; otherwise surface the first real chunk failure.
	if ctx.Err() != nil {
		return "", fmt.Errorf("download canceled: %w", ctx.Err())
	}
	if firstErr != nil {
		return "", firstErr
	}

	// Convergence check: every byte of every planned range must have landed.
	if got := atomic.LoadInt64(&downloaded); got != totalSize {
		return "", fmt.Errorf("download incomplete: received %d of %d bytes", got, totalSize)
	}
	if fi, statErr := tmpFile.Stat(); statErr == nil && fi.Size() != totalSize {
		return "", fmt.Errorf("download incomplete: file size %d, expected %d", fi.Size(), totalSize)
	}

	// Close before rename/remove (Windows cannot reliably replace/remove an
	// open file), then atomically publish the complete file.
	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close downloaded file: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", fmt.Errorf("move downloaded file to %q: %w", finalPath, err)
	}
	committed = true
	return finalPath, nil
}

// downloadChunk fetches a byte range and writes it at the correct offset.
func downloadChunk(ctx context.Context, file *os.File, url string, start, end int64, downloaded *int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))

	resp, err := sharedClient.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("chunk range %d-%d canceled: %w", start, end, ctx.Err())
		}
		return fmt.Errorf("chunk request range %d-%d: %w", start, end, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d for range %d-%d", resp.StatusCode, start, end)
	}

	buf := make([]byte, defaultBufSize)
	offset := start

	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := file.WriteAt(buf[:n], offset); wErr != nil {
				return fmt.Errorf("write at offset %d: %w", offset, wErr)
			}
			offset += int64(n)
			atomic.AddInt64(downloaded, int64(n))
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			if ctx.Err() != nil {
				return fmt.Errorf("chunk range %d-%d canceled: %w", start, end, ctx.Err())
			}
			return fmt.Errorf("read chunk range %d-%d: %w", start, end, readErr)
		}
	}
	return nil
}

// runSingleDownload uses a single GET request (fallback when ranges are
// unsupported or the file is below the minimum split size). It follows the
// same lifecycle contract as the parallel path: temp file, atomic publish,
// cleanup on failure/cancel and epoch-guarded progress.
func runSingleDownload(ctx context.Context, finalPath, url string, totalSize int64, owner *progressHandle) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}

	resp, err := sharedClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("download canceled: %w", ctx.Err())
		}
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return "", fmt.Errorf("unexpected status %d for single-stream download", resp.StatusCode)
	}

	tmpFile, tmpPath, err := newTempFile(finalPath)
	if err != nil {
		return "", err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tmpFile.Close()
			removeTempFile(tmpPath)
		}
	}()

	owner.report(0)

	buf := make([]byte, defaultBufSize)
	var downloaded int64

	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := tmpFile.Write(buf[:n]); wErr != nil {
				return "", fmt.Errorf("write download data: %w", wErr)
			}
			downloaded += int64(n)
			if totalSize > 0 {
				owner.report(float64(downloaded) / float64(totalSize) * 100)
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			if ctx.Err() != nil {
				return "", fmt.Errorf("download canceled: %w", ctx.Err())
			}
			return "", fmt.Errorf("read download body: %w", readErr)
		}
	}

	if ctx.Err() != nil {
		return "", fmt.Errorf("download canceled: %w", ctx.Err())
	}
	if totalSize > 0 && downloaded != totalSize {
		return "", fmt.Errorf("download incomplete: received %d of %d bytes", downloaded, totalSize)
	}

	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close downloaded file: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", fmt.Errorf("move downloaded file to %q: %w", finalPath, err)
	}
	committed = true
	return finalPath, nil
}

// downloadParallel is the legacy internal entry point with the original
// signature. It is retained so code or white-box tests written against the
// baseline package still compile; the public DownloadWithOptions path uses
// runParallelDownload with a single shared owner and settlement point.
func downloadParallel(ctx context.Context, path, url, name string, totalSize int64, numChunks int) (string, error) {
	owner := acquireProgress(name)
	result, err := runParallelDownload(ctx, path, url, totalSize, numChunks, owner)
	if err == nil {
		owner.settleSuccess()
	} else {
		owner.settleFailure()
	}
	return result, err
}

// downloadSingle is the legacy internal entry point with the original
// signature (single-stream fallback). See downloadParallel for the rationale.
func downloadSingle(ctx context.Context, path, url, name string, totalSize int64) (string, error) {
	owner := acquireProgress(name)
	result, err := runSingleDownload(ctx, path, url, totalSize, owner)
	if err == nil {
		owner.settleSuccess()
	} else {
		owner.settleFailure()
	}
	return result, err
}

// --- progress tracking (thread-safe, generation-aware) ---

// setProgress sets the raw percentage for name without generation checks.
// It is retained for backward compatibility; Download reports through the
// epoch-aware progressHandle internally.
func setProgress(name string, pct float64) {
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	progressMu.Lock()
	downloadProgress[name] = pct
	progressMu.Unlock()
}

// GetDownloadProgressList returns a snapshot of current download percentages.
func GetDownloadProgressList() map[string]float64 {
	progressMu.RLock()
	defer progressMu.RUnlock()
	cp := make(map[string]float64, len(downloadProgress))
	for k, v := range downloadProgress {
		cp[k] = v
	}
	return cp
}

// GetDownloadProgress returns the current download percentage for name.
func GetDownloadProgress(name string) float64 {
	progressMu.RLock()
	defer progressMu.RUnlock()
	return downloadProgress[name]
}

// ClearProgressList clears the download progress list.
func ClearProgressList() {
	progressMu.Lock()
	downloadProgress = make(map[string]float64)
	progressMu.Unlock()
}

// DeleteElementFromProgressList removes an item from the progress list.
func DeleteElementFromProgressList(name string) {
	progressMu.Lock()
	delete(downloadProgress, name)
	progressMu.Unlock()
}
