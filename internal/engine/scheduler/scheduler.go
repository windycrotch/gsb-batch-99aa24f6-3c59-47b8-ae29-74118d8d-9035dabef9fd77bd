// Package scheduler coordinates reusable range fetches for sparse cache misses.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/tgdrive/varc/internal/engine/chunkstream"
	"github.com/tgdrive/varc/internal/engine/ioerrors"
	"github.com/tgdrive/varc/internal/engine/objectio"
	"github.com/tgdrive/varc/internal/engine/streambuf"
	"github.com/tgdrive/varc/ranges"
)

const (
	maxDownloaderIdleTime    = 5 * time.Second
	maxSkipBytes             = 1024 * 1024
	backgroundKickerInterval = 5 * time.Second
	maxErrorCount            = 10
	minWindow                = 1024 * 1024
	// coalesceDelay is the quiet join window during which concurrent misses
	// for adjacent/overlapping ranges are merged into one fetch group. The
	// timer is reset on every join, so a tight burst flushes shortly after
	// its last arrival; the window is long enough to absorb scheduler and
	// Open-path scheduling spread under the race detector on a loaded host.
	// It only delays the first fetch of a brand-new region; requests that can
	// attach to an already running downloader are served immediately.
	coalesceDelay = 25 * time.Millisecond
)

// errDownloadersClosed is delivered to waiters whose coordinator is torn down
// before their range was fully cached. Callers must never treat a closed
// coordinator as a successful (possibly zero-filled) read.
var errDownloadersClosed = errors.New("scheduler: range downloaders closed")

// ErrDownloadersClosed is the exported form of errDownloadersClosed so the cache
// layer can retry a read when a coordinator was torn down under it.
var ErrDownloadersClosed = errDownloadersClosed

type Item interface {
	FindMissing(r ranges.Range) (outr ranges.Range)
	HasRange(r ranges.Range) bool
	WriteAtNoOverwrite(b []byte, off int64) (n int, skipped int, err error)
}

type Config struct {
	ChunkSize      int64
	ChunkSizeLimit int64
	ChunkStreams   int
	ReadAhead      int64
}

type Downloaders struct {
	ctx    context.Context
	cancel context.CancelFunc
	item   Item
	opt    *Config
	src    objectio.Object
	remote string
	wg     sync.WaitGroup

	mu         sync.Mutex
	dls        []*downloader
	waiters    []waiter
	groups     []*coalesceGroup
	closed     bool
	errorCount int
	lastErr    error
}

type waiter struct {
	r       ranges.Range
	errChan chan<- error
}

// coalesceGroup accumulates concurrent missing ranges that belong to one
// adjacent/overlapping component. Its union is fetched by a single downloader
// once the coalesce timer fires (or the group is folded into an active one).
type coalesceGroup struct {
	union    ranges.Range
	timer    *time.Timer
	canceled bool
}

type downloader struct {
	dls  *Downloaders
	quit chan struct{}
	wg   sync.WaitGroup
	kick chan struct{}

	mu        sync.Mutex
	start     int64
	offset    int64
	maxOffset int64
	in        *downloadInput
	skipped   int64
	_closed   bool
	stop      bool
}

type downloadInput struct {
	raw   io.ReadCloser
	async *streambuf.Reader
}

func newDownloadInput(ctx context.Context, raw io.ReadCloser, size, bufferSize int64) *downloadInput {
	in := &downloadInput{raw: raw}
	var buffers int
	if size >= bufferSize || size == -1 {
		buffers = int(bufferSize / streambuf.BufferSize)
	} else {
		buffers = int(size / streambuf.BufferSize)
	}
	if buffers > 0 {
		if async, err := streambuf.New(ctx, raw, buffers); err == nil {
			in.async = async
		}
	}
	return in
}

func (in *downloadInput) HasBuffer() bool { return in.async != nil }

func (in *downloadInput) StopBuffering() {
	if in.async != nil {
		in.async.StopBuffering()
	}
}

func (in *downloadInput) WriteTo(w io.Writer) (int64, error) {
	if in.async != nil {
		return in.async.WriteTo(w)
	}
	if wt, ok := in.raw.(io.WriterTo); ok {
		return wt.WriteTo(w)
	}
	return io.Copy(w, in.raw)
}

func (in *downloadInput) Close() error {
	if in.async != nil {
		return in.async.Close()
	}
	return in.raw.Close()
}

func New(ctx context.Context, item Item, opt *Config, remote string, src objectio.Object) *Downloaders {
	if src == nil {
		panic("internal error: newDownloaders called with nil src object")
	}
	ctx, cancel := context.WithCancel(ctx)
	dls := &Downloaders{ctx: ctx, cancel: cancel, item: item, opt: opt, src: src, remote: remote}
	dls.wg.Go(func() {
		ticker := time.NewTicker(backgroundKickerInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := dls.kickWaiters(); err != nil {
				}
			case <-ctx.Done():
				return
			}
		}
	})
	return dls
}

func (dls *Downloaders) _countErrors(n int64, err error) {
	if err == nil && n != 0 {
		if dls.errorCount != 0 {
			dls.errorCount = 0
			dls.lastErr = nil
		}
		return
	}
	if err != nil {
		dls.errorCount++
		dls.lastErr = err
	}
}

func (dls *Downloaders) countErrors(n int64, err error) {
	dls.mu.Lock()
	dls._countErrors(n, err)
	dls.mu.Unlock()
}

func (dls *Downloaders) _newDownloader(r ranges.Range) (dl *downloader, err error) {
	dl = &downloader{
		kick:      make(chan struct{}, 1),
		quit:      make(chan struct{}),
		dls:       dls,
		start:     r.Pos,
		offset:    r.Pos,
		maxOffset: r.End(),
	}
	if err = dl.open(dl.offset); err != nil {
		_ = dl.close(err)
		return nil, fmt.Errorf("failed to open downloader: %w", err)
	}
	dls.dls = append(dls.dls, dl)
	dl.wg.Go(func() {
		n, err := dl.download()
		_ = dl.close(err)
		dl.dls.countErrors(n, err)
		if err != nil {
		}
		if err = dl.dls.kickWaiters(); err != nil {
		}
	})
	return dl, nil
}

func (dls *Downloaders) _removeClosed() {
	newDownloaders := dls.dls[:0]
	for _, dl := range dls.dls {
		if !dl.closed() {
			newDownloaders = append(newDownloaders, dl)
		}
	}
	dls.dls = newDownloaders
}

func (dls *Downloaders) Close(inErr error) (err error) {
	dls.cancel()
	dls.mu.Lock()
	defer dls.mu.Unlock()
	dls._removeClosed()
	dls.closed = true
	for _, g := range dls.groups {
		g.canceled = true
		if g.timer != nil {
			g.timer.Stop()
		}
	}
	dls.groups = nil
	for _, dl := range dls.dls {
		dls.mu.Unlock()
		closeErr := dl.stopAndClose(inErr)
		dls.mu.Lock()
		if closeErr != nil && err == nil {
			err = closeErr
		}
	}
	dls.mu.Unlock()
	dls.wg.Wait()
	dls.mu.Lock()
	dls.dls = nil
	dls._dispatchWaiters()
	// A teardown with no explicit error (quota reset, handle release, cache
	// close) must not wake still-unsatisfied waiters with nil: that would let
	// callers read zero-filled holes from the replaced sparse file.
	if inErr == nil {
		inErr = errDownloadersClosed
	}
	dls._closeWaiters(inErr)
	return err
}

func (dls *Downloaders) Download(r ranges.Range) (err error) {
	dls.mu.Lock()
	errChan := make(chan error)
	waiter := waiter{r: r, errChan: errChan}
	if err = dls._ensureDownloader(r); err != nil {
		dls.mu.Unlock()
		return err
	}
	dls.waiters = append(dls.waiters, waiter)
	dls.mu.Unlock()
	return <-errChan
}

func (dls *Downloaders) _closeWaiters(err error) {
	for _, waiter := range dls.waiters {
		waiter.errChan <- err
	}
	dls.waiters = nil
}

func (dls *Downloaders) _ensureDownloader(r ranges.Range) (err error) {
	window := objectio.GetConfig(dls.ctx).BufferSize
	if window < minWindow {
		window = minWindow
	}
	if dls.opt.ReadAhead > 0 {
		r.Size += dls.opt.ReadAhead
	}
	r = dls.item.FindMissing(r)
	startNew := true
	if r.IsEmpty() {
		rWindow := r
		rWindow.Size += window
		rWindowClipped := dls.item.FindMissing(rWindow)
		if rWindowClipped.IsEmpty() {
			startNew = false
			r.Pos = rWindow.End()
		} else {
			r.Pos = rWindowClipped.Pos
		}
		r.Size = 0
	}
	dls._removeClosed()
	// Reuse a fetcher whose committed coverage (or live write frontier,
	// whichever reaches farther) covers the request. The committed end is
	// stable while the stream is catching up, which keeps a concurrent burst
	// from spawning one downloader per goroutine.
	if dls.attachToActiveDownloaderLocked(r, window) {
		return nil
	}
	if !startNew {
		return nil
	}
	if r.Size == 0 {
		return nil
	}
	// No running fetcher covers the range. Merge concurrent siblings into one
	// fetch group instead of starting a downloader per miss; the group is
	// flushed by its timer once the burst has had a chance to join.
	dls.addCoalesceGroup(r, window)
	return nil
}

// attachToActiveDownloaderLocked assigns r to an existing downloader whose
// committed target range or live write frontier reaches it. It returns true
// when an attachment (and kick) was made. Callers must hold dls.mu.
func (dls *Downloaders) attachToActiveDownloaderLocked(r ranges.Range, window int64) bool {
	for _, dl := range dls.dls {
		start, offset := dl.getRange()
		frontier := offset + window
		if coverEnd := dl.coverageEnd(); coverEnd+window > frontier {
			frontier = coverEnd + window
		}
		if r.Pos >= start && r.Pos < frontier {
			dl.setRange(r)
			return true
		}
	}
	return false
}

// addCoalesceGroup merges r into a pending group whose span is connected by
// overlap, adjacency, or the reuse gap, or creates a new group. Merging
// resets the flush timer so a steady burst is collected as one union. Callers
// must hold dls.mu.
func (dls *Downloaders) addCoalesceGroup(r ranges.Range, gap int64) {
	for _, g := range dls.groups {
		if g.canceled {
			continue
		}
		if r.Pos <= g.union.End()+gap && r.End() >= g.union.Pos-gap {
			pos := min(g.union.Pos, r.Pos)
			end := max(g.union.End(), r.End())
			g.union.Pos = pos
			g.union.Size = end - pos
			if g.timer != nil {
				g.timer.Stop()
				g.timer.Reset(coalesceDelay)
			}
			return
		}
	}
	g := &coalesceGroup{union: r}
	g.timer = time.AfterFunc(coalesceDelay, func() { dls.flushCoalesceGroup(g) })
	dls.groups = append(dls.groups, g)
}

// flushCoalesceGroup starts the single downloader for a coalesced component.
// The timer callback runs without dls.mu; it acquires it here.
func (dls *Downloaders) flushCoalesceGroup(g *coalesceGroup) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	if g.canceled || dls.closed {
		return
	}
	for i, pg := range dls.groups {
		if pg == g {
			dls.groups = append(dls.groups[:i], dls.groups[i+1:]...)
			break
		}
	}
	r := g.union
	if r.IsEmpty() {
		return
	}
	window := objectio.GetConfig(dls.ctx).BufferSize
	if window < minWindow {
		window = minWindow
	}
	// A peer group may have flushed a covering downloader while this group was
	// accumulating; fold the settled span into it instead of issuing a
	// duplicate upstream fetch.
	if dls.attachToActiveDownloaderLocked(r, window) {
		return
	}
	if _, err := dls._newDownloader(r); err != nil {
		dls._countErrors(0, err)
		// Mirror kickWaiters' recovery without re-locking: dispatch anything
		// now satisfiable and re-queue the rest for another fetch attempt.
		dls._dispatchWaiters()
		for _, waiter := range dls.waiters {
			_ = dls._ensureDownloader(waiter.r)
		}
	}
}

func (dls *Downloaders) EnsureDownloader(r ranges.Range) (err error) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	return dls._ensureDownloader(r)
}

func (dls *Downloaders) _dispatchWaiters() {
	if len(dls.waiters) == 0 {
		return
	}
	newWaiters := dls.waiters[:0]
	for _, waiter := range dls.waiters {
		r := waiter.r
		r.Clip(dls.src.Size())
		if dls.item.HasRange(r) {
			waiter.errChan <- nil
		} else {
			newWaiters = append(newWaiters, waiter)
		}
	}
	dls.waiters = newWaiters
}

func (dls *Downloaders) kickWaiters() (err error) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	dls._dispatchWaiters()
	if len(dls.waiters) == 0 {
		return nil
	}
	for _, waiter := range dls.waiters {
		err = dls._ensureDownloader(waiter.r)
		if err != nil {
		}
	}
	if ioerrors.IsNoSpace(dls.lastErr) {
		dls._closeWaiters(dls.lastErr)
		return dls.lastErr
	}
	if dls.errorCount > maxErrorCount {
		dls._closeWaiters(dls.lastErr)
		return dls.lastErr
	}
	return nil
}

func (dl *downloader) Write(p []byte) (n int, err error) {
	defer func() {
		if n <= 0 {
			return
		}
		if waitErr := dl.dls.kickWaiters(); waitErr != nil {
			if err == nil {
				err = waitErr
			}
		}
	}()
	dl.mu.Lock()
	defer dl.mu.Unlock()
loop:
	for dl.offset >= dl.maxOffset {
		timeout := time.NewTimer(maxDownloaderIdleTime)
		dl.mu.Unlock()
		select {
		case <-dl.quit:
			dl.mu.Lock()
			timeout.Stop()
			break loop
		case <-dl.kick:
			dl.mu.Lock()
			timeout.Stop()
		case <-timeout.C:
			dl.mu.Lock()
			if !dl.stop {
				dl._stop()
			}
			break loop
		}
	}
	n, skipped, err := dl.dls.item.WriteAtNoOverwrite(p, dl.offset)
	if skipped == n {
		dl.skipped += int64(skipped)
	} else {
		dl.skipped = 0
	}
	dl.offset += int64(n)
	if !dl.stop && dl.skipped > maxSkipBytes {
		dl._stop()
	}
	if dl.stop && !dl.in.HasBuffer() {
		err = streambuf.ErrorStreamAbandoned
	}
	return n, err
}

func (dl *downloader) open(offset int64) (err error) {
	size := dl.dls.src.Size()
	if size < 0 {
		return errors.New("can't open unknown sized file")
	}
	in0 := chunkstream.New(dl.dls.ctx, dl.dls.src, dl.dls.opt.ChunkSize, dl.dls.opt.ChunkSizeLimit, dl.dls.opt.ChunkStreams)
	if _, err = in0.Seek(offset, 0); err != nil {
		return fmt.Errorf("cache reader: failed to open source: %w", err)
	}
	dl.in = newDownloadInput(dl.dls.ctx, in0, size, objectio.GetConfig(dl.dls.ctx).BufferSize)
	dl.offset = offset
	return nil
}

func (dl *downloader) close(_ error) (err error) {
	checkErr := func(e error) {
		if e == nil || errors.Is(err, streambuf.ErrorStreamAbandoned) {
			return
		}
		err = e
	}
	dl.mu.Lock()
	if dl.in != nil {
		checkErr(dl.in.Close())
		dl.in = nil
	}
	dl._closed = true
	dl.mu.Unlock()
	return nil
}

func (dl *downloader) closed() bool {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl._closed
}

func (dl *downloader) _stop() {
	if dl.stop {
		return
	}
	dl.stop = true
	close(dl.quit)
	if dl.in != nil {
		dl.in.StopBuffering()
	}
}

func (dl *downloader) stopAndClose(inErr error) (err error) {
	dl.mu.Lock()
	dl._stop()
	dl.mu.Unlock()
	dl.wg.Wait()
	return dl.close(inErr)
}

func (dl *downloader) download() (n int64, err error) {
	n, err = dl.in.WriteTo(dl)
	if err != nil && !errors.Is(err, streambuf.ErrorStreamAbandoned) {
		return n, fmt.Errorf("cache reader: failed to write cached bytes: %w", err)
	}
	return n, nil
}

func (dl *downloader) setRange(r ranges.Range) {
	dl.mu.Lock()
	maxOffset := r.End()
	if maxOffset > dl.maxOffset {
		dl.maxOffset = maxOffset
	}
	dl.mu.Unlock()
	select {
	case dl.kick <- struct{}{}:
	default:
	}
}

func (dl *downloader) getRange() (start, offset int64) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.start, dl.offset
}

// coverageEnd returns the exclusive end of the range this downloader has been
// asked to fetch (its monotonic committed maxOffset).
func (dl *downloader) coverageEnd() int64 {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.maxOffset
}
