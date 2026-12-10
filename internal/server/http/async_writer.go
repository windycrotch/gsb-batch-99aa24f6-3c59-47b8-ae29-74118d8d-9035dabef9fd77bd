package http

import (
	"io"
	"os"
	"sync"
	"time"
)

// asyncLogWriter batches Fiber access-log lines and writes them from a single
// background goroutine.
//
// The default Fiber logger writes every request line synchronously to
// os.Stdout inside the request chain, which puts a file/pipe write syscall on
// the latency path and, when many handlers write concurrently to the same
// shared handle, can interleave/corrupt lines. This writer makes the per-request
// cost a bounded channel enqueue; the flusher goroutine serialises and batches
// the actual writes. When the buffer is full (extreme log volume) lines are
// dropped instead of applying back-pressure to business requests.
//
// Close drains queued lines and stops the flusher; it is called from
// FiberServer.Stop so graceful shutdown does not lose the final access logs.
type asyncLogWriter struct {
	out  io.Writer
	ch   chan []byte
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func newAsyncLogWriter(out io.Writer, bufferSize int) *asyncLogWriter {
	if out == nil {
		out = os.Stdout
	}
	if bufferSize <= 0 {
		bufferSize = 4096
	}
	w := &asyncLogWriter{
		out:  out,
		ch:   make(chan []byte, bufferSize),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	go w.loop()
	return w
}

// Write implements io.Writer. The returned count is always len(p) so the
// Fiber logger considers the write successful even when a line is dropped due
// to a full buffer.
func (w *asyncLogWriter) Write(p []byte) (int, error) {
	cp := make([]byte, len(p))
	copy(cp, p)
	select {
	case w.ch <- cp:
	default:
		// Drop the access-log line under overload; never block a request.
	}
	return len(p), nil
}

func (w *asyncLogWriter) loop() {
	defer close(w.done)

	batch := make([][]byte, 0, 256)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	flush := func() {
		for _, line := range batch {
			_, _ = w.out.Write(line)
		}
		batch = batch[:0]
	}

	for {
		select {
		case line := <-w.ch:
			batch = append(batch, line)
			if len(batch) >= 256 {
				flush()
			}
		case <-ticker.C:
			if len(batch) > 0 {
				flush()
			}
		case <-w.stop:
			// Drain everything already enqueued before exiting.
			for {
				select {
				case line := <-w.ch:
					batch = append(batch, line)
				default:
					flush()
					return
				}
			}
		}
	}
}

// Close signals the flusher to drain and waits for it to finish. Safe to call
// multiple times.
func (w *asyncLogWriter) Close() {
	w.once.Do(func() { close(w.stop) })
	<-w.done
}
