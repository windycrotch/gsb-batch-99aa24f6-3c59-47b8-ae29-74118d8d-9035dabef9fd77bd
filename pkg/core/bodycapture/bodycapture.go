// Package bodycapture provides streaming I/O wrappers that transparently
// forward every byte they wrap while retaining a bounded prefix for logging.
// At most MaxCapturedBodyBytes are ever buffered per body, so bodies larger
// than 1 MiB never reside in memory as a whole.
package bodycapture

import (
	"io"
)

// MaxCapturedBodyBytes is the maximum number of body bytes retained for
// logging. Everything beyond this prefix is forwarded but not buffered.
const MaxCapturedBodyBytes = 4 * 1024 // 4 KiB

// CapturedBody holds the bounded body prefix made available to the logger.
// Values are populated lazily while the body is streamed.
type CapturedBody struct {
	buf       []byte
	truncated bool
}

// Snapshot returns the retained body prefix (at most MaxCapturedBodyBytes).
// The returned slice must not be modified.
func (c *CapturedBody) Snapshot() []byte {
	if c == nil {
		return nil
	}
	return c.buf
}

// String returns the retained body prefix as a string.
func (c *CapturedBody) String() string {
	if c == nil || len(c.buf) == 0 {
		return ""
	}
	return string(c.buf)
}

// Truncated reports whether more bytes were forwarded than retained.
func (c *CapturedBody) Truncated() bool {
	return c != nil && c.truncated
}

// captureWriter buffers at most MaxCapturedBodyBytes of everything written
// to it and discards the rest. It never returns a short write on its own:
// forwarding correctness always takes precedence over capturing.
type captureWriter struct {
	capture *CapturedBody
}

func (w captureWriter) Write(p []byte) (int, error) {
	c := w.capture
	if c == nil {
		return len(p), nil
	}

	remaining := MaxCapturedBodyBytes - len(c.buf)
	switch {
	case remaining <= 0:
		if len(p) > 0 {
			c.truncated = true
		}
	case len(p) <= remaining:
		c.buf = append(c.buf, p...)
	default:
		c.buf = append(c.buf, p[:remaining]...)
		c.truncated = true
	}
	return len(p), nil
}

// NewReader wraps source so that every read is forwarded unchanged while a
// bounded prefix of the stream is captured for logging. The returned reader
// preserves io.WriterTo so that io.Copy stays zero-buffer, and closes source
// exactly once.
func NewReader(source io.ReadCloser, capture *CapturedBody) io.ReadCloser {
	if source == nil || capture == nil {
		return source
	}
	return &reader{
		ReadCloser: source,
		tee:        io.TeeReader(source, captureWriter{capture: capture}),
		source:     source,
		capture:    capture,
	}
}

type reader struct {
	io.ReadCloser
	tee     io.Reader
	source  io.ReadCloser
	capture *CapturedBody
}

func (r *reader) Read(p []byte) (int, error) {
	return r.tee.Read(p)
}

// WriteTo keeps the io.Copy fast path (a single fixed-size buffer, no
// intermediate allocation of the whole body).
func (r *reader) WriteTo(dst io.Writer) (int64, error) {
	if wt, ok := r.source.(io.WriterTo); ok {
		// The source's WriterTo pushes directly to dst; tee it through the
		// capture writer so the bounded prefix is still retained.
		return wt.WriteTo(io.MultiWriter(dst, captureWriter{capture: r.capture}))
	}
	return io.Copy(dst, r.tee)
}

// NewWriteCloser wraps next so that everything written to it is forwarded
// unchanged while a bounded prefix is captured for logging.
func NewWriteCloser(next io.WriteCloser, capture *CapturedBody) io.WriteCloser {
	if next == nil || capture == nil {
		return next
	}
	return &writeCloser{
		Writer: io.MultiWriter(next, captureWriter{capture: capture}),
		next:   next,
	}
}

type writeCloser struct {
	io.Writer
	next io.WriteCloser
}

func (w *writeCloser) Close() error {
	return w.next.Close()
}
