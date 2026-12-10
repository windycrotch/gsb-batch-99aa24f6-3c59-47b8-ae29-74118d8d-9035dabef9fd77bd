package bodycapture

import (
	"bytes"
	"io"
	"os"
)

// MemorySpoolLimit is the largest body buffered fully in memory to support
// transport-level retries. Larger bodies are spooled to a temporary file so
// they never reside whole in the resident set.
const MemorySpoolLimit = 1024 * 1024 // 1 MiB

// replaySource abstracts the stored body regardless of where it lives.
type replaySource interface {
	// Reader returns a fresh reader over the complete body.
	Reader() io.Reader
	// Size returns the total number of stored bytes.
	Size() int64
	// Cleanup releases any backing resource (for example a temp file).
	Cleanup() error
}

// memorySource keeps a small body in a byte slice.
type memorySource struct {
	data []byte
}

func (s *memorySource) Reader() io.Reader { return bytes.NewReader(s.data) }
func (s *memorySource) Size() int64       { return int64(len(s.data)) }
func (s *memorySource) Cleanup() error    { return nil }

// fileSource spools a large body to a temporary file.
type fileSource struct {
	path string
	size int64
}

func (s *fileSource) Reader() io.Reader {
	f, err := os.Open(s.path)
	if err != nil {
		return errReader{err: err}
	}
	return f
}

func (s *fileSource) Size() int64    { return s.size }
func (s *fileSource) Cleanup() error { return os.Remove(s.path) }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// ReplayableBody is an io.ReadCloser that forwards its source unchanged while
// capturing a bounded prefix, and can produce fresh, independently-captured
// copies of the body through GetBody. Bodies up to MemorySpoolLimit stay in
// memory; larger ones are streamed to a temporary file so the whole body never
// occupies the resident set.
type ReplayableBody struct {
	source  replaySource
	capture *CapturedBody
	current io.ReadCloser
}

// NewReplayableBody consumes body fully (spooling to memory or a temp file),
// captures its bounded prefix and returns a body whose GetBody yields fresh
// replayable copies. The original body is closed.
func NewReplayableBody(body io.ReadCloser, capture *CapturedBody) (*ReplayableBody, error) {
	source, err := spool(body)
	if err != nil {
		return nil, err
	}
	rb := &ReplayableBody{source: source, capture: capture}
	rb.current = rb.newCapturedReader()
	return rb, nil
}

// spool drains body into memory until MemorySpoolLimit, then transparently
// switches to a temp file for the remainder.
func spool(body io.ReadCloser) (replaySource, error) {
	defer body.Close()

	writer := newSpoolWriter()
	if _, err := io.Copy(writer, body); err != nil {
		writer.cleanup()
		return nil, err
	}
	return writer.source()
}

// spoolWriter accumulates a body in memory and spills to a temp file as soon
// as MemorySpoolLimit would be exceeded, so large bodies never reside whole in
// the resident set.
type spoolWriter struct {
	buf  bytes.Buffer
	file *os.File
	size int64
}

func newSpoolWriter() *spoolWriter {
	return &spoolWriter{}
}

func (w *spoolWriter) Write(p []byte) (int, error) {
	if w.file == nil && int64(w.buf.Len())+int64(len(p)) > MemorySpoolLimit {
		if err := w.spill(); err != nil {
			return 0, err
		}
	}

	if w.file != nil {
		n, err := w.file.Write(p)
		w.size += int64(n)
		return n, err
	}

	n, _ := w.buf.Write(p) // bytes.Buffer.Write never errors
	w.size += int64(n)
	return n, nil
}

// spill moves everything buffered so far into a fresh temporary file.
func (w *spoolWriter) spill() error {
	f, err := os.CreateTemp("", "restinthemiddle-body-*.tmp")
	if err != nil {
		return err
	}
	if _, err := f.Write(w.buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return err
	}
	w.file = f
	w.buf.Reset()
	return nil
}

func (w *spoolWriter) source() (replaySource, error) {
	if w.file != nil {
		path := w.file.Name()
		if err := w.file.Close(); err != nil {
			_ = os.Remove(path)
			return nil, err
		}
		return &fileSource{path: path, size: w.size}, nil
	}
	return &memorySource{data: w.buf.Bytes()}, nil
}

func (w *spoolWriter) cleanup() {
	if w.file != nil {
		_ = w.file.Close()
		_ = os.Remove(w.file.Name())
	}
}

// newCapturedReader returns a fresh reader over the body that forwards every
// byte while populating a shared bounded capture.
func (rb *ReplayableBody) newCapturedReader() io.ReadCloser {
	r := rb.source.Reader()
	if rc, ok := r.(io.ReadCloser); ok {
		return NewReader(rc, rb.capture)
	}
	// bytes.Reader is not a ReadCloser; wrap it.
	return NewReader(io.NopCloser(r), rb.capture)
}

// Read implements io.Reader.
func (rb *ReplayableBody) Read(p []byte) (int, error) {
	return rb.current.Read(p)
}

// Close closes the current reader and releases the backing store.
func (rb *ReplayableBody) Close() error {
	err := rb.current.Close()
	if cleanupErr := rb.source.Cleanup(); err == nil {
		err = cleanupErr
	}
	return err
}

// WriteTo preserves the io.Copy zero-allocation fast path.
func (rb *ReplayableBody) WriteTo(dst io.Writer) (int64, error) {
	if wt, ok := rb.current.(io.WriterTo); ok {
		return wt.WriteTo(dst)
	}
	return io.Copy(dst, rb.current)
}

// GetBody returns a fresh, replayable copy of the body. Each copy forwards
// every byte and feeds the same bounded capture. The returned reader must be
// closed by the caller.
func (rb *ReplayableBody) GetBody() (io.ReadCloser, error) {
	return rb.newCapturedReader(), nil
}

// Size reports the total body size in bytes.
func (rb *ReplayableBody) Size() int64 { return rb.source.Size() }
