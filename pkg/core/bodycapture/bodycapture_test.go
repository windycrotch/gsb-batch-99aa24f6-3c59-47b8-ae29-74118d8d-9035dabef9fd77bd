package bodycapture

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestCaptureReaderSmallBodyFullyRetained(t *testing.T) {
	source := io.NopCloser(strings.NewReader("hello world"))
	cap := &CapturedBody{}

	r := NewReader(source, cap)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "hello world" {
		t.Fatalf("forwarded body = %q, want %q", string(got), "hello world")
	}
	if cap.String() != "hello world" {
		t.Fatalf("captured = %q, want full body", cap.String())
	}
	if cap.Truncated() {
		t.Fatal("small body must not be marked truncated")
	}
}

func TestCaptureReaderLargeBodyTruncatedButFullyForwarded(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefgh"), 2000) // 16 KiB > 4 KiB
	source := io.NopCloser(bytes.NewReader(payload))
	cap := &CapturedBody{}

	r := NewReader(source, cap)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("forwarded %d bytes, want %d", len(got), len(payload))
	}
	if len(cap.Snapshot()) != MaxCapturedBodyBytes {
		t.Fatalf("captured %d bytes, want %d", len(cap.Snapshot()), MaxCapturedBodyBytes)
	}
	if !cap.Truncated() {
		t.Fatal("body beyond capture limit must be marked truncated")
	}
	if !bytes.Equal(cap.Snapshot(), payload[:MaxCapturedBodyBytes]) {
		t.Fatal("captured prefix does not match first bytes of payload")
	}
}

func TestCaptureReaderByteAtATimeReads(t *testing.T) {
	payload := bytes.Repeat([]byte("xy"), MaxCapturedBodyBytes) // 8 KiB
	source := io.NopCloser(bytes.NewReader(payload))
	cap := &CapturedBody{}
	r := NewReader(source, cap)

	buf := make([]byte, 1)
	var forwarded bytes.Buffer
	for {
		n, err := r.Read(buf)
		forwarded.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
	}
	if !bytes.Equal(forwarded.Bytes(), payload) {
		t.Fatalf("forwarded %d bytes, want %d", forwarded.Len(), len(payload))
	}
	if len(cap.Snapshot()) != MaxCapturedBodyBytes || !cap.Truncated() {
		t.Fatalf("capture len=%d truncated=%v, want %d/true", len(cap.Snapshot()), cap.Truncated(), MaxCapturedBodyBytes)
	}
}

func TestCaptureReaderWriteToFastPath(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789"), 1000) // ~10 KiB
	source := io.NopCloser(bytes.NewReader(payload))
	cap := &CapturedBody{}
	r := NewReader(source, cap)

	var dst bytes.Buffer
	if _, ok := r.(io.WriterTo); !ok {
		t.Fatal("wrapped reader should implement io.WriterTo")
	}
	n, err := r.(io.WriterTo).WriteTo(&dst)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if int(n) != len(payload) || !bytes.Equal(dst.Bytes(), payload) {
		t.Fatalf("WriteTo forwarded %d bytes, want %d", n, len(payload))
	}
	if len(cap.Snapshot()) != MaxCapturedBodyBytes || !cap.Truncated() {
		t.Fatalf("capture len=%d truncated=%v", len(cap.Snapshot()), cap.Truncated())
	}
}

func TestCaptureReaderClosesSourceOnce(t *testing.T) {
	base := &closeTrackingReader{data: strings.NewReader("abc")}
	cap := &CapturedBody{}
	r := NewReader(base, cap)
	if _, err := io.ReadAll(r); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if base.closed != 1 {
		t.Fatalf("source closed %d times, want 1", base.closed)
	}
}

func TestNewReaderNilInputs(t *testing.T) {
	if NewReader(nil, &CapturedBody{}) != nil {
		t.Fatal("nil source should return nil")
	}
	rc := io.NopCloser(strings.NewReader("x"))
	if NewReader(rc, nil) != rc {
		t.Fatal("nil capture should return source unchanged")
	}
}

func TestCaptureWriteCloser(t *testing.T) {
	payload := bytes.Repeat([]byte("w"), MaxCapturedBodyBytes+10)
	var dst bytes.Buffer
	cap := &CapturedBody{}
	wc := NewWriteCloser(nopWriteCloser(&dst), cap)

	n, err := wc.Write(payload)
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if n != len(payload) {
		t.Fatalf("wrote %d, want %d", n, len(payload))
	}
	if !bytes.Equal(dst.Bytes(), payload) {
		t.Fatal("not all bytes forwarded to underlying writer")
	}
	if len(cap.Snapshot()) != MaxCapturedBodyBytes || !cap.Truncated() {
		t.Fatalf("capture len=%d truncated=%v", len(cap.Snapshot()), cap.Truncated())
	}
}

type closeTrackingReader struct {
	data   io.Reader
	closed int
}

func (c *closeTrackingReader) Read(p []byte) (int, error) { return c.data.Read(p) }
func (c *closeTrackingReader) Close() error {
	c.closed++
	return nil
}

type nopCloserWriter struct {
	io.Writer
}

func (nopCloserWriter) Close() error { return nil }

func nopWriteCloser(w io.Writer) io.WriteCloser { return nopCloserWriter{w} }
