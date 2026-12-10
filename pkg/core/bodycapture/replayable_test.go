package bodycapture

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
)

func TestReplayableBodySmallFullyInMemoryAndReplays(t *testing.T) {
	content := strings.Repeat("a", 1024)
	capture := &CapturedBody{}

	rb, err := NewReplayableBody(io.NopCloser(strings.NewReader(content)), capture)
	if err != nil {
		t.Fatalf("NewReplayableBody: %v", err)
	}

	if rb.Size() != int64(len(content)) {
		t.Fatalf("size = %d, want %d", rb.Size(), len(content))
	}
	if rb.source == nil {
		t.Fatal("source not set")
	}
	if _, isMemory := rb.source.(*memorySource); !isMemory {
		t.Fatalf("small body must use memory source, got %T", rb.source)
	}

	// First read consumes the current reader and populates the capture.
	got, err := io.ReadAll(rb)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != content {
		t.Fatal("first read did not return full body")
	}
	if capture.String() != content {
		t.Fatal("capture not populated on first read")
	}
	if err := rb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReplayableBodyGetBodyProducesIndependentCopies(t *testing.T) {
	content := "replay me fully"
	capture := &CapturedBody{}

	rb, err := NewReplayableBody(io.NopCloser(strings.NewReader(content)), capture)
	if err != nil {
		t.Fatalf("NewReplayableBody: %v", err)
	}
	defer rb.Close()

	for attempt := 0; attempt < 3; attempt++ {
		copyReader, err := rb.GetBody()
		if err != nil {
			t.Fatalf("GetBody attempt %d: %v", attempt, err)
		}
		got, err := io.ReadAll(copyReader)
		if err != nil {
			t.Fatalf("read copy %d: %v", attempt, err)
		}
		if string(got) != content {
			t.Fatalf("copy %d = %q, want %q", attempt, got, content)
		}
		if err := copyReader.Close(); err != nil {
			t.Fatalf("close copy %d: %v", attempt, err)
		}
	}
}

func TestReplayableBodyLargeSpoolsToFileAndReplays(t *testing.T) {
	content := bytes.Repeat([]byte("L"), MemorySpoolLimit+5000)
	capture := &CapturedBody{}

	rb, err := NewReplayableBody(io.NopCloser(bytes.NewReader(content)), capture)
	if err != nil {
		t.Fatalf("NewReplayableBody: %v", err)
	}
	defer rb.Close()

	fileSrc, isFile := rb.source.(*fileSource)
	if !isFile {
		t.Fatalf("large body must spool to file, got %T", rb.source)
	}
	if _, err := os.Stat(fileSrc.path); err != nil {
		t.Fatalf("spool file missing: %v", err)
	}
	if rb.Size() != int64(len(content)) {
		t.Fatalf("size = %d, want %d", rb.Size(), len(content))
	}

	// Full forwarding through the streamed reader.
	got, err := io.ReadAll(rb)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("forwarded %d bytes, want %d", len(got), len(content))
	}

	// Only the prefix is retained, marked truncated.
	if len(capture.Snapshot()) != MaxCapturedBodyBytes || !capture.Truncated() {
		t.Fatalf("capture len=%d truncated=%v", len(capture.Snapshot()), capture.Truncated())
	}

	// Replay after the first full consumption still yields all bytes.
	replay, err := rb.GetBody()
	if err != nil {
		t.Fatalf("GetBody: %v", err)
	}
	replayed, err := io.ReadAll(replay)
	_ = replay.Close()
	if err != nil {
		t.Fatalf("replay read: %v", err)
	}
	if !bytes.Equal(replayed, content) {
		t.Fatalf("replay returned %d bytes, want %d", len(replayed), len(content))
	}

	// Close removes the spool file.
	if err := rb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(fileSrc.path); !os.IsNotExist(err) {
		t.Fatalf("spool file should be removed on Close, stat err=%v", err)
	}
}

func TestReplayableBodyWriteToForwardsAll(t *testing.T) {
	content := bytes.Repeat([]byte("w"), 6000)
	capture := &CapturedBody{}
	rb, err := NewReplayableBody(io.NopCloser(bytes.NewReader(content)), capture)
	if err != nil {
		t.Fatalf("NewReplayableBody: %v", err)
	}
	defer rb.Close()

	var dst bytes.Buffer
	n, err := rb.WriteTo(&dst)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if int(n) != len(content) || !bytes.Equal(dst.Bytes(), content) {
		t.Fatalf("WriteTo forwarded %d bytes, want %d", n, len(content))
	}
	if len(capture.Snapshot()) != MaxCapturedBodyBytes {
		t.Fatalf("capture len=%d, want %d", len(capture.Snapshot()), MaxCapturedBodyBytes)
	}
}

func TestReplayableBodyExactlyAtThresholdStaysInMemory(t *testing.T) {
	content := bytes.Repeat([]byte("m"), MemorySpoolLimit)
	capture := &CapturedBody{}
	rb, err := NewReplayableBody(io.NopCloser(bytes.NewReader(content)), capture)
	if err != nil {
		t.Fatalf("NewReplayableBody: %v", err)
	}
	defer rb.Close()

	if _, isMemory := rb.source.(*memorySource); !isMemory {
		t.Fatalf("body exactly at threshold must stay in memory, got %T", rb.source)
	}
}
