package join

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WAL frame magic and version. Frames are self-delimiting so a torn tail from
// a hard kill is detected by CRC/length and ignored during replay.
const (
	walMagic   = "KJF1"
	walVersion = 1
)

var errBadFrame = errors.New("join: corrupt WAL frame")

// Frame is the durable unit of the consistency protocol.
//
// A commit frame atomically records, for one processed batch:
//   - Checkpoints: the highest durable input offset per "topic\x00partition";
//   - Entries: the join-state entries inserted by the batch;
//   - Outputs: the produced results in pending-delivery state.
//
// An ack frame records Output IDs whose downstream publish was acknowledged.
type Frame struct {
	Type        string           `json:"type"` // "commit" | "ack"
	Seq         uint64           `json:"seq"`
	Checkpoints map[string]int64 `json:"cp,omitempty"`
	Entries     []Entry          `json:"entries,omitempty"`
	Outputs     []Result         `json:"outputs,omitempty"`
	AckIDs      []string         `json:"ack,omitempty"`
}

// WAL is an append-only framed log. Every Append opens the file, writes one
// complete frame and fsyncs it before closing, so a committed frame survives
// process termination and the open/close-per-commit design leaves no file
// handle for the OS to hold across tests/restarts.
type WAL struct {
	path string
	mu   sync.Mutex
	seq  uint64
}

// OpenWAL opens (creating if needed) the WAL at path and returns it.
func OpenWAL(path string) (*WAL, error) {
	if path == "" {
		return nil, fmt.Errorf("join: WAL path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create WAL directory: %w", err)
	}
	// Verify writability / existence without holding a handle.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open WAL %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return &WAL{path: path}, nil
}

// Path returns the WAL file path.
func (w *WAL) Path() string { return w.path }

// Append serializes, frames, writes and syncs one frame. It returns the frame
// sequence assigned.
func (w *WAL) Append(f Frame) (uint64, error) {
	payload, err := json.Marshal(f)
	if err != nil {
		return 0, fmt.Errorf("marshal WAL frame: %w", err)
	}
	frame := make([]byte, 0, len(walMagic)+4+len(payload)+4)
	frame = append(frame, walMagic...)
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(payload)))
	frame = append(frame, lb[:]...)
	frame = append(frame, payload...)
	var cb [4]byte
	binary.BigEndian.PutUint32(cb[:], crc32.ChecksumIEEE(payload))
	frame = append(frame, cb[:]...)

	w.mu.Lock()
	defer w.mu.Unlock()

	w.seq++
	seq := w.seq

	fh, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return 0, fmt.Errorf("open WAL for append: %w", err)
	}
	if err := writeFull(fh, frame); err != nil {
		_ = fh.Close()
		return 0, fmt.Errorf("write WAL frame: %w", err)
	}
	if err := fh.Sync(); err != nil {
		_ = fh.Close()
		return 0, fmt.Errorf("sync WAL: %w", err)
	}
	if err := fh.Close(); err != nil {
		return 0, err
	}
	return seq, nil
}

func writeFull(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// Replay reads all valid frames from the beginning and invokes fn in order.
// A truncated/corrupt trailing frame (the expected signature of a hard kill
// mid-append) stops replay cleanly; earlier frames are all durable.
func (w *WAL) Replay(fn func(Frame)) error {
	f, err := os.Open(w.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	for {
		var header [8]byte
		n, err := io.ReadFull(f, header[:])
		if err == io.EOF && n == 0 {
			return nil
		}
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return nil // torn header at tail
		}
		if err != nil {
			return err
		}
		if string(header[:4]) != walMagic {
			return fmt.Errorf("%w: bad magic", errBadFrame)
		}
		payloadLen := binary.BigEndian.Uint32(header[4:8])
		if payloadLen == 0 || payloadLen > maxFrameBytes {
			return fmt.Errorf("%w: bad payload length %d", errBadFrame, payloadLen)
		}
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			return nil // torn payload at tail
		}
		var crcBuf [4]byte
		if _, err := io.ReadFull(f, crcBuf[:]); err != nil {
			return nil // torn CRC at tail
		}
		if binary.BigEndian.Uint32(crcBuf[:]) != crc32.ChecksumIEEE(payload) {
			return fmt.Errorf("%w: crc mismatch", errBadFrame)
		}
		var fr Frame
		if err := json.Unmarshal(payload, &fr); err != nil {
			return fmt.Errorf("%w: %v", errBadFrame, err)
		}
		fn(fr)
	}
}

// maxFrameBytes bounds a single frame at 256 MiB (generous; batches are
// normally hundreds of records). It protects replay from a corrupt length.
const maxFrameBytes = 256 << 20
