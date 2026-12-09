package zero

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// Tuning constants.
const (
	// sendBufferSize bounds the number of queued outbound packets per
	// connection. A slow consumer fills this and is then disconnected
	// instead of blocking any broadcaster.
	sendBufferSize = 1024
	// messageBufferSize bounds the number of decoded inbound messages
	// waiting to be handled by the business layer.
	messageBufferSize = 256
	// maxPayloadSize guards against malformed length headers that would
	// otherwise cause huge allocations.
	maxPayloadSize = 1 << 20 // 1 MiB
	// writeTimeout bounds a single socket write. A peer that never drains
	// its receive buffer cannot stall the writer goroutine forever.
	writeTimeout = 5 * time.Second
	// sendDrainGrace is the bounded time a sender waits for the writer
	// goroutine to drain a momentarily full queue before declaring the peer
	// a slow consumer and disconnecting it. It absorbs scheduler jitter for
	// healthy peers without ever allowing a caller to block indefinitely.
	sendDrainGrace = 5 * time.Millisecond
)

var (
	// ErrConnClosed is returned when sending on a closed connection.
	ErrConnClosed = errors.New("connection closed")
	// ErrSendBufferFull is returned when the per-connection outbound queue
	// is saturated. The connection is closed at the same time so that a
	// slow client cannot grow memory or block the broadcaster.
	ErrSendBufferFull = errors.New("send buffer full, closing slow client")
	// ErrMessageTooLarge is returned when an inbound frame declares a size
	// above the allowed maximum.
	ErrMessageTooLarge = errors.New("message payload too large")
)

// Conn wraps a raw TCP connection with bounded, non-blocking queuing and a
// single dedicated writer goroutine so that concurrent SendMessage calls can
// never interleave bytes on the wire.
type Conn struct {
	rawConn    net.Conn
	sendCh     chan []byte
	messageCh  chan *Message
	done       chan struct{}
	closeOnce  sync.Once
	doneOnce   sync.Once
	closeMu    sync.Mutex
	closed     bool
	err        error
	hbInterval time.Duration
	hbTimeout  time.Duration
	name       string
}

// NewConn create a new conn. hbInterval controls server->client heartbeat
// frames (0 disables them); hbTimeout is the maximum time a connection may
// stay silent (no data at all received) before it is declared dead (0
// disables the idle timeout).
func NewConn(c net.Conn, hbInterval time.Duration, hbTimeout time.Duration) *Conn {
	return &Conn{
		rawConn:    c,
		sendCh:     make(chan []byte, sendBufferSize),
		messageCh:  make(chan *Message, messageBufferSize),
		done:       make(chan struct{}),
		hbInterval: hbInterval,
		hbTimeout:  hbTimeout,
		name:       c.RemoteAddr().String(),
	}
}

// GetName returns the peer address of the connection.
func (c *Conn) GetName() string {
	return c.name
}

// Done returns a channel closed exactly once when the connection has
// terminated for any reason.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

// Err returns the error that caused the connection to close, or nil.
func (c *Conn) Err() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	return c.err
}

// MessageCh returns the channel of decoded inbound (non-heartbeat) messages.
func (c *Conn) MessageCh() <-chan *Message {
	return c.messageCh
}

// SendMessage enqueues a message for delivery by the writer goroutine.
//
// It never blocks:
//   - on a closed connection it returns ErrConnClosed;
//   - on a saturated outbound queue (slow/dead peer) it disconnects the
//     connection and returns ErrSendBufferFull.
//
// Every successful call enqueues exactly one frame, and the single writer
// drains the queue in order, so each broadcast is delivered at most once and
// in order to every session that remains online.
func (c *Conn) SendMessage(msg *Message) error {
	pkg, err := Encode(msg)
	if err != nil {
		return err
	}
	return c.sendPacket(pkg)
}

// sendPacket enqueues an already encoded frame. It is bounded and never
// blocks indefinitely:
//   - on a closed connection it returns ErrConnClosed;
//   - if the queue is momentarily full it waits up to sendDrainGrace for the
//     writer goroutine to make room (this absorbs scheduler jitter for
//     healthy peers);
//   - if the queue is still full after the grace period the peer is a genuine
//     slow consumer: it is disconnected and ErrSendBufferFull is returned.
//
// Broadcast uses it so the frame is encoded once and shared immutably across
// all sessions.
func (c *Conn) sendPacket(pkg []byte) error {
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return ErrConnClosed
	}
	// Fast path: queue has room, never block.
	select {
	case c.sendCh <- pkg:
		c.closeMu.Unlock()
		return nil
	default:
	}
	c.closeMu.Unlock()

	// Slow path: give the writer a bounded grace window to drain.
	timer := time.NewTimer(sendDrainGrace)
	defer timer.Stop()
	select {
	case c.sendCh <- pkg:
		return nil
	case <-c.done:
		return ErrConnClosed
	case <-timer.C:
	}

	// Still saturated: disconnect the slow/dead peer under the lock so no
	// further sends can succeed.
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return ErrConnClosed
	}
	c.closed = true
	if c.err == nil {
		c.err = ErrSendBufferFull
	}
	c.closeMu.Unlock()
	c.rawConn.Close()
	return ErrSendBufferFull
}

// Close terminates the connection. It is safe to call concurrently and any
// number of times; only the first call records the error and closes the
// socket. The Done channel is closed by the reader goroutine (or here, if the
// reader never started).
func (c *Conn) Close() {
	c.closeWithError(nil)
}

func (c *Conn) closeWithError(err error) {
	c.closeOnce.Do(func() {
		c.closeMu.Lock()
		c.closed = true
		if c.err == nil {
			c.err = err
		}
		c.closeMu.Unlock()
		// Unblocks both readLoop (read deadline/closed socket) and any
		// blocked write in writeLoop immediately.
		_ = c.rawConn.Close()
	})
}

// signalDone closes the Done channel exactly once.
func (c *Conn) signalDone() {
	c.doneOnce.Do(func() {
		close(c.done)
	})
}

// serve runs the read and write loops until the connection terminates, then
// performs all cleanup. The stopCh argument aborts the connection during an
// orderly service shutdown.
func (c *Conn) serve(ctx context.Context, stopCh <-chan struct{}) {
	// Ensure termination always fans out, even if a loop exits in an
	// unexpected way.
	defer c.signalDone()

	go c.writeLoop()
	go func() {
		select {
		case <-stopCh:
			c.closeWithError(nil)
		case <-c.done:
		}
	}()

	c.readLoop(ctx)

	// Reader exited: make sure the writer and the socket go down as well.
	c.closeWithError(nil)
}

// readLoop is the sole reader. It applies an idle timeout when hbTimeout is
// configured: any received bytes (heartbeats included) renew the deadline,
// and a fully silent peer is disconnected once the timeout elapses.
func (c *Conn) readLoop(ctx context.Context) {
	header := make([]byte, 4)
	for {
		select {
		case <-ctx.Done():
			c.closeWithError(ctx.Err())
			return
		default:
		}

		if c.hbTimeout > 0 {
			if err := c.rawConn.SetReadDeadline(time.Now().Add(c.hbTimeout)); err != nil {
				c.closeWithError(err)
				return
			}
		}

		// Length prefix.
		if _, err := io.ReadFull(c.rawConn, header); err != nil {
			c.closeWithError(err)
			return
		}

		dataSize := int32(binary.LittleEndian.Uint32(header))
		if dataSize < 8 || dataSize > maxPayloadSize {
			c.closeWithError(ErrMessageTooLarge)
			return
		}

		// Frame body: msgID(4) + data + checksum(4). The deadline above
		// covers the whole frame, so a peer that stalls mid-frame is caught.
		frame := make([]byte, dataSize)
		if _, err := io.ReadFull(c.rawConn, frame); err != nil {
			c.closeWithError(err)
			return
		}

		msg, err := Decode(frame)
		if err != nil {
			c.closeWithError(err)
			return
		}

		// Heartbeats only refresh liveness; the next loop iteration resets
		// the read deadline.
		if msg.GetID() == MsgHeartbeat {
			continue
		}

		select {
		case c.messageCh <- msg:
		case <-ctx.Done():
			c.closeWithError(ctx.Err())
			return
		}
	}
}

// writeLoop is the sole writer, guaranteeing frame atomicity and ordering.
// It terminates when the socket is closed (the failing write returns an
// error) or the context is cancelled.
func (c *Conn) writeLoop() {
	// A nil ticker channel blocks forever in the select, which cleanly
	// disables server heartbeats when hbInterval == 0.
	var heartbeat <-chan time.Time
	if c.hbInterval > 0 {
		ticker := time.NewTicker(c.hbInterval)
		defer ticker.Stop()
		heartbeat = ticker.C
	}

	for {
		select {
		case pkt := <-c.sendCh:
			if pkt == nil {
				continue
			}
			if err := c.writeAll(pkt); err != nil {
				c.closeWithError(err)
				return
			}
		case <-heartbeat:
			// Heartbeats are best-effort and must never block behind a
			// backlog of real traffic; drop this tick if the queue is full.
			pkt, err := Encode(NewMessage(MsgHeartbeat, nil))
			if err != nil {
				continue
			}
			select {
			case c.sendCh <- pkt:
			default:
			}
		case <-c.done:
			return
		}
	}
}

// writeAll writes the full packet with a bounded deadline.
func (c *Conn) writeAll(pkt []byte) error {
	if err := c.rawConn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	if _, err := io.Copy(c.rawConn, bytes.NewReader(pkt)); err != nil {
		return err
	}
	return nil
}
