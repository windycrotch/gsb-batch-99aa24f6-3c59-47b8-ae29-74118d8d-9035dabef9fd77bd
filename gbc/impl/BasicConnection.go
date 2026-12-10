// MIT License
//
// Copyright (conn) 2018 dualface
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package impl

import (
    "fmt"
    "net"
    "sync"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
)

const (
    readBufferSize = 1024 * 4 // 4KB

    // sendQueueSize bounds the per-connection outbound queue. Broadcasts
    // enqueue frames here; a dedicated writer goroutine per connection
    // serializes them onto the socket in FIFO order.
    sendQueueSize = 256

    // writeTimeout bounds a single socket write so a stuck peer cannot
    // block the writer goroutine forever.
    writeTimeout = 10 * time.Second

    // writeDrainTimeout bounds how long the writer keeps flushing queued
    // frames after the connection starts closing.
    writeDrainTimeout = 1500 * time.Millisecond
)

type (
    BasicConnection struct {
        RawConn      net.Conn
        InputFilter  gbc.InputFilter
        OutputFilter gbc.OutputFilter

        mu          sync.Mutex
        messageChan chan gbc.RawMessage
        group       *BasicConnectionGroup
        closed      bool

        send      chan []byte
        done      chan struct{}
        writeDone chan struct{}
        closeOnce sync.Once
    }
)

func NewBasicConnection(rawConn net.Conn, i gbc.InputFilter) *BasicConnection {
    conn := &BasicConnection{
        RawConn:     rawConn,
        InputFilter: i,
        send:        make(chan []byte, sendQueueSize),
        done:        make(chan struct{}),
        writeDone:   make(chan struct{}),
    }
    return conn
}

// interface Connection

func (c *BasicConnection) Start() error {
    if c.InputFilter == nil {
        clog.PrintWarn("connection '%s' not set input filter", c.RawConn.RemoteAddr().String())
    } else {
        c.mu.Lock()
        mc := c.messageChan
        c.mu.Unlock()
        c.InputFilter.SetRawMessageChannel(mc)

        // let the filter tag outgoing messages with this connection
        if s, ok := c.InputFilter.(interface{ SetSource(gbc.Connection) }); ok {
            s.SetSource(c)
        }
    }

    go c.writeLoop()
    go c.readLoop()
    return nil
}

// Close shuts the connection down. It is idempotent and non-blocking:
// queued outbound frames keep draining in the background (bounded by
// writeDrainTimeout) before the socket is closed.
func (c *BasicConnection) Close() error {
    c.closeOnce.Do(func() {
        c.mu.Lock()
        c.closed = true
        g := c.group
        c.mu.Unlock()

        close(c.done)

        // detach from the connection group, if any
        if g != nil {
            g.Remove(c)
        }
    })
    return nil
}

// ForceClose closes the socket immediately, interrupting any blocked write.
func (c *BasicConnection) ForceClose() {
    c.Close()
    c.RawConn.Close()
}

// Write enqueues bytes for delivery. Writes to the same connection are
// serialized by the writer goroutine, so concurrent broadcasts can never
// interleave or duplicate frames on the wire. If the peer is too slow to
// drain the queue, the connection is closed as a slow consumer.
func (c *BasicConnection) Write(b []byte) (int, error) {
    select {
    case <-c.done:
        return 0, fmt.Errorf("connection '%s' is closed", c.peer())
    default:
    }

    select {
    case c.send <- b:
        return len(b), nil
    case <-c.done:
        return 0, fmt.Errorf("connection '%s' is closed", c.peer())
    default:
        // queue full: slow consumer, close asynchronously to avoid
        // deadlocking a broadcaster that holds the group read lock
        go c.Close()
        return 0, fmt.Errorf("send queue full for connection '%s', closing slow consumer", c.peer())
    }
}

func (c *BasicConnection) SetRawMessageChannel(mc chan gbc.RawMessage) {
    c.mu.Lock()
    c.messageChan = mc
    f := c.InputFilter
    c.mu.Unlock()

    if f != nil {
        f.SetRawMessageChannel(mc)
    }
}

// group membership

// Group returns the connection group this connection currently belongs to,
// or nil. A connection is a member of at most one group at any time.
func (c *BasicConnection) Group() *BasicConnectionGroup {
    c.mu.Lock()
    defer c.mu.Unlock()
    return c.group
}

// setGroup attaches the connection to g. It fails if the connection is
// already closed or already belongs to another group.
func (c *BasicConnection) setGroup(g *BasicConnectionGroup) bool {
    c.mu.Lock()
    defer c.mu.Unlock()
    if c.closed || (c.group != nil && c.group != g) {
        return false
    }
    c.group = g
    return true
}

// clearGroup detaches the connection from g.
func (c *BasicConnection) clearGroup(g *BasicConnectionGroup) {
    c.mu.Lock()
    defer c.mu.Unlock()
    if c.group == g {
        c.group = nil
    }
}

// lifecycle introspection

// IsClosed reports whether Close has been called.
func (c *BasicConnection) IsClosed() bool {
    c.mu.Lock()
    defer c.mu.Unlock()
    return c.closed
}

// Done returns a channel closed when the connection starts closing.
func (c *BasicConnection) Done() <-chan struct{} {
    return c.done
}

// WriteDone returns a channel closed when the writer goroutine has
// finished draining and the socket has been closed.
func (c *BasicConnection) WriteDone() <-chan struct{} {
    return c.writeDone
}

// private

func (c *BasicConnection) peer() string {
    if c.RawConn == nil {
        return "?"
    }
    return c.RawConn.RemoteAddr().String()
}

// writeLoop is the only goroutine writing to the socket. It drains the
// send queue in FIFO order; once the connection is closing, it flushes
// whatever remains queued (bounded) and then closes the socket.
func (c *BasicConnection) writeLoop() {
    defer func() {
        c.RawConn.Close()
        close(c.writeDone)
    }()

    for {
        select {
        case b := <-c.send:
            if !c.writeDirect(b) {
                return
            }
        case <-c.done:
            c.drainQueue()
            return
        }
    }
}

// drainQueue flushes frames queued before closing started, bounded by
// writeDrainTimeout.
func (c *BasicConnection) drainQueue() {
    deadline := time.Now().Add(writeDrainTimeout)
    for {
        select {
        case b := <-c.send:
            remaining := time.Until(deadline)
            if remaining <= 0 {
                return
            }
            if !c.writeDirectDeadline(b, remaining) {
                return
            }
        default:
            return
        }
    }
}

func (c *BasicConnection) writeDirect(b []byte) bool {
    return c.writeDirectDeadline(b, writeTimeout)
}

func (c *BasicConnection) writeDirectDeadline(b []byte, timeout time.Duration) bool {
    if c.OutputFilter != nil {
        output, err := c.OutputFilter.WriteBytes(b)
        if err != nil {
            clog.PrintWarn("output filter failed on %s, %s", c.peer(), err)
            return false
        }
        b = output
    }

    c.RawConn.SetWriteDeadline(time.Now().Add(timeout))
    for len(b) > 0 {
        n, err := c.RawConn.Write(b)
        if err != nil {
            return false
        }
        b = b[n:]
    }
    return true
}

func (c *BasicConnection) readLoop() {
    // use double buffer
    halfBufSize := readBufferSize
    buf := make([]byte, halfBufSize*2, halfBufSize*2)
    offset := 0

    for {
        avail, err := c.RawConn.Read(buf[offset : offset+halfBufSize])
        if err != nil {
            // any read failure (EOF, reset, closed socket) ends the loop;
            // the connection is detached below. Peer disconnects are
            // routine, so they are not logged.
            if avail == 0 {
                break
            }
            // fall through: process the final bytes, then close
        }

        if avail > 0 && c.InputFilter != nil {
            if _, err := c.InputFilter.WriteBytes(buf[offset : offset+avail]); err != nil {
                clog.PrintWarn("parsing bytes failed, %s", err)
            }

            offset += avail
        }

        if offset >= halfBufSize {
            offset = 0
        }

        if err != nil {
            break
        }
    }

    // socket EOF or unrecoverable read error: detach from group so the
    // connection stops receiving broadcasts and releases its room slot
    c.Close()
}
