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
    "sync"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
)

const (
    // groupConnDrainTimeout bounds how long Close waits for the outbound
    // queues of member connections to flush before forcing sockets closed.
    groupConnDrainTimeout = 1800 * time.Millisecond

    // groupLoopExitTimeout bounds how long Close waits for the message
    // loop to finish draining after all connections detached.
    groupLoopExitTimeout = 500 * time.Millisecond
)

type (
    connectionsMap = map[gbc.Connection]bool

    BasicConnectionGroup struct {
        Name string

        mutex            sync.RWMutex
        onRawMessageFunc gbc.OnRawMessageFunc
        connections      connectionsMap
        closed           bool
        running          bool

        messageChan chan gbc.RawMessage
        quit        chan struct{}
        loopDone    chan struct{}
        closeOnce   sync.Once
        broadcastWg sync.WaitGroup
    }

    ConnectionGroupsMap = map[*BasicConnectionGroup]bool
)

func NewBasicConnectionGroup(name string, messageFunc gbc.OnRawMessageFunc) *BasicConnectionGroup {
    g := &BasicConnectionGroup{
        Name:             name,
        onRawMessageFunc: messageFunc,
        connections:      make(connectionsMap),
        messageChan:      make(chan gbc.RawMessage),
        quit:             make(chan struct{}),
        loopDone:         make(chan struct{}),
    }

    return g
}

// interface ConnectionGroup

func (g *BasicConnectionGroup) OnRawMessage(f gbc.OnRawMessageFunc) {
    g.mutex.Lock()
    defer g.mutex.Unlock()
    g.onRawMessageFunc = f
}

func (g *BasicConnectionGroup) Start() error {
    g.mutex.Lock()
    defer g.mutex.Unlock()

    if g.running {
        return fmt.Errorf("connection '%s' group is already running", g.Name)
    }

    g.running = true
    go g.loop()
    return nil
}

// Close stops the group: it rejects new broadcasts, waits for in-flight
// broadcasts to finish enqueueing, then closes every member connection
// (each connection drains its queued frames first, bounded by
// groupConnDrainTimeout). Close is idempotent.
func (g *BasicConnectionGroup) Close() error {
    g.closeOnce.Do(func() {
        g.mutex.Lock()
        g.closed = true
        g.mutex.Unlock()

        // tell the message loop to wind down
        close(g.quit)

        // wait for in-flight broadcasts to finish enqueueing
        g.broadcastWg.Wait()

        // snapshot members and close them; each Close triggers Remove,
        // so take the snapshot first and do not hold the lock
        g.mutex.RLock()
        list := make([]gbc.Connection, 0, len(g.connections))
        for c := range g.connections {
            list = append(list, c)
        }
        g.mutex.RUnlock()

        for _, c := range list {
            c.Close()
        }

        // wait for outbound queues to drain, then force-close stragglers
        deadline := time.Now().Add(groupConnDrainTimeout)
        for _, c := range list {
            if dc, ok := c.(interface {
                WriteDone() <-chan struct{}
                ForceClose()
            }); ok {
                remaining := time.Until(deadline)
                if remaining <= 0 {
                    dc.ForceClose()
                    continue
                }
                select {
                case <-dc.WriteDone():
                case <-time.After(remaining):
                    dc.ForceClose()
                }
            }
        }

        // wait for the message loop to exit
        select {
        case <-g.loopDone:
        case <-time.After(groupLoopExitTimeout):
        }
    })
    return nil
}

// Add attaches a connection to the group. A connection may belong to at
// most one group at a time; Add fails if it is still a member elsewhere.
func (g *BasicConnectionGroup) Add(c gbc.Connection) error {
    g.mutex.Lock()
    if g.closed {
        g.mutex.Unlock()
        return fmt.Errorf("connection group '%s' is closed", g.Name)
    }
    if _, ok := g.connections[c]; ok {
        g.mutex.Unlock()
        return fmt.Errorf("connection already exists in group '%s'", g.Name)
    }
    if gc, ok := c.(interface{ Group() *BasicConnectionGroup }); ok {
        if existing := gc.Group(); existing != nil && existing != g {
            g.mutex.Unlock()
            return fmt.Errorf("connection already belongs to group '%s'", existing.Name)
        }
    }
    g.connections[c] = true
    g.mutex.Unlock()

    // publish membership on the connection; rolls back if the connection
    // was closed or claimed by another group concurrently
    if sc, ok := c.(interface{ setGroup(*BasicConnectionGroup) bool }); ok {
        if !sc.setGroup(g) {
            g.mutex.Lock()
            delete(g.connections, c)
            g.mutex.Unlock()
            return fmt.Errorf("connection is closed or belongs to another group")
        }
    }

    c.SetRawMessageChannel(g.messageChan)
    return nil
}

func (g *BasicConnectionGroup) Remove(c gbc.Connection) error {
    g.mutex.Lock()
    _, ok := g.connections[c]
    if ok {
        delete(g.connections, c)
    }
    g.mutex.Unlock()

    if !ok {
        return fmt.Errorf("connection not found in group '%s'", g.Name)
    }

    if cc, ok := c.(interface{ clearGroup(*BasicConnectionGroup) }); ok {
        cc.clearGroup(g)
    }
    c.SetRawMessageChannel(nil)
    return nil
}

func (g *BasicConnectionGroup) RawMessageChan() chan gbc.RawMessage {
    return g.messageChan
}

// ConnCount returns the number of connections currently in the group.
func (g *BasicConnectionGroup) ConnCount() int {
    g.mutex.RLock()
    defer g.mutex.RUnlock()
    return len(g.connections)
}

// BroadcastWrite delivers b to every connection that is a member of the
// group at this moment, exactly once. The snapshot and the enqueue happen
// under the group read lock, so a connection that has been removed is
// guaranteed not to receive this broadcast, and a member is guaranteed to
// receive it at most once. Writes to each connection are serialized by
// the connection's own writer goroutine.
func (g *BasicConnectionGroup) BroadcastWrite(b []byte) {
    g.mutex.RLock()
    if g.closed {
        g.mutex.RUnlock()
        return
    }
    g.broadcastWg.Add(1)
    defer g.broadcastWg.Done()
    defer g.mutex.RUnlock()

    for c := range g.connections {
        if _, err := c.Write(b); err != nil {
            clog.PrintWarn("broadcast to group '%s' member failed, %s", g.Name, err)
        }
    }
}

// private

func (g *BasicConnectionGroup) loop() {
    defer close(g.loopDone)

    for {
        select {
        case m := <-g.messageChan:
            g.mutex.RLock()
            f := g.onRawMessageFunc
            g.mutex.RUnlock()
            if f != nil {
                if err := f(m); err != nil {
                    clog.PrintWarn("handling message in group '%s' failed, %s", g.Name, err)
                }
            }

        case <-g.quit:
            // drain remaining messages until all connections detached
            ticker := time.NewTicker(5 * time.Millisecond)
            defer ticker.Stop()
            timeout := time.After(groupConnDrainTimeout)
            for g.ConnCount() > 0 {
                select {
                case <-g.messageChan:
                    // drop: group is closing
                case <-ticker.C:
                case <-timeout:
                    return
                }
            }
            return
        }
    }
}
