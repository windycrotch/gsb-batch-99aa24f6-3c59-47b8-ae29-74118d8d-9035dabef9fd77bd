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
    "net"
    "strings"
    "sync"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
)

const (
    // shutdownDrainTimeout bounds the whole graceful-shutdown drain. It is
    // kept below the 3s budget required for the drain to converge.
    shutdownDrainTimeout = 2500 * time.Millisecond
)

type (
    BasicConnectionManager struct {
        DefaultGroup *BasicConnectionGroup

        onConnectFunc gbc.OnConnectFunc

        mutex    sync.Mutex
        groups   map[gbc.ConnectionGroup]bool
        quit     chan struct{}
        quitOnce sync.Once
    }
)

func NewBasicConnectionManager() *BasicConnectionManager {
    cm := &BasicConnectionManager{
        DefaultGroup: NewBasicConnectionGroup("incoming", nil),
        groups:       make(map[gbc.ConnectionGroup]bool),
        quit:         make(chan struct{}),
    }
    // the default group must be drained on shutdown like any other group
    cm.groups[cm.DefaultGroup] = true
    return cm
}

// interface ConnectionManager

func (cm *BasicConnectionManager) OnConnect(f gbc.OnConnectFunc) {
    cm.onConnectFunc = f
}

// AddGroup registers a group so it is drained and closed on shutdown.
func (cm *BasicConnectionManager) AddGroup(group gbc.ConnectionGroup) {
    cm.mutex.Lock()
    defer cm.mutex.Unlock()
    cm.groups[group] = true
}

// RemoveGroup unregisters a group.
func (cm *BasicConnectionManager) RemoveGroup(group gbc.ConnectionGroup) {
    cm.mutex.Lock()
    defer cm.mutex.Unlock()
    delete(cm.groups, group)
}

func (cm *BasicConnectionManager) Start(l net.Listener) (err error) {
    clog.PrintInfo("listening at: %s", l.Addr().String())

    // handle connect
    cm.DefaultGroup.Start()
    go cm.startAcceptConnect(l)

    // wait for Stop()
    <-cm.quit

    // stop accepting new connections
    l.Close()

    // drain and close all groups concurrently; every group finishes its
    // in-flight broadcasts before closing its connections
    cm.mutex.Lock()
    groups := make([]gbc.ConnectionGroup, 0, len(cm.groups))
    for group := range cm.groups {
        groups = append(groups, group)
    }
    cm.mutex.Unlock()

    var wg sync.WaitGroup
    for _, group := range groups {
        wg.Add(1)
        go func(group gbc.ConnectionGroup) {
            defer wg.Done()
            group.Close()
        }(group)
    }

    drained := make(chan struct{})
    go func() {
        wg.Wait()
        close(drained)
    }()

    select {
    case <-drained:
    case <-time.After(shutdownDrainTimeout):
        clog.PrintWarn("shutdown drain exceeded %s, forcing exit", shutdownDrainTimeout)
    }

    cm.mutex.Lock()
    cm.groups = make(map[gbc.ConnectionGroup]bool)
    cm.mutex.Unlock()

    clog.PrintInfo("closed")
    return
}

// Stop initiates a graceful shutdown. It is idempotent and never blocks:
// repeated calls have no effect and cannot panic.
func (cm *BasicConnectionManager) Stop() {
    cm.quitOnce.Do(func() {
        close(cm.quit)
    })
}

// private

func (cm *BasicConnectionManager) startAcceptConnect(l net.Listener) {
    for {
        rawConn, err := l.Accept()
        if err != nil {
            select {
            case <-cm.quit:
                return
            default:
            }
            if !strings.Contains(err.Error(), "use of closed network connection") {
                clog.PrintWarn(err.Error())
                // avoid a busy loop on persistent accept errors
                time.Sleep(10 * time.Millisecond)
            }
            continue
        }

        // never hand out new connections once shutdown started
        select {
        case <-cm.quit:
            rawConn.Close()
            continue
        default:
        }

        var conn gbc.Connection
        if cm.onConnectFunc == nil {
            conn = NewBasicConnection(rawConn, NewCommandMessageInputFilter())
        } else {
            conn = cm.onConnectFunc(rawConn)
        }
        cm.DefaultGroup.Add(conn)
        conn.Start()
    }
}
