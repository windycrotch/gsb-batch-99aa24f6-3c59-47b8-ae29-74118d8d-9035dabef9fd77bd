// Room-based game gateway.
//
// Usage: gateway [-addr host:port]
//
// Protocol (existing CommandMessage frame format):
//   mainCmd 1: join room (data = room name), reply mainCmd 1 (sub 0 OK / 1 ERR)
//   mainCmd 2: leave room, reply mainCmd 2 (sub 0 OK)
//   mainCmd 3: say, payload broadcast as-is to current room members
package main

import (
    "flag"
    "fmt"
    "net"
    "os"
    "os/signal"
    "runtime"
    "syscall"
    "time"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/internal/gateway"
)

func main() {
    addr := flag.String("addr", "localhost:27010", "listen address")
    statsInterval := flag.Duration("stats", 5*time.Second, "stats log interval (0 to disable)")
    flag.Parse()

    srv := gateway.NewServer()

    l, err := net.Listen("tcp", *addr)
    if err != nil {
        fmt.Printf("[ERR] %s\n\n", err)
        os.Exit(1)
    }

    // memory baseline for observing resident growth during load
    var mem0 runtime.MemStats
    runtime.ReadMemStats(&mem0)
    if *statsInterval > 0 {
        go func() {
            ticker := time.NewTicker(*statsInterval)
            defer ticker.Stop()
            for range ticker.C {
                var m runtime.MemStats
                runtime.ReadMemStats(&m)
                clog.PrintInfo("stats: rooms=%v goroutines=%d heapAlloc=%dKB (delta %+dKB) heapSys=%dKB",
                    srv.RoomCounts(), runtime.NumGoroutine(),
                    m.HeapAlloc/1024, int64(m.HeapAlloc)/1024-int64(mem0.HeapAlloc)/1024, m.HeapSys/1024)
            }
        }()
    }

    // graceful shutdown on CTRL+C / SIGTERM; Stop is idempotent, so
    // repeated signals are safe. A second signal forces exit.
    signCh := make(chan os.Signal, 2)
    signal.Notify(signCh, os.Interrupt, syscall.SIGTERM)
    go func() {
        <-signCh
        clog.PrintInfo("shutdown signal received, draining")
        srv.Stop()
        <-signCh
        clog.PrintWarn("second signal received, forcing exit")
        os.Exit(1)
    }()

    start := time.Now()
    if err := srv.Start(l); err != nil {
        fmt.Printf("[ERR] %s\n\n", err)
        os.Exit(1)
    }

    var mem1 runtime.MemStats
    runtime.ReadMemStats(&mem1)
    clog.PrintInfo("drained in %v, heapAlloc delta %+dKB",
        time.Since(start).Round(time.Millisecond),
        int64(mem1.HeapAlloc)/1024-int64(mem0.HeapAlloc)/1024)
}
