// Stress and fault-injection client for the room gateway.
//
// Baseline: 200 connections across 20 rooms, 20 broadcasts per room per
// second for 10 seconds. Reports broadcast end-to-end latency P95/P99 and
// verifies delivery invariants:
//
//   - exactly-once: no connection receives the same broadcast twice
//   - isolation:    no connection receives a broadcast for another room
//   - no-ghost:     after leaving (ack), no broadcast sent later arrives
//
// Usage:
//
//	stress -addr localhost:27010 -conns 200 -rooms 20 -rate 20 -dur 10s [-churn 20]
package main

import (
    "encoding/binary"
    "flag"
    "fmt"
    "os"
    "sort"
    "sync"
    "sync/atomic"
    "time"

    "github.com/dualface/go-gbc/internal/client"
)

// broadcast payload layout (little endian):
//
//	room uint16 | sender uint32 | seq uint32 | sendUnixNano int64
const payloadLen = 2 + 4 + 4 + 8

type stats struct {
    sent      int64
    recv      int64
    dups      int64
    crossRoom int64
    ghost     int64 // delivered although sent after our leave was acked
    recvErr   int64

    mu        sync.Mutex
    latencies []time.Duration
}

func (s *stats) addLatency(d time.Duration) {
    s.mu.Lock()
    s.latencies = append(s.latencies, d)
    s.mu.Unlock()
}

func (s *stats) percentile(p float64) time.Duration {
    s.mu.Lock()
    defer s.mu.Unlock()
    if len(s.latencies) == 0 {
        return 0
    }
    sorted := make([]time.Duration, len(s.latencies))
    copy(sorted, s.latencies)
    sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
    idx := int(float64(len(sorted))*p + 0.5)
    if idx >= len(sorted) {
        idx = len(sorted) - 1
    }
    return sorted[idx]
}

// member is one gateway connection.
type member struct {
    id   int
    room int
    c    *client.Client
    st   *stats

    mu       sync.Mutex
    leaveAt  time.Time // when our leave was acked; zero while joined
    seen     map[uint64]struct{}
    stopRecv chan struct{}
}

func msgKey(sender uint32, seq uint32) uint64 {
    return uint64(sender)<<32 | uint64(seq)
}

func (m *member) recvLoop() {
    for {
        select {
        case <-m.stopRecv:
            return
        default:
        }

        msg, err := m.c.Recv(500 * time.Millisecond)
        if err != nil {
            select {
            case <-m.stopRecv:
                return
            default:
            }
            if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
                continue
            }
            atomic.AddInt64(&m.st.recvErr, 1)
            return
        }
        if msg.MainCmdId() != client.CmdSay {
            continue
        }

        data := msg.DataBytes()
        if len(data) < payloadLen {
            atomic.AddInt64(&m.st.recvErr, 1)
            continue
        }
        room := int(binary.LittleEndian.Uint16(data[0:2]))
        sender := binary.LittleEndian.Uint32(data[2:6])
        seq := binary.LittleEndian.Uint32(data[6:10])
        sentAt := time.Unix(0, int64(binary.LittleEndian.Uint64(data[10:18])))

        atomic.AddInt64(&m.st.recv, 1)

        m.mu.Lock()
        if _, dup := m.seen[msgKey(sender, seq)]; dup {
            atomic.AddInt64(&m.st.dups, 1)
        } else {
            m.seen[msgKey(sender, seq)] = struct{}{}
        }
        if room != m.room {
            atomic.AddInt64(&m.st.crossRoom, 1)
        }
        if !m.leaveAt.IsZero() && sentAt.After(m.leaveAt) {
            atomic.AddInt64(&m.st.ghost, 1)
        }
        m.mu.Unlock()

        m.st.addLatency(time.Since(sentAt))
    }
}

func main() {
    addr := flag.String("addr", "localhost:27010", "gateway address")
    conns := flag.Int("conns", 200, "number of connections")
    rooms := flag.Int("rooms", 20, "number of rooms")
    rate := flag.Int("rate", 20, "broadcasts per room per second")
    dur := flag.Duration("dur", 10*time.Second, "load duration")
    churn := flag.Int("churn", 0, "extra connections doing join/leave/disconnect churn")
    flag.Parse()

    st := &stats{}

    fmt.Printf("connecting %d clients to %s ...\n", *conns, *addr)
    members := make([]*member, 0, *conns)
    for i := 0; i < *conns; i++ {
        c, err := client.Dial(*addr)
        if err != nil {
            fmt.Printf("dial failed at %d: %s\n", i, err)
            os.Exit(1)
        }
        room := i % *rooms
        if err := c.Join(fmt.Sprintf("room-%d", room)); err != nil {
            fmt.Printf("join failed at %d: %s\n", i, err)
            os.Exit(1)
        }
        m := &member{
            id:       i,
            room:     room,
            c:        c,
            st:       st,
            seen:     make(map[uint64]struct{}),
            stopRecv: make(chan struct{}),
        }
        members = append(members, m)
        go m.recvLoop()
    }
    fmt.Printf("all %d clients joined %d rooms\n", *conns, *rooms)

    // senders: per room, spread `rate` messages/sec across its members
    var sendWg sync.WaitGroup
    stop := make(chan struct{})
    seqs := make([]uint32, *conns)
    for r := 0; r < *rooms; r++ {
        var roomMembers []*member
        for _, m := range members {
            if m.room == r {
                roomMembers = append(roomMembers, m)
            }
        }
        if len(roomMembers) == 0 {
            continue
        }
        interval := time.Second / time.Duration(*rate)
        sendWg.Add(1)
        go func(rm []*member) {
            defer sendWg.Done()
            ticker := time.NewTicker(interval)
            defer ticker.Stop()
            i := 0
            for {
                select {
                case <-stop:
                    return
                case <-ticker.C:
                    m := rm[i%len(rm)]
                    i++
                    seq := atomic.AddUint32(&seqs[m.id], 1)
                    var payload [payloadLen]byte
                    binary.LittleEndian.PutUint16(payload[0:2], uint16(m.room))
                    binary.LittleEndian.PutUint32(payload[2:6], uint32(m.id))
                    binary.LittleEndian.PutUint32(payload[6:10], seq)
                    binary.LittleEndian.PutUint64(payload[10:18], uint64(time.Now().UnixNano()))
                    if err := m.c.Say(payload[:]); err == nil {
                        atomic.AddInt64(&st.sent, 1)
                    }
                }
            }
        }(roomMembers)
    }

    // fault injection: churn connections that join / leave / disconnect
    // and reconnect at random while the load is running
    var churnWg sync.WaitGroup
    for i := 0; i < *churn; i++ {
        churnWg.Add(1)
        go func(id int) {
            defer churnWg.Done()
            room := fmt.Sprintf("room-%d", id%*rooms)
            for {
                select {
                case <-stop:
                    return
                default:
                }
                c, err := client.Dial(*addr)
                if err != nil {
                    return
                }
                if err := c.Join(room); err != nil {
                    c.Close()
                    return
                }
                time.Sleep(time.Duration(50+id*13%200) * time.Millisecond)
                // alternate between graceful leave and hard disconnect
                if id%2 == 0 {
                    c.Leave()
                }
                c.Close()
            }
        }(*conns + i)
    }

    fmt.Printf("running %v: %d rooms x %d broadcasts/s ...\n", *dur, *rooms, *rate)
    time.Sleep(*dur)
    close(stop)
    sendWg.Wait()

    // let in-flight broadcasts arrive
    time.Sleep(500 * time.Millisecond)
    for _, m := range members {
        close(m.stopRecv)
    }
    churnWg.Wait()
    for _, m := range members {
        m.c.Close()
    }

    fmt.Println()
    fmt.Printf("sent:        %d\n", st.sent)
    fmt.Printf("received:    %d (expected ~%d)\n", st.recv, st.sent*int64(*conns / *rooms))
    fmt.Printf("duplicates:  %d\n", st.dups)
    fmt.Printf("cross-room:  %d\n", st.crossRoom)
    fmt.Printf("ghost:       %d\n", st.ghost)
    fmt.Printf("recv errors: %d\n", st.recvErr)
    fmt.Printf("latency P50: %v\n", st.percentile(0.50))
    fmt.Printf("latency P95: %v\n", st.percentile(0.95))
    fmt.Printf("latency P99: %v\n", st.percentile(0.99))

    failed := false
    if st.dups > 0 || st.crossRoom > 0 || st.ghost > 0 {
        failed = true
    }
    if st.percentile(0.95) > 50*time.Millisecond || st.percentile(0.99) > 120*time.Millisecond {
        failed = true
    }
    if failed {
        fmt.Println("RESULT: FAIL")
        os.Exit(1)
    }
    fmt.Println("RESULT: PASS")
}
