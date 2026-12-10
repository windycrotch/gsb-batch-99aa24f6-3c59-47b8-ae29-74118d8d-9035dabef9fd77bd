package gateway

import (
    "fmt"
    "net"
    "sync"
    "sync/atomic"
    "testing"
    "time"

    "github.com/dualface/go-gbc/internal/client"
)

// startServer launches a gateway on an ephemeral port and returns the
// server, its address, and a channel that closes when Start returns.
func startServer(t *testing.T) (*Server, string, <-chan struct{}) {
    t.Helper()
    srv := NewServer()
    l, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        t.Fatalf("listen: %s", err)
    }
    done := make(chan struct{})
    go func() {
        srv.Start(l)
        close(done)
    }()
    t.Cleanup(func() {
        srv.Stop()
        select {
        case <-done:
        case <-time.After(5 * time.Second):
            t.Errorf("server did not stop within 5s")
        }
    })
    return srv, l.Addr().String(), done
}

// sayCollector reads broadcasts from a client and records them.
type sayCollector struct {
    mu   sync.Mutex
    says [][]byte
}

func (s *sayCollector) collect(c *client.Client, stop <-chan struct{}) {
    for {
        select {
        case <-stop:
            return
        default:
        }
        msg, err := c.Recv(200 * time.Millisecond)
        if err != nil {
            if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
                continue
            }
            return
        }
        if msg.MainCmdId() == client.CmdSay {
            s.mu.Lock()
            data := make([]byte, len(msg.DataBytes()))
            copy(data, msg.DataBytes())
            s.says = append(s.says, data)
            s.mu.Unlock()
        }
    }
}

func (s *sayCollector) payloads() []string {
    s.mu.Lock()
    defer s.mu.Unlock()
    out := make([]string, len(s.says))
    for i, b := range s.says {
        out[i] = string(b)
    }
    return out
}

func joinN(t *testing.T, addr, room string, n int) ([]*client.Client, []*sayCollector, chan struct{}) {
    t.Helper()
    clients := make([]*client.Client, n)
    collectors := make([]*sayCollector, n)
    stop := make(chan struct{})
    for i := 0; i < n; i++ {
        c, err := client.Dial(addr)
        if err != nil {
            t.Fatalf("dial: %s", err)
        }
        if err := c.Join(room); err != nil {
            t.Fatalf("join %s: %s", room, err)
        }
        clients[i] = c
        collectors[i] = &sayCollector{}
        go collectors[i].collect(c, stop)
    }
    return clients, collectors, stop
}

func TestRoomIsolationAndExactlyOnce(t *testing.T) {
    _, addr, _ := startServer(t)

    clientsA, colA, stopA := joinN(t, addr, "room-a", 5)
    defer close(stopA)
    clientsB, colB, stopB := joinN(t, addr, "room-b", 5)
    defer close(stopB)

    const msgs = 50
    for i := 0; i < msgs; i++ {
        if err := clientsA[0].Say([]byte(fmt.Sprintf("a-%d", i))); err != nil {
            t.Fatalf("say: %s", err)
        }
        if err := clientsB[0].Say([]byte(fmt.Sprintf("b-%d", i))); err != nil {
            t.Fatalf("say: %s", err)
        }
    }

    deadline := time.Now().Add(5 * time.Second)
    for time.Now().Before(deadline) {
        done := true
        for _, col := range append(append([]*sayCollector{}, colA...), colB...) {
            if len(col.payloads()) < msgs {
                done = false
            }
        }
        if done {
            break
        }
        time.Sleep(20 * time.Millisecond)
    }

    for i, col := range colA {
        got := col.payloads()
        if len(got) != msgs {
            t.Fatalf("room-a member %d: got %d messages, want %d", i, len(got), msgs)
        }
        seen := map[string]bool{}
        for _, p := range got {
            if p[:2] != "a-" {
                t.Fatalf("room-a member %d: cross-room message %q", i, p)
            }
            if seen[p] {
                t.Fatalf("room-a member %d: duplicate message %q", i, p)
            }
            seen[p] = true
        }
    }
    for i, col := range colB {
        got := col.payloads()
        if len(got) != msgs {
            t.Fatalf("room-b member %d: got %d messages, want %d", i, len(got), msgs)
        }
        for _, p := range got {
            if p[:2] != "b-" {
                t.Fatalf("room-b member %d: cross-room message %q", i, p)
            }
        }
    }
}

func TestLeaveStopsDelivery(t *testing.T) {
    srv, addr, _ := startServer(t)

    // join without collectors so Leave()'s reply read is not raced
    clients := make([]*client.Client, 3)
    for i := range clients {
        c, err := client.Dial(addr)
        if err != nil {
            t.Fatalf("dial: %s", err)
        }
        if err := c.Join("room-x"); err != nil {
            t.Fatalf("join: %s", err)
        }
        clients[i] = c
    }

    // member 0 leaves; further broadcasts must not reach it
    if err := clients[0].Leave(); err != nil {
        t.Fatalf("leave: %s", err)
    }
    if got := srv.RoomCount("room-x"); got != 2 {
        t.Fatalf("room count after leave = %d, want 2", got)
    }

    cols := make([]*sayCollector, 3)
    stop := make(chan struct{})
    defer close(stop)
    for i := range clients {
        cols[i] = &sayCollector{}
        go cols[i].collect(clients[i], stop)
    }

    for i := 0; i < 10; i++ {
        clients[1].Say([]byte(fmt.Sprintf("after-leave-%d", i)))
    }
    time.Sleep(500 * time.Millisecond)

    for _, p := range cols[0].payloads() {
        t.Fatalf("leaved member received broadcast %q", p)
    }
    if got := len(cols[1].payloads()); got != 10 {
        t.Fatalf("remaining member got %d messages, want 10", got)
    }
}

func TestDisconnectReleasesRoomSlot(t *testing.T) {
    srv, addr, _ := startServer(t)

    clients, _, stop := joinN(t, addr, "room-y", 4)
    defer close(stop)

    if got := srv.RoomCount("room-y"); got != 4 {
        t.Fatalf("room count = %d, want 4", got)
    }

    // hard disconnect two of them
    clients[0].Close()
    clients[1].Close()

    deadline := time.Now().Add(3 * time.Second)
    for time.Now().Before(deadline) {
        if srv.RoomCount("room-y") == 2 {
            return
        }
        time.Sleep(20 * time.Millisecond)
    }
    t.Fatalf("room count after disconnect = %d, want 2", srv.RoomCount("room-y"))
}

func TestSingleRoomMembership(t *testing.T) {
    srv, addr, _ := startServer(t)

    c, err := client.Dial(addr)
    if err != nil {
        t.Fatalf("dial: %s", err)
    }
    defer c.Close()

    if err := c.Join("room-1"); err != nil {
        t.Fatalf("join room-1: %s", err)
    }
    if err := c.Join("room-2"); err != nil {
        t.Fatalf("join room-2: %s", err)
    }

    // the connection must have moved, not duplicated
    deadline := time.Now().Add(2 * time.Second)
    for time.Now().Before(deadline) {
        if srv.RoomCount("room-1") == 0 && srv.RoomCount("room-2") == 1 {
            return
        }
        time.Sleep(10 * time.Millisecond)
    }
    t.Fatalf("room-1=%d room-2=%d, want 0 and 1", srv.RoomCount("room-1"), srv.RoomCount("room-2"))
}

// TestChurn hammers the gateway with concurrent joins, leaves, says and
// disconnects, checking the exactly-once and no-cross-room invariants.
// Run with -race.
func TestChurn(t *testing.T) {
    _, addr, _ := startServer(t)

    const rooms = 4
    const actors = 40
    roomName := func(r int) string { return fmt.Sprintf("churn-%d", r) }

    var dups, cross int64
    var wg sync.WaitGroup
    stopAll := make(chan struct{})
    time.AfterFunc(2*time.Second, func() { close(stopAll) })

    for a := 0; a < actors; a++ {
        wg.Add(1)
        go func(id int) {
            defer wg.Done()
            myRoom := id % rooms
            seen := map[string]bool{}

            c, err := client.Dial(addr)
            if err != nil {
                return
            }
            defer c.Close()
            if err := c.Join(roomName(myRoom)); err != nil {
                return
            }

            done := make(chan struct{})
            go func() {
                for {
                    msg, err := c.Recv(100 * time.Millisecond)
                    if err != nil {
                        select {
                        case <-done:
                        default:
                        }
                        if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
                            select {
                            case <-done:
                                return
                            default:
                                continue
                            }
                        }
                        return
                    }
                    if msg.MainCmdId() != client.CmdSay {
                        continue
                    }
                    p := string(msg.DataBytes())
                    // payload: "<room>-<sender>-<seq>"
                    var room, sender, seq int
                    if n, _ := fmt.Sscanf(p, "%d-%d-%d", &room, &sender, &seq); n != 3 {
                        continue
                    }
                    if room != myRoom {
                        atomic.AddInt64(&cross, 1)
                    }
                    if seen[p] {
                        atomic.AddInt64(&dups, 1)
                    }
                    seen[p] = true
                }
            }()

            seq := 0
            for {
                select {
                case <-stopAll:
                    close(done)
                    return
                default:
                }
                c.Say([]byte(fmt.Sprintf("%d-%d-%d", myRoom, id, seq)))
                seq++
                time.Sleep(5 * time.Millisecond)
            }
        }(a)
    }
    wg.Wait()

    if dups > 0 {
        t.Fatalf("got %d duplicate broadcasts", dups)
    }
    if cross > 0 {
        t.Fatalf("got %d cross-room broadcasts", cross)
    }
}

// TestGracefulShutdown verifies the drain converges observably within 3s
// and that repeated Stop calls neither panic nor block.
func TestGracefulShutdown(t *testing.T) {
    srv, addr, done := startServer(t)

    clients, _, stop := joinN(t, addr, "room-s", 20)
    defer close(stop)

    // generate in-flight broadcasts
    go func() {
        for i := 0; ; i++ {
            if err := clients[0].Say([]byte(fmt.Sprintf("m-%d", i))); err != nil {
                return
            }
            time.Sleep(time.Millisecond)
        }
    }()

    start := time.Now()
    srv.Stop()
    // repeated stops must not panic or block
    srv.Stop()
    go srv.Stop()

    select {
    case <-done:
    case <-time.After(3 * time.Second):
        t.Fatalf("shutdown did not converge within 3s")
    }
    if elapsed := time.Since(start); elapsed > 3*time.Second {
        t.Fatalf("drain took %v, want <= 3s", elapsed)
    }

    // new connections must be refused after shutdown
    if _, err := client.Dial(addr); err == nil {
        t.Fatalf("expected dial to fail after shutdown")
    }
}
