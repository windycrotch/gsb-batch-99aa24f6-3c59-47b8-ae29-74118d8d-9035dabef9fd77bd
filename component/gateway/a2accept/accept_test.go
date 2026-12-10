package a2accept

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/joyparty/nodehub/cluster"
	"github.com/joyparty/nodehub/component/gateway"
	"github.com/joyparty/nodehub/proto/nh"
	"github.com/oklog/ulid/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func a2BizReq(id uint32, code int32, nodeID string) *nh.Request {
	b := nh.Request_builder{
		Id:          id,
		ServiceCode: code,
		Method:      "Enter",
		Data:        a2PayloadBytes(),
	}
	if nodeID != "" {
		b.NodeId = nodeID
	}
	return b.Build()
}

func a2AssertOK(t *testing.T, reply *nh.Reply) {
	t.Helper()
	if reply == nil {
		t.Fatal("nil reply")
	}
	if reply.GetCode() == int32(nh.ReplyCode_RPC_ERROR) {
		rpcErr := &nh.RPCError{}
		_ = proto.Unmarshal(reply.GetData(), rpcErr)
		t.Fatalf("unexpected RPC error: code=%s msg=%s",
			status.FromProto(rpcErr.GetStatus()).Code(), rpcErr.GetStatus().GetMessage())
	}
	if len(reply.GetData()) != 1024 {
		t.Fatalf("downstream payload length = %d, want 1024", len(reply.GetData()))
	}
}

func a2RPCStatusCode(t *testing.T, reply *nh.Reply) codes.Code {
	t.Helper()
	if reply.GetCode() != int32(nh.ReplyCode_RPC_ERROR) {
		return codes.OK
	}
	rpcErr := &nh.RPCError{}
	if err := proto.Unmarshal(reply.GetData(), rpcErr); err != nil {
		t.Fatalf("unmarshal RPCError: %v", err)
	}
	return status.FromProto(rpcErr.GetStatus()).Code()
}

func a2WaitSessions(t *testing.T, h *a2Harness, n int) {
	t.Helper()
	a2WaitCond(t, 8*time.Second, func() bool { return h.p.SessionCount() == n },
		fmt.Sprintf("waiting %d sessions, got %d", n, h.p.SessionCount()))
}

// A1 真实TCP下重复登录：旧连接1秒内被关闭，新连接可正常转发
func TestA2Accept_DuplicateLoginOverTCP(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate})

	old := dialA2(t, h.addr)
	if err := old.auth("dup-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("dup-acct")
		return ok
	}, "old session registered")

	fresh := dialA2(t, h.addr)
	if err := fresh.auth("dup-acct"); err != nil {
		t.Fatal(err)
	}

	a2WaitCond(t, time.Second, old.eofReached, "old TCP connection must close within 1s")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := fresh.call(ctx, a2BizReq(2, loadCode, ""))
	if err != nil {
		t.Fatalf("new session forward: %v", err)
	}
	a2AssertOK(t, reply)

	var count int
	h.p.SessionHub().Range(func(gateway.Session) bool {
		count++
		return true
	})
	if count != 1 {
		t.Fatalf("hub must hold exactly 1 session, got %d", count)
	}
}

// A4 200个真实TCP并发重连同一账号，最终只剩1条存活连接
func TestA2Accept_200ConcurrentReconnects(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate})

	const n = 200
	clients := make([]*a2Client, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		c := dialA2(t, h.addr)
		clients[i] = c
		wg.Add(1)
		go func(c *a2Client) {
			defer wg.Done()
			_ = c.auth("hot-acct")
		}(c)
	}
	wg.Wait()

	a2WaitCond(t, 5*time.Second, func() bool {
		if _, ok := h.p.SessionHub().Load("hot-acct"); !ok {
			return false
		}
		var count int
		h.p.SessionHub().Range(func(gateway.Session) bool {
			count++
			return true
		})
		return count == 1
	}, "exactly one hub session for the account")

	a2WaitCond(t, 3*time.Second, func() bool {
		dead := 0
		for _, c := range clients {
			if c.eofReached() {
				dead++
			}
		}
		return dead >= n-1
	}, "at least 199 old connections closed")

	var survivor *a2Client
	for _, c := range clients {
		if !c.eofReached() {
			survivor = c
			break
		}
	}
	if survivor == nil {
		t.Fatal("no surviving client connection")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := survivor.call(ctx, a2BizReq(999, loadCode, ""))
	if err != nil {
		t.Fatalf("survivor forward: %v", err)
	}
	a2AssertOK(t, reply)
}

// A2 真实链路下断线保留期内重连沿用路由，过期后重新分配
func TestA2Accept_RouteRetentionReuse(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate},
		gateway.WithStateRouteTTL(time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c1 := dialA2(t, h.addr)
	if err := c1.auth("ret-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("ret-acct")
		return ok
	}, "c1 registered")

	r1, err := c1.call(ctx, a2BizReq(1, loadCode, ""))
	if err != nil {
		t.Fatalf("c1 call: %v", err)
	}
	a2AssertOK(t, r1)
	allocsAfterFirst := h.reg.allocCount.Load()
	if allocsAfterFirst != 1 {
		t.Fatalf("first request should allocate once, got %d", allocsAfterFirst)
	}

	// 断开旧连接，在保留期内重连
	c1.close()
	time.Sleep(150 * time.Millisecond)

	c2 := dialA2(t, h.addr)
	if err := c2.auth("ret-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("ret-acct")
		return ok
	}, "c2 registered")

	r2, err := c2.call(ctx, a2BizReq(2, loadCode, ""))
	if err != nil {
		t.Fatalf("c2 call: %v", err)
	}
	a2AssertOK(t, r2)
	if got := h.reg.allocCount.Load(); got != allocsAfterFirst {
		t.Fatalf("route should be reused within TTL: allocations %d -> %d", allocsAfterFirst, got)
	}

	// 再次断开并等待保留期过期，路由应被清除，重连后重新分配
	c2.close()
	time.Sleep(1700 * time.Millisecond)

	c3 := dialA2(t, h.addr)
	if err := c3.auth("ret-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("ret-acct")
		return ok
	}, "c3 registered")

	r3, err := c3.call(ctx, a2BizReq(3, loadCode, ""))
	if err != nil {
		t.Fatalf("c3 call: %v", err)
	}
	a2AssertOK(t, r3)
	if h.reg.allocCount.Load() <= allocsAfterFirst {
		t.Fatal("route should have expired and triggered a new allocation")
	}
}

// A3/A8 真实TCP + 真实gRPC上游：节点下线后auto改派、指定策略返回Aborted、恢复后可选中
func TestA2Accept_NodeDownAbortAndRecover(t *testing.T) {
	body := a2LoadBody()
	_, upstreamAddr, up := startA2Upstream(t, body)

	nodeA := cluster.NodeEntry{
		ID:    ulid.Make(),
		Name:  "node-A",
		State: cluster.NodeOK,
		GRPC: cluster.GRPCEntry{
			Endpoint: upstreamAddr,
			Services: []cluster.GRPCServiceDesc{
				{Name: "a2room.Room", Code: loadCode, Path: "/a2room.Room/", Public: true, Balancer: cluster.BalancerRandom, Stateful: true, Allocation: cluster.AutoAllocate},
				{Name: "a2room.Room", Code: serverCode, Path: "/a2room.Room/", Public: true, Balancer: cluster.BalancerRandom, Stateful: true, Allocation: cluster.ServerAllocate},
				{Name: "a2room.Room", Code: clientCode, Path: "/a2room.Room/", Public: true, Balancer: cluster.BalancerRandom, Stateful: true, Allocation: cluster.ClientAllocate},
			},
		},
	}
	nodeB := a2Node(loadCode, cluster.AutoAllocate, upstreamAddr)

	h := newA2HarnessWithNodes(t, []cluster.NodeEntry{nodeA, nodeB}, upstreamAddr, up, body)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// c1 首次请求通过队列强制分配到 nodeA 并建立路由
	c1 := dialA2(t, h.addr)
	if err := c1.auth("down-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("down-acct")
		return ok
	}, "c1 registered")

	h.reg.setQueue(nodeA.ID)
	r1, err := c1.call(ctx, a2BizReq(1, loadCode, ""))
	if err != nil {
		t.Fatalf("c1 first call: %v", err)
	}
	a2AssertOK(t, r1)
	if h.reg.lastAllocID() != nodeA.ID {
		t.Fatalf("first alloc = %v, want nodeA %v", h.reg.lastAllocID(), nodeA.ID)
	}

	// nodeA 下线：事件立即清理路由；后续auto请求改派到 nodeB
	h.reg.setState(nodeA.ID, cluster.NodeDown)
	a2WaitCond(t, 2*time.Second, func() bool { return h.reg.NodeUsable(nodeA.ID) == false }, "nodeA marked down")

	r2, err := c1.call(ctx, a2BizReq(2, loadCode, ""))
	if err != nil {
		t.Fatalf("c1 reroute call: %v", err)
	}
	a2AssertOK(t, r2)
	if h.reg.lastAllocID() != nodeB.ID {
		t.Fatalf("after down alloc = %v, want nodeB %v", h.reg.lastAllocID(), nodeB.ID)
	}

	// 服务端分配策略：通过网关管理接口把路由设置到已下线节点必须被拒绝
	c2 := dialA2(t, h.addr)
	if err := c2.auth("srv-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("srv-acct")
		return ok
	}, "c2 registered")

	gwSvc := h.p.NewGRPCService()
	_, err = gwSvc.SetServiceRoute(ctx, nh.SetServiceRouteRequest_builder{
		SessionId:   "srv-acct",
		ServiceCode: serverCode,
		NodeId:      nodeA.ID.String(),
	}.Build())
	if status.Code(err) != codes.Aborted {
		t.Fatalf("SetServiceRoute to down node: expected Aborted, got %v (%v)", status.Code(err), err)
	}

	// 客户端指定策略：显式请求已下线节点，客户端收到明确的 Aborted 错误
	c3 := dialA2(t, h.addr)
	if err := c3.auth("cli-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("cli-acct")
		return ok
	}, "c3 registered")

	r3, err := c3.call(ctx, a2BizReq(3, clientCode, nodeA.ID.String()))
	if err != nil {
		t.Fatalf("c3 call: %v", err)
	}
	if code := a2RPCStatusCode(t, r3); code != codes.Aborted {
		t.Fatalf("client-specified down node: expected Aborted reply, got %s", code)
	}

	// nodeA 恢复上线后，新账号的新请求应能重新选中它
	// （c1 已通过自动改派建立了到 nodeB 的路由，路由粘性使它继续使用 B，这是正确行为）
	h.reg.setState(nodeA.ID, cluster.NodeOK)

	c4 := dialA2(t, h.addr)
	if err := c4.auth("rec-acct"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("rec-acct")
		return ok
	}, "c4 registered")

	h.reg.setQueue(nodeA.ID)
	r4, err := c4.call(ctx, a2BizReq(4, loadCode, ""))
	if err != nil {
		t.Fatalf("c4 after recovery: %v", err)
	}
	a2AssertOK(t, r4)
	if h.reg.lastAllocID() != nodeA.ID {
		t.Fatalf("recovered node must be re-selectable: alloc = %v, want nodeA %v", h.reg.lastAllocID(), nodeA.ID)
	}
}

// A5 500条真实TCP连接下网关关闭：30秒内全部关闭并拒绝新连接
func TestA2Accept_StopCloses500TCP(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate})

	const n = 500
	clients := make([]*a2Client, n)
	for i := 0; i < n; i++ {
		c := dialA2(t, h.addr)
		clients[i] = c
		if err := c.auth(fmt.Sprintf("stop-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	a2WaitSessions(t, h, n)

	start := time.Now()
	h.stop(30 * time.Second)
	if d := time.Since(start); d > 30*time.Second {
		t.Fatalf("Stop took %v, exceeds 30s", d)
	}

	a2WaitCond(t, 5*time.Second, func() bool {
		for _, c := range clients {
			if !c.eofReached() {
				return false
			}
		}
		return true
	}, "all 500 clients disconnected")

	if c, err := net.DialTimeout("tcp", h.addr, time.Second); err == nil {
		_ = c.Close()
		t.Fatal("new TCP connection accepted after gateway stop")
	}
}

// A6 500并发、每请求1KB：转发延迟分位数（默认宽松断言；A2_STRICT_BUDGET=1 时按验收阈值断言）
func TestA2Accept_LoadLatencyBudget(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate})

	const n = 500
	clients := make([]*a2Client, n)
	for i := 0; i < n; i++ {
		c := dialA2(t, h.addr)
		clients[i] = c
		if err := c.auth(fmt.Sprintf("load-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	a2WaitSessions(t, h, n)

	runRound := func(round int) []time.Duration {
		lat := make([]time.Duration, n)
		var mu sync.Mutex
		var callErrs []error
		var wg sync.WaitGroup
		barrier := make(chan struct{})
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-barrier
				req := a2BizReq(uint32(1000+round*n+i), loadCode, "")
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				start := time.Now()
				reply, err := clients[i].call(ctx, req)
				lat[i] = time.Since(start)
				if err != nil {
					mu.Lock()
					callErrs = append(callErrs, fmt.Errorf("client %d: %w", i, err))
					mu.Unlock()
					return
				}
				if reply.GetCode() == int32(nh.ReplyCode_RPC_ERROR) || len(reply.GetData()) != 1024 {
					mu.Lock()
					callErrs = append(callErrs, fmt.Errorf("client %d: bad reply code=%d len=%d", i, reply.GetCode(), len(reply.GetData())))
					mu.Unlock()
				}
			}(i)
		}
		close(barrier)
		wg.Wait()
		if len(callErrs) > 0 {
			t.Fatalf("round %d: %d call errors, first: %v", round, len(callErrs), callErrs[0])
		}
		return lat
	}

	runRound(0) // 预热：建立gRPC连接与路由
	lat := runRound(1)

	sorted := append([]time.Duration(nil), lat...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p50 := sorted[n/2]
	p95 := sorted[int(float64(n)*0.95)]
	p99 := sorted[int(float64(n)*0.99)]
	max := sorted[n-1]

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("LOAD RESULT n=%d payload=1KB p50=%s p95=%s p99=%s max=%s upstreamCalls=%d goroutines=%d HeapAlloc=%dMB Sys=%dMB",
		n, p50, p95, p99, max, h.upstream.calls.Load(), runtime.NumGoroutine(),
		ms.HeapAlloc/1024/1024, ms.Sys/1024/1024)

	if os.Getenv("A2_STRICT_BUDGET") == "1" {
		if p95 > 200*time.Millisecond {
			t.Fatalf("P95 %s exceeds 200ms budget", p95)
		}
		if p99 > 500*time.Millisecond {
			t.Fatalf("P99 %s exceeds 500ms budget", p99)
		}
	} else {
		// 常规 go test ./... 下的防回归宽松阈值，避免共享机器负载导致偶发失败
		if p95 > 2*time.Second {
			t.Fatalf("P95 %s too high", p95)
		}
		if p99 > 5*time.Second {
			t.Fatalf("P99 %s too high", p99)
		}
	}
}

// A7 压测前后进程堆内存增长不超过200MB（防路由/会话/gRPC连接泄漏）
func TestA2Accept_MemoryGrowth(t *testing.T) {
	h := newA2Harness(t, map[int32]string{loadCode: cluster.AutoAllocate},
		gateway.WithStateRouteSweepInterval(50*time.Millisecond))

	const n = 200
	clients := make([]*a2Client, n)
	for i := 0; i < n; i++ {
		c := dialA2(t, h.addr)
		clients[i] = c
		_ = c.auth(fmt.Sprintf("mem-%d", i))
	}
	a2WaitSessions(t, h, n)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 20轮 × 200并发 × 1KB = 4000次转发；外加200次同账号重连 churn
	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _ = clients[i].call(ctx, a2BizReq(uint32(round*n+i+1), loadCode, ""))
			}(i)
		}
		wg.Wait()
	}

	// 同账号反复重连，制造会话/路由 churn
	for i := 0; i < 200; i++ {
		c := dialA2(t, h.addr)
		_ = c.auth("mem-hot")
		time.Sleep(2 * time.Millisecond)
		c.close()
	}
	// 最后保留一条该账号的存活连接，确认不变量仍然成立
	hot := dialA2(t, h.addr)
	if err := hot.auth("mem-hot"); err != nil {
		t.Fatal(err)
	}
	a2WaitCond(t, 3*time.Second, func() bool {
		_, ok := h.p.SessionHub().Load("mem-hot")
		return ok
	}, "hot account remains")

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	t.Logf("MEMORY growth HeapAlloc=%dMB (before=%dMB after=%dMB), Sys=%dMB, goroutines=%d",
		growth/1024/1024, before.HeapAlloc/1024/1024, after.HeapAlloc/1024/1024,
		after.Sys/1024/1024, runtime.NumGoroutine())

	if growth > 200*1024*1024 {
		t.Fatalf("heap growth %dMB exceeds 200MB", growth/1024/1024)
	}
}
