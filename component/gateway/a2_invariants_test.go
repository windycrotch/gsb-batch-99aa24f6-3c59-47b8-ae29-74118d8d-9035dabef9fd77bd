package gateway

// 本文件是 attempt-2 针对任务不变量的白盒验收测试。
// 所有辅助标识符均带 a2 前缀，避免与评测注入的同包测试文件产生符号冲突。

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/joyparty/nodehub/cluster"
	"github.com/joyparty/nodehub/event"
	"github.com/joyparty/nodehub/multicast"
	"github.com/joyparty/nodehub/proto/nh"
	"github.com/oklog/ulid/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const a2ServiceCode int32 = 2001

// ---------- 测试会话替身 ----------

type a2FakeSession struct {
	id         atomic.Value // string
	typ        string
	remoteAddr string
	lastRW     atomic.Value // time.Time

	mu             sync.Mutex
	closed         bool
	sent           []*nh.Reply
	sentAfterClose int

	closeOnce sync.Once
	closeC    chan struct{}
}

func a2NewSession(typ, remoteAddr string) *a2FakeSession {
	s := &a2FakeSession{
		typ:        typ,
		remoteAddr: remoteAddr,
		closeC:     make(chan struct{}),
	}
	s.id.Store(ulid.Make().String())
	s.lastRW.Store(time.Now())
	return s
}

func (s *a2FakeSession) Type() string              { return s.typ }
func (s *a2FakeSession) ID() string                { return s.id.Load().(string) }
func (s *a2FakeSession) SetID(id string)           { s.id.Store(id) }
func (s *a2FakeSession) SetMetadata(metadata.MD)   {}
func (s *a2FakeSession) MetadataCopy() metadata.MD { return metadata.MD{} }
func (s *a2FakeSession) LocalAddr() string         { return "127.0.0.1:0" }
func (s *a2FakeSession) RemoteAddr() string        { return s.remoteAddr }
func (s *a2FakeSession) LastRWTime() time.Time     { return s.lastRW.Load().(time.Time) }
func (s *a2FakeSession) LogValue() slog.Value      { return slog.GroupValue(slog.String("id", s.ID())) }
func (s *a2FakeSession) Recv(*nh.Request) error {
	<-s.closeC
	return io.EOF
}

func (s *a2FakeSession) Send(reply *nh.Reply) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		s.sentAfterClose++
		return errors.New("write to closed session")
	}
	s.sent = append(s.sent, reply)
	s.lastRW.Store(time.Now())
	return nil
}

func (s *a2FakeSession) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		close(s.closeC)
	})
	return nil
}

func (s *a2FakeSession) a2Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *a2FakeSession) a2SendsAfterClose() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sentAfterClose
}

// a2IDOnly 只实现Session接口，用于直接调用onDisconnect
type a2IDOnly struct{ id string }

func (f *a2IDOnly) Type() string              { return "test" }
func (f *a2IDOnly) ID() string                { return f.id }
func (f *a2IDOnly) SetID(string)              {}
func (f *a2IDOnly) SetMetadata(metadata.MD)   {}
func (f *a2IDOnly) MetadataCopy() metadata.MD { return metadata.MD{} }
func (f *a2IDOnly) Recv(*nh.Request) error    { return nil }
func (f *a2IDOnly) Send(*nh.Reply) error      { return nil }
func (f *a2IDOnly) LocalAddr() string         { return "" }
func (f *a2IDOnly) RemoteAddr() string        { return "" }
func (f *a2IDOnly) LastRWTime() time.Time     { return time.Now() }
func (f *a2IDOnly) Close() error              { return nil }
func (f *a2IDOnly) LogValue() slog.Value      { return slog.Value{} }

// ---------- 测试注册中心替身（实现完整可选接口） ----------

type a2FakeRegistry struct {
	mu         sync.RWMutex
	descs      map[int32]cluster.GRPCServiceDesc
	nodes      map[ulid.ULID]cluster.NodeEntry
	allocQueue []ulid.ULID
	conn       *grpc.ClientConn

	updateHandlers []func(cluster.NodeEntry)
	deleteHandlers []func(cluster.NodeEntry)
	allocCount     atomic.Int32
}

func a2NewRegistry(nodes ...cluster.NodeEntry) *a2FakeRegistry {
	r := &a2FakeRegistry{
		descs: map[int32]cluster.GRPCServiceDesc{},
		nodes: map[ulid.ULID]cluster.NodeEntry{},
		conn:  mustA2DialLazy(),
	}
	for _, n := range nodes {
		r.nodes[n.ID] = n
		for _, d := range n.GRPC.Services {
			r.descs[d.Code] = d
		}
	}
	return r
}

func mustA2DialLazy() *grpc.ClientConn {
	conn, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	return conn
}

func (r *a2FakeRegistry) GetGRPCDesc(code int32) (cluster.GRPCServiceDesc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.descs[code]
	return d, ok
}

func (r *a2FakeRegistry) AllocGRPCNode(code int32, _ cluster.Session) (ulid.ULID, error) {
	r.allocCount.Add(1)

	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.allocQueue) > 0 {
		id := r.allocQueue[0]
		r.allocQueue = r.allocQueue[1:]
		if n, ok := r.nodes[id]; ok && n.State == cluster.NodeOK {
			return id, nil
		}
	}

	for id, n := range r.nodes {
		if n.State != cluster.NodeOK {
			continue
		}
		for _, d := range n.GRPC.Services {
			if d.Code == code {
				return id, nil
			}
		}
	}
	return ulid.ULID{}, cluster.ErrNoNodeAvailable
}

func (r *a2FakeRegistry) GetGRPCConn(id ulid.ULID) (*grpc.ClientConn, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	n, ok := r.nodes[id]
	if !ok || n.State == cluster.NodeDown {
		return nil, cluster.ErrNodeNotFoundOrDown
	}
	return r.conn, nil
}

func (r *a2FakeRegistry) NodeUsable(id ulid.ULID) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	return ok && n.State != cluster.NodeDown
}

func (r *a2FakeRegistry) NodeServes(id ulid.ULID, code int32) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	if !ok {
		return false
	}
	for _, d := range n.GRPC.Services {
		if d.Code == code {
			return true
		}
	}
	return false
}

func (r *a2FakeRegistry) SnapshotNodes() map[ulid.ULID]cluster.NodeState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	states := make(map[ulid.ULID]cluster.NodeState, len(r.nodes))
	for id, n := range r.nodes {
		states[id] = n.State
	}
	return states
}

func (r *a2FakeRegistry) SubscribeUpdate(_ context.Context, h func(cluster.NodeEntry)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateHandlers = append(r.updateHandlers, h)
}

func (r *a2FakeRegistry) SubscribeDelete(_ context.Context, h func(cluster.NodeEntry)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleteHandlers = append(r.deleteHandlers, h)
}

func (r *a2FakeRegistry) a2SetState(id ulid.ULID, state cluster.NodeState) {
	r.mu.Lock()
	n := r.nodes[id]
	n.State = state
	r.nodes[id] = n
	handlers := append([]func(cluster.NodeEntry){}, r.updateHandlers...)
	r.mu.Unlock()

	for _, h := range handlers {
		h(n)
	}
}

func (r *a2FakeRegistry) a2Remove(id ulid.ULID) {
	r.mu.Lock()
	n := r.nodes[id]
	delete(r.nodes, id)
	handlers := append([]func(cluster.NodeEntry){}, r.deleteHandlers...)
	r.mu.Unlock()

	for _, h := range handlers {
		h(n)
	}
}

func (r *a2FakeRegistry) a2Add(n cluster.NodeEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[n.ID] = n
	for _, d := range n.GRPC.Services {
		r.descs[d.Code] = d
	}
}

func (r *a2FakeRegistry) a2DeleteNodeSilently(id ulid.ULID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.nodes, id)
}

// ---------- 事件队列 / multicast / 传输层替身 ----------

type a2FakeQueue struct {
	mu   sync.Mutex
	subs []chan []byte
}

func (q *a2FakeQueue) Topic() string { return "a2-test" }

func (q *a2FakeQueue) Publish(_ context.Context, payload []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, ch := range q.subs {
		select {
		case ch <- payload:
		default:
		}
	}
	return nil
}

func (q *a2FakeQueue) Subscribe(_ context.Context) (<-chan []byte, error) {
	ch := make(chan []byte, 256)
	q.mu.Lock()
	q.subs = append(q.subs, ch)
	q.mu.Unlock()
	return ch, nil
}

func (q *a2FakeQueue) Close() {}

type a2FakeMulticast struct {
	mu      sync.Mutex
	handler func(*nh.Multicast)
}

func (m *a2FakeMulticast) Subscribe(_ context.Context, h func(*nh.Multicast)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handler = h
	return nil
}

func (m *a2FakeMulticast) publish(msg *nh.Multicast) {
	m.mu.Lock()
	h := m.handler
	m.mu.Unlock()
	if h != nil {
		h(msg)
	}
}

type a2FakeTransporter struct {
	sessions chan Session
}

func a2NewTransporter() *a2FakeTransporter {
	return &a2FakeTransporter{sessions: make(chan Session)}
}

func (t *a2FakeTransporter) CompleteNodeEntry(*cluster.NodeEntry) {}
func (t *a2FakeTransporter) Serve(context.Context) (chan Session, error) {
	return t.sessions, nil
}
func (t *a2FakeTransporter) Shutdown(context.Context) error { return nil }

// ---------- 辅助 ----------

func a2TestProxy(t *testing.T, reg Registry, tr Transporter, opts ...Option) *Proxy {
	t.Helper()

	bus := event.NewBus(&a2FakeQueue{})
	mc := &a2FakeMulticast{}

	base := []Option{
		WithTransporter(tr),
		WithRegistry(reg),
		WithEventBus(bus),
		WithMulticast(mc),
		WithInitializer(func(_ context.Context, sess Session) (string, metadata.MD, error) {
			return sess.ID(), metadata.MD{}, nil
		}),
	}
	p, err := NewProxy(ulid.Make(), append(base, opts...)...)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	return p
}

func a2Node(code int32, stateful bool, allocation string) cluster.NodeEntry {
	return cluster.NodeEntry{
		ID:    ulid.Make(),
		Name:  "a2-node",
		State: cluster.NodeOK,
		GRPC: cluster.GRPCEntry{
			Endpoint: "127.0.0.1:1",
			Services: []cluster.GRPCServiceDesc{{
				Name:       "a2room.Room",
				Code:       code,
				Path:       "/a2room.Room/",
				Public:     true,
				Balancer:   cluster.BalancerRandom,
				Stateful:   stateful,
				Allocation: allocation,
			}},
		},
	}
}

func a2Wait(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout: %s", msg)
}

func a2StopCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func a2MulticastTo(t *testing.T, p *Proxy, sessID string) {
	t.Helper()
	mc := p.opts.Multicast.(*a2FakeMulticast)
	msg := nh.Multicast_builder{
		Receiver: []string{sessID},
		Content: nh.Reply_builder{
			ServiceCode: a2ServiceCode,
			Code:        1,
		}.Build(),
	}.Build()
	mc.publish(msg)
}

func a2Request() *nh.Request {
	return nh.Request_builder{Id: 1, ServiceCode: a2ServiceCode, Method: "Enter"}.Build()
}

func a2MustDesc(t *testing.T, reg *a2FakeRegistry) cluster.GRPCServiceDesc {
	t.Helper()
	d, ok := reg.GetGRPCDesc(a2ServiceCode)
	if !ok {
		t.Fatal("service desc not found")
	}
	return d
}

func a2FirstNodeID(reg *a2FakeRegistry) ulid.ULID {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	for id := range reg.nodes {
		return id
	}
	return ulid.ULID{}
}

func a2Inner(sess Session) *a2FakeSession {
	if gs, ok := sess.(*guardedSession); ok {
		return gs.inner.(*a2FakeSession)
	}
	return sess.(*a2FakeSession)
}

var (
	_ Registry             = (*a2FakeRegistry)(nil)
	_ multicast.Subscriber = (*a2FakeMulticast)(nil)
	_ Transporter          = (*a2FakeTransporter)(nil)
)

// ---------- 验收测试 ----------

// A1：同一账号新连接建立后，旧连接在1秒内关闭且不再收到下行消息
func TestA2_DuplicateLogin_OnlyNewAlive(t *testing.T) {
	reg := a2NewRegistry(a2Node(a2ServiceCode, true, cluster.AutoAllocate))
	tr := a2NewTransporter()
	p := a2TestProxy(t, reg, tr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	old := a2NewSession("tcp", "127.0.0.1:1")
	old.SetID("a2-account-1")
	if _, _, ok := p.SessionHub().Swap(old); !ok {
		t.Fatal("store old session")
	}

	fresh := a2NewSession("tcp", "127.0.0.1:2")
	fresh.SetID("a2-account-1")
	tr.sessions <- fresh

	a2Wait(t, time.Second, old.a2Closed, "old session must close within 1s")

	a2MulticastTo(t, p, "a2-account-1")
	if n := old.a2SendsAfterClose(); n != 0 {
		t.Fatalf("old session received %d messages after close", n)
	}

	cur, ok := p.SessionHub().Load("a2-account-1")
	if !ok {
		t.Fatal("new session missing from hub")
	}
	if a2Inner(cur) != fresh {
		t.Fatal("hub does not hold the new session")
	}
	if gs, ok := cur.(*guardedSession); !ok || gs.Closed() {
		t.Fatal("hub session must be an open guarded session")
	}
}

// A4：200个并发重连最终只有1条存活连接
func TestA2_ConcurrentRelogin_SingleLive(t *testing.T) {
	reg := a2NewRegistry(a2Node(a2ServiceCode, true, cluster.AutoAllocate))
	tr := a2NewTransporter()
	p := a2TestProxy(t, reg, tr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	const n = 200
	sessions := make([]*a2FakeSession, 0, n)
	for i := 0; i < n; i++ {
		s := a2NewSession("tcp", "127.0.0.1:1")
		s.SetID("a2-hot")
		sessions = append(sessions, s)
		tr.sessions <- s
	}

	a2Wait(t, 3*time.Second, func() bool {
		dead := 0
		for _, s := range sessions {
			if s.a2Closed() {
				dead++
			}
		}
		return dead >= n-1
	}, "all but one session must be closed")

	var live int32
	p.SessionHub().Range(func(Session) bool {
		atomic.AddInt32(&live, 1)
		return true
	})
	if live != 1 {
		t.Fatalf("expected exactly 1 hub session, got %d", live)
	}

	cur, ok := p.SessionHub().Load("a2-hot")
	if !ok {
		t.Fatal("no live session in hub")
	}
	if gs, ok := cur.(*guardedSession); !ok || gs.Closed() {
		t.Fatal("hub keeps a closed session")
	}
}

// A2：断线后路由保留，重连沿用；超过保留期未重连才清除
func TestA2_Disconnect_RetentionAndReuse(t *testing.T) {
	reg := a2NewRegistry(a2Node(a2ServiceCode, true, cluster.AutoAllocate))
	tr := a2NewTransporter()
	p := a2TestProxy(t, reg, tr, WithStateRouteTTL(2*time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	p.stateTable.Store("a2-account-2", a2ServiceCode, a2FirstNodeID(reg))

	p.onDisconnect(a2StopCtx(t, time.Second), &a2IDOnly{id: "a2-account-2"})

	if _, ok := p.stateTable.Find("a2-account-2", a2ServiceCode); !ok {
		t.Fatal("route removed immediately after disconnect")
	}

	fresh := a2NewSession("tcp", "127.0.0.1:1")
	fresh.SetID("a2-account-2")
	tr.sessions <- fresh

	a2Wait(t, time.Second, func() bool {
		sess, ok := p.SessionHub().Load("a2-account-2")
		return ok && a2Inner(sess) == fresh
	}, "reconnect session not registered")

	if _, ok := p.stateTable.Find("a2-account-2", a2ServiceCode); !ok {
		t.Fatal("route lost after reconnect")
	}

	// 再次断开且不重连，超过保留期后路由必须被清除
	_ = fresh.Close()
	a2Wait(t, 5*time.Second, func() bool {
		_, ok := p.stateTable.Find("a2-account-2", a2ServiceCode)
		return !ok
	}, "route should be removed after TTL expiry")
}

// A3/A8：节点下线2秒内路由失效；auto重分配，指定策略返回Aborted
func TestA2_NodeDown_RoutesInvalidated(t *testing.T) {
	nodeA := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	nodeB := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	reg := a2NewRegistry(nodeA, nodeB)
	p := a2TestProxy(t, reg, a2NewTransporter())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	sess3 := a2NewSession("tcp", "127.0.0.1:1")
	sess3.SetID("a2-account-3")
	p.stateTable.Store("a2-account-3", a2ServiceCode, nodeA.ID)

	reg.a2SetState(nodeA.ID, cluster.NodeDown)
	a2Wait(t, 2*time.Second, func() bool {
		_, ok := p.stateTable.Find("a2-account-3", a2ServiceCode)
		return !ok
	}, "route to down node must be invalidated within 2s")

	desc := a2MustDesc(t, reg)
	conn, err := p.getUpstream(sess3, a2Request(), desc)
	if err != nil {
		t.Fatalf("auto allocate should pick live node: %v", err)
	}
	if conn == nil {
		t.Fatal("nil conn")
	}
	nodeID, ok := p.stateTable.Find("a2-account-3", a2ServiceCode)
	if !ok || nodeID == nodeA.ID {
		t.Fatalf("expected route to live node, got %v (ok=%v)", nodeID, ok)
	}

	// server 指定策略 + 残留路由指向下线节点 => Aborted
	sess4 := a2NewSession("tcp", "127.0.0.1:9")
	sess4.SetID("a2-account-4")
	p.stateTable.Store("a2-account-4", a2ServiceCode, nodeA.ID)

	serverDesc := desc
	serverDesc.Allocation = cluster.ServerAllocate
	_, err = p.getUpstream(sess4, a2Request(), serverDesc)
	if status.Code(err) != codes.Aborted {
		t.Fatalf("server policy: expected Aborted, got %v (%v)", status.Code(err), err)
	}

	// client 指定策略显式请求下线节点 => Aborted 且残留路由被清除
	clientDesc := desc
	clientDesc.Allocation = cluster.ClientAllocate
	req := a2Request()
	req.SetNodeId(nodeA.ID.String())
	p.stateTable.Store("a2-account-4", a2ServiceCode, nodeA.ID)

	_, err = p.getUpstream(sess4, req, clientDesc)
	if status.Code(err) != codes.Aborted {
		t.Fatalf("client policy: expected Aborted, got %v (%v)", status.Code(err), err)
	}
	if _, ok := p.stateTable.Find("a2-account-4", a2ServiceCode); ok {
		t.Fatal("stale route to down node must be removed")
	}
}

// A8：节点从发现中消失后路由失效，恢复上线后可重新选中
func TestA2_NodeRemovedAndRecovered(t *testing.T) {
	nodeA := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	nodeB := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	reg := a2NewRegistry(nodeA, nodeB)
	p := a2TestProxy(t, reg, a2NewTransporter())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	p.stateTable.Store("a2-account-5", a2ServiceCode, nodeA.ID)
	reg.a2Remove(nodeA.ID)

	a2Wait(t, 2*time.Second, func() bool {
		_, ok := p.stateTable.Find("a2-account-5", a2ServiceCode)
		return !ok
	}, "route to removed node must be invalidated within 2s")

	recovered := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	reg.a2Add(recovered)

	sess := a2NewSession("tcp", "127.0.0.1:1")
	sess.SetID("a2-account-6")
	if _, err := p.getUpstream(sess, a2Request(), a2MustDesc(t, reg)); err != nil {
		t.Fatalf("allocate after recovery: %v", err)
	}
}

// 兜底扫描：没有收到节点事件时，残留路由在一个扫描周期内被清除
func TestA2_StateRoutePruneSweep(t *testing.T) {
	node := a2Node(a2ServiceCode, true, cluster.AutoAllocate)
	reg := a2NewRegistry(node)
	p := a2TestProxy(t, reg, a2NewTransporter(), WithStateRouteSweepInterval(50*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(a2StopCtx(t, 5*time.Second))

	p.stateTable.Store("a2-account-7", a2ServiceCode, node.ID)
	reg.a2DeleteNodeSilently(node.ID)

	a2Wait(t, 500*time.Millisecond, func() bool {
		_, ok := p.stateTable.Find("a2-account-7", a2ServiceCode)
		return !ok
	}, "stale route must be pruned by sweep")
}

// A5：网关关闭时全部会话关闭、计数归零，关闭后到达的连接被拒绝
func TestA2_ProxyStop_ClosesAllSessions(t *testing.T) {
	reg := a2NewRegistry(a2Node(a2ServiceCode, true, cluster.AutoAllocate))
	tr := a2NewTransporter()
	p := a2TestProxy(t, reg, tr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	const n = 500
	sessions := make([]*a2FakeSession, 0, n)
	for i := 0; i < n; i++ {
		s := a2NewSession("tcp", "127.0.0.1:1")
		s.SetID("a2-stop-" + ulid.Make().String())
		sessions = append(sessions, s)
		tr.sessions <- s
	}

	a2Wait(t, 5*time.Second, func() bool { return p.SessionCount() == n }, "sessions not all connected")

	start := time.Now()
	p.Stop(a2StopCtx(t, 30*time.Second))
	if d := time.Since(start); d > 30*time.Second {
		t.Fatalf("stop took %v, exceeds 30s", d)
	}

	for _, s := range sessions {
		if !s.a2Closed() {
			t.Fatal("session not closed after proxy stop")
		}
	}
	if p.SessionCount() != 0 {
		t.Fatalf("session count = %d after stop", p.SessionCount())
	}

	late := a2NewSession("tcp", "127.0.0.1:1")
	late.SetID("a2-late")
	tr.sessions <- late
	a2Wait(t, time.Second, late.a2Closed, "late session must be rejected after stop")
}

// 管理接口设置路由时拒绝指向离线节点
func TestA2_SetServiceRoute_RejectsOfflineNode(t *testing.T) {
	nodeA := a2Node(a2ServiceCode, true, cluster.ServerAllocate)
	nodeB := a2Node(a2ServiceCode, true, cluster.ServerAllocate)
	reg := a2NewRegistry(nodeA, nodeB)
	p := a2TestProxy(t, reg, a2NewTransporter())

	svc := p.NewGRPCService().(*gwService)
	sess := a2NewSession("tcp", "127.0.0.1:1")
	sess.SetID("a2-route")
	p.SessionHub().Store(sess)

	setRoute := func(id ulid.ULID) error {
		_, err := svc.SetServiceRoute(context.Background(), nh.SetServiceRouteRequest_builder{
			SessionId:   "a2-route",
			ServiceCode: a2ServiceCode,
			NodeId:      id.String(),
		}.Build())
		return err
	}

	if err := setRoute(nodeA.ID); err != nil {
		t.Fatalf("set route to online node: %v", err)
	}

	reg.a2SetState(nodeA.ID, cluster.NodeDown)
	if err := setRoute(nodeA.ID); err == nil {
		t.Fatal("expected error when setting route to offline node")
	}
}

// 默认保留期必须是5分钟、扫描间隔1秒
func TestA2_DefaultTimings(t *testing.T) {
	p := a2TestProxy(t, a2NewRegistry(), a2NewTransporter())
	if p.opts.StateRouteTTL != 5*time.Minute {
		t.Fatalf("default TTL = %v, want 5m", p.opts.StateRouteTTL)
	}
	if p.opts.StateRouteSweepInterval != time.Second {
		t.Fatalf("default sweep = %v, want 1s", p.opts.StateRouteSweepInterval)
	}
}

// 一个账号的多个服务路由指向同一下线节点时必须全部清理（基线CleanNode提前return的缺陷）
func TestA2_StateTable_CleanNodeClearsAllServices(t *testing.T) {
	st := newStateTable()
	nodeID := ulid.Make()
	st.Store("a2-multi", 1, nodeID)
	st.Store("a2-multi", 2, nodeID)
	st.Store("a2-multi", 3, ulid.Make())

	st.CleanNode(nodeID)

	if _, ok := st.Find("a2-multi", 1); ok {
		t.Fatal("service 1 route not cleaned")
	}
	if _, ok := st.Find("a2-multi", 2); ok {
		t.Fatal("service 2 route not cleaned")
	}
	if _, ok := st.Find("a2-multi", 3); !ok {
		t.Fatal("route to other node must be kept")
	}
}
