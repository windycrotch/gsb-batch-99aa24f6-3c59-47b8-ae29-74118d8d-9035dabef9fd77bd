package a2accept

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/joyparty/nodehub/cluster"
	"github.com/joyparty/nodehub/component/gateway"
	"github.com/joyparty/nodehub/event"
	"github.com/joyparty/nodehub/internal/codec"
	"github.com/joyparty/nodehub/multicast"
	"github.com/joyparty/nodehub/proto/nh"
	"github.com/oklog/ulid/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	loadCode   int32 = 3001
	serverCode int32 = 3002
	clientCode int32 = 3003

	// a2BusinessCode 是上游正常下行消息的类型码，不能使用 1
	// （1 是 nh.ReplyCode_RPC_ERROR，网关错误回复专用）
	a2BusinessCode int32 = 1001
)

// ---------- 内存队列 / multicast 替身 ----------

type a2Queue struct {
	mu   sync.Mutex
	subs []chan []byte
}

func (q *a2Queue) Topic() string { return "a2-accept" }

func (q *a2Queue) Publish(_ context.Context, payload []byte) error {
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

func (q *a2Queue) Subscribe(_ context.Context) (<-chan []byte, error) {
	ch := make(chan []byte, 512)
	q.mu.Lock()
	q.subs = append(q.subs, ch)
	q.mu.Unlock()
	return ch, nil
}

func (q *a2Queue) Close() {}

type a2MC struct{}

func (*a2MC) Subscribe(context.Context, func(*nh.Multicast)) error { return nil }

var _ multicast.Subscriber = (*a2MC)(nil)

// ---------- 注册中心替身（实现 gateway.Registry 及可选能力） ----------

type a2Registry struct {
	mu         sync.RWMutex
	descs      map[int32]cluster.GRPCServiceDesc
	nodes      map[ulid.ULID]cluster.NodeEntry
	queue      []ulid.ULID
	conn       *grpc.ClientConn
	lastAlloc  ulid.ULID
	allocCount atomic.Int64

	updateHandlers []func(cluster.NodeEntry)
	deleteHandlers []func(cluster.NodeEntry)
}

func newA2Registry(upstreamAddr string, nodes ...cluster.NodeEntry) *a2Registry {
	conn, err := grpc.NewClient(upstreamAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	r := &a2Registry{
		descs: map[int32]cluster.GRPCServiceDesc{},
		nodes: map[ulid.ULID]cluster.NodeEntry{},
		conn:  conn,
	}
	for _, n := range nodes {
		r.nodes[n.ID] = n
		for _, d := range n.GRPC.Services {
			r.descs[d.Code] = d
		}
	}
	return r
}

func (r *a2Registry) GetGRPCDesc(code int32) (cluster.GRPCServiceDesc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.descs[code]
	return d, ok
}

func (r *a2Registry) AllocGRPCNode(code int32, _ cluster.Session) (ulid.ULID, error) {
	r.allocCount.Add(1)

	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.queue) > 0 {
		id := r.queue[0]
		r.queue = r.queue[1:]
		if n, ok := r.nodes[id]; ok && n.State == cluster.NodeOK {
			r.lastAlloc = id
			return id, nil
		}
	}

	for id, n := range r.nodes {
		if n.State != cluster.NodeOK {
			continue
		}
		for _, d := range n.GRPC.Services {
			if d.Code == code {
				r.lastAlloc = id
				return id, nil
			}
		}
	}
	return ulid.ULID{}, cluster.ErrNoNodeAvailable
}

func (r *a2Registry) GetGRPCConn(id ulid.ULID) (*grpc.ClientConn, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	if !ok || n.State == cluster.NodeDown {
		return nil, cluster.ErrNodeNotFoundOrDown
	}
	return r.conn, nil
}

func (r *a2Registry) NodeUsable(id ulid.ULID) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	return ok && n.State != cluster.NodeDown
}

func (r *a2Registry) NodeServes(id ulid.ULID, code int32) bool {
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

func (r *a2Registry) SnapshotNodes() map[ulid.ULID]cluster.NodeState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	states := make(map[ulid.ULID]cluster.NodeState, len(r.nodes))
	for id, n := range r.nodes {
		states[id] = n.State
	}
	return states
}

func (r *a2Registry) SubscribeUpdate(_ context.Context, h func(cluster.NodeEntry)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateHandlers = append(r.updateHandlers, h)
}

func (r *a2Registry) SubscribeDelete(_ context.Context, h func(cluster.NodeEntry)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleteHandlers = append(r.deleteHandlers, h)
}

func (r *a2Registry) setState(id ulid.ULID, state cluster.NodeState) {
	r.mu.Lock()
	n := r.nodes[id]
	n.State = state
	r.nodes[id] = n
	hs := append([]func(cluster.NodeEntry){}, r.updateHandlers...)
	r.mu.Unlock()
	for _, h := range hs {
		h(n)
	}
}

func (r *a2Registry) remove(id ulid.ULID) {
	r.mu.Lock()
	n := r.nodes[id]
	delete(r.nodes, id)
	hs := append([]func(cluster.NodeEntry){}, r.deleteHandlers...)
	r.mu.Unlock()
	for _, h := range hs {
		h(n)
	}
}

func (r *a2Registry) add(n cluster.NodeEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[n.ID] = n
	for _, d := range n.GRPC.Services {
		r.descs[d.Code] = d
	}
}

func (r *a2Registry) setQueue(ids ...ulid.ULID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queue = append([]ulid.ULID(nil), ids...)
}

func (r *a2Registry) lastAllocID() ulid.ULID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastAlloc
}

func (r *a2Registry) close() { _ = r.conn.Close() }

var _ gateway.Registry = (*a2Registry)(nil)

// ---------- 真实 gRPC 上游 ----------

type a2Upstream struct {
	payload []byte
	calls   atomic.Int64
}

func startA2Upstream(t *testing.T, payload []byte) (*grpc.Server, string, *a2Upstream) {
	t.Helper()

	u := &a2Upstream{payload: payload}
	sd := grpc.ServiceDesc{
		ServiceName: "a2room.Room",
		Methods: []grpc.MethodDesc{{
			MethodName: "Enter",
			Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := &emptypb.Empty{}
				if err := dec(in); err != nil {
					return nil, err
				}
				u.calls.Add(1)
				return nh.Reply_builder{
					ServiceCode: loadCode,
					Code:        a2BusinessCode,
					Data:        u.payload,
				}.Build(), nil
			},
		}},
	}

	gs := grpc.NewServer()
	// 方法处理器通过闭包直接使用 u，因此无需注册实现对象与 HandlerType
	gs.RegisterService(&sd, nil)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("upstream listen: %v", err)
	}
	go func() { _ = gs.Serve(lis) }()

	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return gs, lis.Addr().String(), u
}

// a2LoadBody 生成1KB负载内容
func a2LoadBody() []byte {
	body := make([]byte, 1024)
	for i := range body {
		body[i] = byte(i*7 + 1)
	}
	return body
}

// a2PayloadBytes 构造一个合法的 protobuf 消息，内含 1KB bytes 字段，
// 使网关 newEmptyMessage 把 Request.Data 反序列化进 emptypb.Empty 时不报错。
func a2PayloadBytes() []byte {
	body := a2LoadBody()
	out := make([]byte, 0, 3+len(body))
	out = append(out, 0x0A) // field 1, wire type 2 (length-delimited)
	// varint 1024 = 0x80 0x08
	out = append(out, 0x80, 0x08)
	out = append(out, body...)
	return out
}

func a2Node(code int32, allocation string, endpoint string) cluster.NodeEntry {
	return cluster.NodeEntry{
		ID:    ulid.Make(),
		Name:  "a2-accept-node",
		State: cluster.NodeOK,
		GRPC: cluster.GRPCEntry{
			Endpoint: endpoint,
			Services: []cluster.GRPCServiceDesc{{
				Name:       "a2room.Room",
				Code:       code,
				Path:       "/a2room.Room/",
				Public:     true,
				Balancer:   cluster.BalancerRandom,
				Stateful:   true,
				Allocation: allocation,
			}},
		},
	}
}

// ---------- 端到端夹具 ----------

type a2Harness struct {
	t        *testing.T
	reg      *a2Registry
	p        *gateway.Proxy
	addr     string
	upstream *a2Upstream
	payload  []byte
	cancel   context.CancelFunc
}

func newA2Harness(t *testing.T, codes map[int32]string, opts ...gateway.Option) *a2Harness {
	t.Helper()

	body := a2LoadBody()
	_, upstreamAddr, up := startA2Upstream(t, body)

	nodes := make([]cluster.NodeEntry, 0, len(codes))
	for code, alloc := range codes {
		nodes = append(nodes, a2Node(code, alloc, upstreamAddr))
	}
	return newA2HarnessWithNodes(t, nodes, upstreamAddr, up, body, opts...)
}

func newA2HarnessWithNodes(t *testing.T, nodes []cluster.NodeEntry, upstreamAddr string, up *a2Upstream, body []byte, opts ...gateway.Option) *a2Harness {
	t.Helper()

	reg := newA2Registry(upstreamAddr, nodes...)
	t.Cleanup(reg.close)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("gateway listen: %v", err)
	}
	tr := gateway.BindTCPServer(lis)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	bus := event.NewBus(&a2Queue{})
	base := []gateway.Option{
		gateway.WithTransporter(tr),
		gateway.WithRegistry(reg),
		gateway.WithEventBus(bus),
		gateway.WithMulticast(&a2MC{}),
		gateway.WithInitializer(func(_ context.Context, sess gateway.Session) (string, metadata.MD, error) {
			req := &nh.Request{}
			if err := sess.Recv(req); err != nil {
				return "", nil, err
			}
			// 鉴权帧的 Data 即账号ID
			return string(req.GetData()), metadata.MD{}, nil
		}),
	}

	p, err := gateway.NewProxy(ulid.Make(), append(base, opts...)...)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start proxy: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		p.Stop(stopCtx)
	})

	return &a2Harness{
		t:        t,
		reg:      reg,
		p:        p,
		addr:     lis.Addr().String(),
		upstream: up,
		payload:  body,
		cancel:   cancel,
	}
}

func (h *a2Harness) stop(d time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	h.p.Stop(ctx)
}

func a2WaitCond(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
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

// ---------- 原始 TCP 客户端 ----------

type a2Client struct {
	conn    net.Conn
	r       *bufio.Reader
	writeMu sync.Mutex

	mu      sync.Mutex
	waiters map[uint32]chan *nh.Reply

	eofOnce sync.Once
	eof     chan struct{}
}

func dialA2(t *testing.T, addr string) *a2Client {
	t.Helper()
	// Windows 回环在数百连接快速建立、且多个测试包并发运行时，
	// 监听队列可能瞬时返回连接拒绝；像真实客户端一样短暂重试。
	var conn net.Conn
	var err error
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err = net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial gateway %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	c := &a2Client{
		conn:    conn,
		r:       bufio.NewReader(conn),
		waiters: map[uint32]chan *nh.Reply{},
		eof:     make(chan struct{}),
	}
	go c.readLoop()
	t.Cleanup(c.close)
	return c
}

func (c *a2Client) readLoop() {
	defer c.eofOnce.Do(func() { close(c.eof) })

	var sizeBuf [4]byte
	for {
		if _, err := io.ReadFull(c.r, sizeBuf[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(sizeBuf[:])
		if size == 0 || size > 8*1024*1024 {
			return
		}
		msg := make([]byte, size)
		if _, err := io.ReadFull(c.r, msg); err != nil {
			return
		}
		reply := &nh.Reply{}
		if err := proto.Unmarshal(msg, reply); err != nil {
			return
		}

		c.mu.Lock()
		ch := c.waiters[reply.GetRequestId()]
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- reply:
			default:
			}
		}
	}
}

func (c *a2Client) frame(data []byte) error {
	return codec.SendBytes(data, func(frame []byte) error {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		_, err := c.conn.Write(frame)
		return err
	})
}

// auth 发送鉴权帧（Data=账号ID），不等待回复
func (c *a2Client) auth(account string) error {
	req := nh.Request_builder{
		Id:     1,
		Method: "Authorize",
		Data:   []byte(account),
	}.Build()
	data, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	return c.frame(data)
}

// call 发送业务请求并等待匹配的Reply
func (c *a2Client) call(ctx context.Context, req *nh.Request) (*nh.Reply, error) {
	data, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}

	ch := make(chan *nh.Reply, 1)
	c.mu.Lock()
	c.waiters[req.GetId()] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiters, req.GetId())
		c.mu.Unlock()
	}()

	if err := c.frame(data); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case reply := <-ch:
		return reply, nil
	}
}

func (c *a2Client) close() {
	_ = c.conn.Close()
}

// eofReached 对端关闭了连接（读循环结束）
func (c *a2Client) eofReached() bool {
	select {
	case <-c.eof:
		return true
	default:
		return false
	}
}

// sendRaw 直接发送一帧（用于构造异常场景）
func (c *a2Client) sendRaw(req *nh.Request) error {
	data, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	return c.frame(data)
}
