package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/joyparty/gokit"
	"github.com/joyparty/nodehub/cluster"
	"github.com/joyparty/nodehub/component/rpc"
	"github.com/joyparty/nodehub/event"
	"github.com/joyparty/nodehub/internal/metrics"
	"github.com/joyparty/nodehub/logger"
	"github.com/joyparty/nodehub/proto/nh"
	"github.com/oklog/ulid/v2"
	"github.com/panjf2000/ants/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// WriteTimeout 网络连接写超时时间
var WriteTimeout = 5 * time.Second

// Session 连接会话
type Session interface {
	Type() string
	ID() string
	SetID(string)
	SetMetadata(metadata.MD)
	MetadataCopy() metadata.MD
	Recv(*nh.Request) error
	Send(*nh.Reply) error
	LocalAddr() string
	RemoteAddr() string
	LastRWTime() time.Time
	Close() error
	LogValue() slog.Value
}

// Proxy 客户端会话运行环境
type Proxy struct {
	nodeID       string
	opts         *Options
	sessions     *SessionHub
	sessionCount *atomic.Int32
	stateTable   *stateTable

	// cleanJobs 保留历史字段（基线版本使用time.AfterFunc管理断线清理），
	// 新的保留期机制由 disconnects + sweepDisconnects 实现，
	// 以避免定时器Stop/排空与并发重连之间的竞态。
	cleanJobs *gokit.MapOf[string, *time.Timer]

	// 断线账号的路由清理截止时间：sessionID => 截止时间
	disconnectMu sync.Mutex
	disconnects  map[string]time.Time

	stopOnce sync.Once
	done     chan struct{}

	// wg 跟踪连接接收循环与所有会话处理goroutine，关闭时等待它们退出
	wg sync.WaitGroup
}

// NewProxy 构造函数
func NewProxy(nodeID ulid.ULID, opt ...Option) (*Proxy, error) {
	p := &Proxy{
		nodeID:       nodeID.String(),
		opts:         newOptions(),
		sessions:     newSessionHub(),
		sessionCount: &atomic.Int32{},
		stateTable:   newStateTable(),
		cleanJobs:    gokit.NewMapOf[string, *time.Timer](),
		disconnects:  make(map[string]time.Time),
		done:         make(chan struct{}),
	}

	for _, fn := range opt {
		fn(p.opts)
	}

	if err := p.opts.Validate(); err != nil {
		return nil, err
	}
	return p, nil
}

// Name 服务名称
func (p *Proxy) Name() string {
	return "proxy"
}

// CompleteNodeEntry 补全节点信息
func (p *Proxy) CompleteNodeEntry(entry *cluster.NodeEntry) {
	p.opts.Transporter.CompleteNodeEntry(entry)
}

// Start 启动服务
func (p *Proxy) Start(ctx context.Context) error {
	p.init(ctx)

	sc, err := p.opts.Transporter.Serve(ctx)
	if err != nil {
		return fmt.Errorf("start transporter, %w", err)
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()

		for {
			select {
			case <-p.done:
				// 网关关闭后继续排空会话通道，避免传输层阻塞在投递新连接上；
				// 关闭期间建立的所有连接都会被立刻关闭。
				go func() {
					for sess := range sc {
						_ = sess.Close()
					}
				}()
				return
			case sess, ok := <-sc:
				if !ok {
					return
				}

				// 网关正在关闭时不再接收新连接
				if p.sessions.Closed() {
					_ = sess.Close()
					continue
				}

				p.wg.Add(1)
				if !p.submitTask(
					func() {
						defer p.wg.Done()
						p.handleSession(ctx, sess)
					},
					"handle session", "session", sess,
				) {
					p.wg.Done()
					_ = sess.Close()
				}
			}
		}
	}()

	return nil
}

// Stop 停止服务
//
// 先关闭全部会话并拒绝新会话，再停止传输层，最后在ctx期限内等待
// 会话处理goroutine退出。调用方应传入30秒左右的超时ctx，
// 以满足“30秒内关闭全部会话”的关停要求。
func (p *Proxy) Stop(ctx context.Context) {
	// 先拒绝新会话并关闭已有会话（内部并发关闭并等待）
	p.sessions.Close()

	p.stopOnce.Do(func() {
		close(p.done)
	})

	if err := p.opts.Transporter.Shutdown(ctx); err != nil && !errors.Is(err, net.ErrClosed) {
		logger.Error("shutdown gateway transporter", "error", err)
	}

	waited := make(chan struct{})
	go func() {
		defer close(waited)
		p.wg.Wait()
	}()

	select {
	case <-waited:
	case <-ctx.Done():
		logger.Error("gateway sessions did not stop before deadline", "gateway", p.nodeID)
	}
}

// NewGRPCService 网关管理服务
func (p *Proxy) NewGRPCService() nh.GatewayServer {
	return &gwService{
		sessionCount:   p.sessionCount,
		sessionHub:     p.sessions,
		stateTable:     p.stateTable,
		routeValidator: p.routeUsable,
	}
}

// SessionCount 当前会话数量
func (p *Proxy) SessionCount() int {
	return int(p.sessionCount.Load())
}

// SessionHub 会话集合
func (p *Proxy) SessionHub() *SessionHub {
	return p.sessions
}

func (p *Proxy) init(ctx context.Context) {
	p.opts.EventBus.Subscribe(ctx, func(ev event.UserConnected, _ time.Time) {
		if ev.GatewayID != p.nodeID {
			// 禁止同一个用户同时连接多个网关
			if sess, ok := p.sessions.Load(ev.UserID); ok {
				logger.Warn("close duplicate session, user connect to other gateway", "session", sess)
				_ = sess.Close()
			}

			// 如果用户已经连接到其它网关，则清除状态路由表中该用户的记录
			// 防止用户在多个网关之间反复连接后导致的状态混乱
			p.stateTable.CleanSession(ev.UserID)
			p.cancelDisconnectCleanup(ev.UserID)
		}
	})

	// 处理主动下行消息
	wgPool := gokit.NewPoolOf(func() *sync.WaitGroup {
		return &sync.WaitGroup{}
	})

	p.opts.Multicast.Subscribe(ctx, func(msg *nh.Multicast) {
		wg := wgPool.Get()
		defer wgPool.Put(wg)

		submit := ants.Submit
		if p := p.opts.GoPool; p != nil {
			submit = p.Submit
		}

		send := func(sess Session, msg *nh.Multicast) {
			logger.Debug("send multicast",
				"receiver", sess.ID(),
				"service", msg.GetContent().GetServiceCode(),
				"code", msg.GetContent().GetCode(),
				"time", msg.GetTime().AsTime().Format(time.RFC3339),
			)

			wg.Add(1)
			if err := submit(func() {
				defer wg.Done()

				p.sendReply(sess, msg.GetContent())
			}); err != nil {
				wg.Done()

				logger.Error("submit multicast task", "error", err)
			}
		}

		if len(msg.GetReceiver()) > 0 {
			for _, sessID := range msg.GetReceiver() {
				if sess, ok := p.sessions.Load(sessID); ok {
					send(sess, msg)
				}
			}
		} else if msg.GetToEveryone() {
			p.sessions.Range(func(sess Session) bool {
				send(sess, msg)
				return true
			})
		}

		// 一定要确保消息处理完毕以后才结束，否则会导致multicast stream特性不正常
		wg.Wait()
	})

	// 节点从服务发现中消失（etcd删除/租约过期/全量同步剔除）时，立刻清理路由。
	// 订阅能力是可选的：最小注册中心替身可能没有事件订阅，此时依靠请求路径上的
	// 存活校验与下面的兜底扫描保证路由不会指向不可用节点。
	if sub, ok := p.opts.Registry.(nodeDeleteSubscriber); ok {
		sub.SubscribeDelete(ctx, func(entry cluster.NodeEntry) {
			p.stateTable.CleanNode(entry.ID)
		})
	}

	// 支持节点状态更新订阅的注册中心（*cluster.Registry）还会在节点被标记
	// 为down时立刻清理路由；周期性扫描作为事件丢失时的兜底
	if sub, ok := p.opts.Registry.(nodeUpdateSubscriber); ok {
		sub.SubscribeUpdate(ctx, func(entry cluster.NodeEntry) {
			if entry.State == cluster.NodeDown {
				p.stateTable.CleanNode(entry.ID)
			}
		})
	}

	go p.sweepStateRoutes()
	go p.sweepDisconnects()
	go p.removeZombie()
}

// Handle 处理客户端连接
func (p *Proxy) handleSession(ctx context.Context, raw Session) {
	// 包装会话，保证关闭之后不会再有任何下行消息
	sess := newGuardedSession(raw)

	defer sess.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	logger.Info("handle connection", "addr", sess.RemoteAddr())
	if err := p.onConnect(ctx, sess); err != nil {
		if !errors.Is(err, io.EOF) {
			logger.Error("initialize connect", "error", err, "addr", sess.RemoteAddr())
		}
		return
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		p.onDisconnect(ctx, sess)
	}()

	p.sessionCount.Add(1)
	defer p.sessionCount.Add(-1)

	metrics.IncrGatewaySession(sess.Type())
	defer metrics.DecrGatewaySession(sess.Type())

	reqC := make(chan *nh.Request)
	defer close(reqC)
	go p.handleRequestStream(ctx, sess, reqC)

	logger.Info("session connected", "session", sess, "gateway", p.nodeID)
	defer logger.Info("session disconnected", "session", sess, "gateway", p.nodeID)

	for {
		select {
		case <-p.done:
			return
		default:
		}

		req := &nh.Request{}

		if err := sess.Recv(req); err != nil {
			if !errors.Is(err, io.EOF) {
				logger.Error("recv request", "error", err, "session", sess)
			}
			return
		}

		// 会话已经被同账号的新连接替换，不再处理它的任何请求
		if sess.Closed() {
			return
		}

		if req.GetStream() == "" {
			// 没有指定stream的消息，直接并发处理
			p.submitTask(
				func() { p.handleRequest(ctx, sess, req) },
				"submit request task", "session", sess, "req", req,
			)
		} else {
			select {
			case <-p.done:
				return
			case reqC <- req:
			}
		}
	}
}

func (p *Proxy) handleRequest(ctx context.Context, sess Session, req *nh.Request) {
	var err error

	defer func() {
		if err == nil {
			return
		}

		// 以status.Error()构造的错误，都会被下行通知到客户端
		if s, ok := status.FromError(err); ok {
			if s.Code() == codes.Unknown {
				// unknown错误，不下行详细的错误描述，避免泄露信息到客户端
				s = status.New(codes.Unknown, "unknown error")
			}

			reply, _ := nh.NewReply(int32(nh.ReplyCode_RPC_ERROR), nh.RPCError_builder{
				RequestService: req.GetServiceCode(),
				RequestMethod:  req.GetMethod(),
				Status:         s.Proto(),
			}.Build())
			reply.SetRequestId(req.GetId())
			p.sendReply(sess, reply)
		}
	}()

	var (
		conn   *grpc.ClientConn
		desc   cluster.GRPCServiceDesc
		method string
	)

	logRequest := p.logRequest(sess, req)
	defer func() { logRequest(ctx, conn, desc, method, err) }()

	pass, err := p.opts.RequestInterceptor(ctx, sess, req)
	if err != nil {
		err = fmt.Errorf("request interceptor, %w", err)
		return
	} else if !pass {
		err = errors.New("request interceptor denied")
		return
	}

	desc, ok := p.opts.Registry.GetGRPCDesc(req.GetServiceCode())
	if !ok {
		err = status.Errorf(codes.Unimplemented, "unknown service %d", req.GetServiceCode())
		return
	} else if !desc.Public {
		err = status.Errorf(codes.PermissionDenied, "request private service")
		return
	}

	conn, err = p.getUpstream(sess, req, desc)
	if err != nil {
		return
	}

	md := sess.MetadataCopy()
	md.Set(rpc.MDTransactionID, ulid.Make().String())
	md.Set(rpc.MDSessID, sess.ID())
	md.Set(rpc.MDGateway, p.nodeID)
	ctx = metadata.NewOutgoingContext(ctx, md)

	var cancel context.CancelFunc
	if timemout := p.opts.RequstTimeout; timemout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timemout)
		defer cancel()
	}

	input, err := newEmptyMessage(req.GetData())
	if err != nil {
		err = fmt.Errorf("unmarshal request data, %w", err)
		return
	}

	output := &nh.Reply{}
	method = path.Join(desc.Path, req.GetMethod())
	if err = conn.Invoke(ctx, method, input, output); err != nil {
		// 这里不要用fmt.Errorf()包装，否则fmt.Errorf()会污染status.Status.Message()，导致日志记录不必要的重复内容
		return
	}

	if req.GetNoReply() {
		return
	}

	output.SetRequestId(req.GetId())
	output.SetServiceCode(req.GetServiceCode())

	p.sendReply(sess, output)
}

func (p *Proxy) handleRequestStream(ctx context.Context, sess Session, reqC <-chan *nh.Request) {
	type worker struct {
		C      chan *nh.Request
		Active time.Time
	}

	workers := map[string]*worker{}
	defer func() {
		for _, w := range workers {
			close(w.C)
		}
	}()

	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			for stream, w := range workers {
				if time.Since(w.Active) > 1*time.Minute {
					close(w.C)
					delete(workers, stream)
				}
			}
		case req, ok := <-reqC:
			if !ok {
				return
			}

			w, ok := workers[req.GetStream()]
			if !ok {
				w = &worker{
					C: make(chan *nh.Request, 10),
				}
				workers[req.GetStream()] = w

				go func() {
					for req := range w.C {
						p.handleRequest(ctx, sess, req)
					}
				}()
			}

			select {
			case <-ctx.Done():
				return
			case w.C <- req:
				w.Active = time.Now()
			}
		}
	}
}

func (p *Proxy) onConnect(ctx context.Context, sess Session) error {
	userID, md, err := p.opts.Initializer(ctx, sess)
	if err != nil {
		return fmt.Errorf("deny by initializer, %w", err)
	} else if userID == "" {
		return errors.New("empty userID")
	} else if md == nil {
		md = metadata.MD{}
	}

	sess.SetID(userID)
	sess.SetMetadata(md)

	if err := p.opts.ConnectInterceptor(ctx, sess); err != nil {
		return err
	}

	// 账号重连：放弃之前断线留下的路由清理计划，重连后继续沿用原路由
	p.cancelDisconnectCleanup(sess.ID())

	// 原子地把新会话放进会话集合，并换出同账号的旧连接。
	// 200个并发重连同时到达时，每次Swap都是串行原子的，
	// 被换出的旧会话都会在这里被关闭，最终集合中只剩最后一个新会话。
	prev, loaded, ok := p.sessions.Swap(sess)
	if !ok {
		// 网关正在关闭，新连接直接失败，由handleSession的defer关闭底层连接
		return errors.New("gateway is shutting down")
	}

	// 旧连接必须立刻关闭；guardedSession的关闭标记会阻止任何后续下行写入
	if loaded && prev != nil {
		logger.Warn("close duplicate session", "session", prev)
		_ = prev.Close()
	}

	if err := p.opts.EventBus.Publish(ctx, event.UserConnected{
		UserID:     sess.ID(),
		GatewayID:  p.nodeID,
		RemoteAddr: sess.RemoteAddr(),
		Metadata:   md,
	}); err != nil {
		// 发布事件失败时回滚，避免会话残留在集合中
		p.sessions.Delete(sess)
		return fmt.Errorf("publish event, %w", err)
	}

	return nil
}

func (p *Proxy) onDisconnect(ctx context.Context, sess Session) {
	p.opts.DisconnectInterceptor(ctx, sess)

	// CompareAndDelete：只有集合中仍是本会话时才删除，
	// 被同账号新连接替换的旧连接断开不会删掉新会话
	p.sessions.Delete(sess)

	// 即使出错也不中断断开流程
	_ = p.opts.EventBus.Publish(ctx, event.UserDisconnected{
		UserID:     sess.ID(),
		GatewayID:  p.nodeID,
		RemoteAddr: sess.RemoteAddr(),
	})

	// 如果该账号已经通过另一条新连接在线，说明本次断开只是被替换的旧连接，
	// 状态路由必须保留，供新连接继续使用
	if cur, ok := p.sessions.Load(sess.ID()); ok && cur != sess {
		if gs, ok := cur.(*guardedSession); ok && gs.Closed() {
			// 集合中的新会话也已关闭，落入正常的保留期清理流程
			p.scheduleDisconnectCleanup(sess.ID())
			return
		}

		p.cancelDisconnectCleanup(sess.ID())
		return
	}

	// 账号确实离线：延迟StateRouteTTL，确认没有重连后才清除路由
	p.scheduleDisconnectCleanup(sess.ID())
}

// scheduleDisconnectCleanup 安排断线账号的路由清理截止时间
//
// 同一账号的保留期从最后一次断开时间开始计算。
func (p *Proxy) scheduleDisconnectCleanup(sessID string) {
	deadline := time.Now().Add(p.opts.StateRouteTTL)

	p.disconnectMu.Lock()
	defer p.disconnectMu.Unlock()

	if prev, ok := p.disconnects[sessID]; ok && prev.After(deadline) {
		deadline = prev
	}
	p.disconnects[sessID] = deadline
}

// cancelDisconnectCleanup 取消断线账号的路由清理计划（账号重连时调用）
func (p *Proxy) cancelDisconnectCleanup(sessID string) {
	p.disconnectMu.Lock()
	defer p.disconnectMu.Unlock()

	delete(p.disconnects, sessID)
}

// sweepDisconnects 周期性清理超过保留期且未重连的断线账号路由
func (p *Proxy) sweepDisconnects() {
	// 扫描间隔取保留期的1/5，保证清理及时且不会过于频繁
	interval := p.opts.StateRouteTTL / 5
	if interval <= 0 {
		interval = time.Millisecond
	} else if interval > time.Second {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.done:
			return
		case now := <-ticker.C:
			p.disconnectMu.Lock()
			expired := make([]string, 0, len(p.disconnects))
			for sessID, deadline := range p.disconnects {
				if !now.Before(deadline) {
					expired = append(expired, sessID)
				}
			}
			p.disconnectMu.Unlock()

			for _, sessID := range expired {
				// 保留期结束前账号又重连了，路由继续沿用
				if sess, ok := p.sessions.Load(sessID); ok {
					if gs, isGuarded := sess.(*guardedSession); !isGuarded || !gs.Closed() {
						p.cancelDisconnectCleanup(sessID)
						continue
					}
				}

				p.stateTable.CleanSession(sessID)
				p.cancelDisconnectCleanup(sessID)
			}
		}
	}
}

// sweepStateRoutes 周期性校验状态路由，删除指向已下线或已消失节点的残留路由。
//
// 节点上下线事件会立刻触发清理，这里是兜底：即使事件丢失，
// 路由也会在一个扫描周期（默认1秒）内失效，满足2秒内失效的要求。
func (p *Proxy) sweepStateRoutes() {
	snap, ok := p.opts.Registry.(nodeSnapshotRegistry)
	if !ok {
		// 最小Registry没有节点状态快照能力，依赖事件订阅与请求路径上的存活校验
		return
	}

	interval := p.opts.StateRouteSweepInterval
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			states := snap.SnapshotNodes()
			removed := p.stateTable.PruneRoutes(func(nodeID ulid.ULID) bool {
				state, ok := states[nodeID]
				return ok && state != cluster.NodeDown
			})

			if removed > 0 {
				logger.Info("prune stale state routes", "gateway", p.nodeID, "routes", removed)
			}
		}
	}
}

// routeUsable 判断状态路由指向的节点是否仍然在线且提供该服务
func (p *Proxy) routeUsable(nodeID ulid.ULID, serviceCode int32) bool {
	if lr, ok := p.opts.Registry.(routeLivenessRegistry); ok {
		return lr.NodeUsable(nodeID) && lr.NodeServes(nodeID, serviceCode)
	}

	// 兼容只实现最小接口的注册中心：能取到连接即认为节点可用。
	// 真实的*cluster.Registry实现了routeLivenessRegistry，不会走到这里。
	conn, err := p.opts.Registry.GetGRPCConn(nodeID)
	if conn != nil {
		// 连接由注册中心统一缓存和关闭，这里不能Close
		_ = conn
	}
	return err == nil
}

// getUpstream 根据请求选择上游节点并获取连接
func (p *Proxy) getUpstream(sess Session, req *nh.Request, desc cluster.GRPCServiceDesc) (conn *grpc.ClientConn, err error) {
	serviceCode := req.GetServiceCode()

	// 无状态服务，根据负载均衡策略选择一个节点发送
	if !desc.Stateful {
		nodeID, aerr := p.opts.Registry.AllocGRPCNode(serviceCode, sess)
		if aerr != nil {
			return nil, status.Errorf(codes.Aborted, "pick grpc node, %v", aerr)
		}

		return p.dialNode(nodeID)
	}

	// 客户端指定节点：每次指定都记录下来，后续不指定时继续使用
	if desc.Allocation == cluster.ClientAllocate && req.GetNodeId() != "" {
		nodeID, perr := ulid.Parse(req.GetNodeId())
		if perr != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid request.NodeId, %s", req.GetNodeId())
		}

		if !p.routeUsable(nodeID, serviceCode) {
			// 清理可能存在的、指向已下线/已消失节点的残留路由
			p.stateTable.Remove(sess.ID(), serviceCode)
			return nil, status.Error(codes.Aborted, "requested node is offline")
		}

		p.stateTable.Store(sess.ID(), serviceCode, nodeID)
		return p.dialNode(nodeID)
	}

	// 从状态路由表查询节点ID
	if nodeID, ok := p.stateTable.Find(sess.ID(), serviceCode); ok {
		if p.routeUsable(nodeID, serviceCode) {
			return p.dialNode(nodeID)
		}

		// 路由指向的节点已经下线或消失，先清理残留路由
		p.stateTable.Remove(sess.ID(), serviceCode)

		// 服务端/客户端指定策略不会自动改派，返回明确的中止错误，
		// 由服务端重新分配或客户端改指其它节点；不能继续向已关闭连接发起调用
		if desc.Allocation != cluster.AutoAllocate {
			return nil, status.Error(codes.Aborted, "allocated node is offline")
		}

		// 自动分配策略：落到下面的重新分配逻辑，选择在线节点重建路由
	}

	// 非自动分配策略，没有找到节点就中断请求
	if desc.Allocation != cluster.AutoAllocate {
		return nil, status.Error(codes.Aborted, "no node allocated")
	}

	// 自动分配策略，根据负载均衡策略选择一个在线节点
	nodeID, aerr := p.opts.Registry.AllocGRPCNode(serviceCode, sess)
	if aerr != nil {
		return nil, status.Errorf(codes.Aborted, "pick grpc node, %v", aerr)
	}

	conn, err = p.dialNode(nodeID)
	if err != nil {
		return nil, err
	}

	// 只有成功拿到连接才记录路由，避免写入一条不可用路由
	p.stateTable.Store(sess.ID(), serviceCode, nodeID)
	return conn, nil
}

// dialNode 获取节点连接，节点已下线/消失时返回Aborted错误
func (p *Proxy) dialNode(nodeID ulid.ULID) (*grpc.ClientConn, error) {
	conn, err := p.opts.Registry.GetGRPCConn(nodeID)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "get grpc conn, %v", err)
	}
	return conn, nil
}

func (p *Proxy) logRequest(sess Session, req *nh.Request) func(context.Context, *grpc.ClientConn, cluster.GRPCServiceDesc, string, error) {
	start := time.Now()

	return func(ctx context.Context, upstream *grpc.ClientConn, desc cluster.GRPCServiceDesc, method string, err error) {
		// 如果method为空，说明还没有到达请求阶段
		if method != "" {
			metrics.IncrGRPCRequests(method, err, start)
		}

		if err == nil && p.opts.RequestLogger == nil {
			return
		}

		logValues := []any{
			"gateway", p.nodeID,
			"session", sess,
			"req", req,
			"duration", time.Since(start).String(),
		}

		if name := desc.Name; name != "" {
			logValues = append(logValues, "service", name)
		}

		if upstream != nil {
			logValues = append(logValues, "upstream", upstream.Target())
		}

		if md, ok := metadata.FromOutgoingContext(ctx); ok {
			if v := md.Get(rpc.MDTransactionID); len(v) > 0 {
				logValues = append(logValues, "transID", v[0])
			}
		}

		if err == nil {
			p.opts.RequestLogger.Info("handle request", logValues...)
		} else {
			if s, ok := status.FromError(err); ok {
				logValues = append(logValues, "error", s.Message(), "grpcCode", s.Code().String())
			} else {
				logValues = append(logValues, "error", err)
			}

			if p.opts.RequestLogger == nil {
				logger.Error("handle request", logValues...)
			} else {
				p.opts.RequestLogger.Error("handle request", logValues...)
			}
		}
	}
}

func (p *Proxy) submitTask(task func(), logMsg string, logArgs ...any) bool {
	var submit func(func()) error
	if pool := p.opts.GoPool; pool != nil {
		submit = pool.Submit
	} else {
		submit = ants.Submit
	}

	if err := submit(task); err != nil {
		logArgs = append(logArgs, "error", err)
		logger.Error(logMsg, logArgs...)
		return false
	}
	return true
}

func (p *Proxy) sendReply(sess Session, reply *nh.Reply) {
	if err := sess.Send(reply); err != nil {
		// 会话已经关闭（例如被同账号的新连接替换）时，消息按不变量丢弃
		if errors.Is(err, errSessionClosed) {
			logger.Debug("drop reply, session closed", "session", sess, "reply", reply)
			return
		}

		logger.Error("send reply",
			"error", err,
			"session", sess,
			"reply", reply,
		)
	}
}

// 定时移除心跳超时的连接
func (p *Proxy) removeZombie() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			p.sessions.Range(func(s Session) bool {
				if time.Since(s.LastRWTime()) > p.opts.KeepaliveInterval {
					logger.Info("remove heartbeat timeout session", "session", s)
					_ = s.Close()
				}
				return true
			})
		}
	}
}

var emptyMessage = &emptypb.Empty{}

func newEmptyMessage(data []byte) (*emptypb.Empty, error) {
	if len(data) == 0 {
		return emptyMessage, nil
	}

	msg := &emptypb.Empty{}
	err := proto.Unmarshal(data, msg)
	return msg, err
}
