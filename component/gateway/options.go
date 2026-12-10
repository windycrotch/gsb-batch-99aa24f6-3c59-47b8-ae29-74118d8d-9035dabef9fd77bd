package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/joyparty/nodehub/cluster"
	"github.com/joyparty/nodehub/event"
	"github.com/joyparty/nodehub/internal/codec"
	"github.com/joyparty/nodehub/logger"
	"github.com/joyparty/nodehub/multicast"
	"github.com/joyparty/nodehub/proto/nh"
	"github.com/oklog/ulid/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Options 网关配置
type Options struct {
	// 网络传输方式
	// 一个网关节点只允许使用一种传输方式
	Transporter Transporter

	// 会话初始化
	// 通过这个配置可以实现自定义的初始化逻辑，例如鉴权
	Initializer Initializer

	// 服务发现注册中心
	//
	// 生产环境使用*cluster.Registry（它额外实现了节点存活快照等可选能力）；
	// 也可以注入自定义实现，便于对网关路由逻辑做测试。
	Registry Registry

	// 集群事件消息总线
	EventBus *event.Bus

	// 对客户端主动下行消息总线
	// 每个网关都会订阅主动消息消息队列
	// 如果消息接收方连接到了当前网关，就会把消息通过对应的会话下发，否则忽略
	Multicast multicast.Subscriber

	// 请求日志记录
	RequestLogger logger.Logger

	// goroutine池，用于处理网关内的各种异步任务
	GoPool GoPool

	// 网络连接保持活跃时间，默认1分钟
	// 如果超过这个时间还没有任何的读写操作，就认为此连接已断开
	KeepaliveInterval time.Duration

	// 每次请求的接口执行超时时间，默认5秒
	RequstTimeout time.Duration

	// 请求消息拦截器
	// 每个请求都会经过这个拦截器，通过之后才会转发到上游服务
	RequestInterceptor RequestInterceptor

	// 连接拦截器
	// 在连接创建之后执行自定义操作，返回错误会中断连接
	ConnectInterceptor ConnectInterceptor

	// 断开连接拦截器
	// 在连接断开前执行自定操作
	DisconnectInterceptor DisconnectInterceptor

	// StateRouteTTL 账号断线之后，状态路由的保留时间，默认5分钟
	//
	// 保留期内账号重连，会继续沿用原有的状态路由；
	// 超过保留期仍未重连，网关才会清除该账号的状态路由。
	StateRouteTTL time.Duration

	// StateRouteSweepInterval 状态路由的兜底扫描间隔，默认1秒
	//
	// 节点上下线事件会立刻让相关路由失效，这个扫描只是兜底，
	// 保证即使事件丢失，指向不可用节点的路由也会在一个扫描周期内被清理。
	StateRouteSweepInterval time.Duration
}

func newOptions() *Options {
	return &Options{
		KeepaliveInterval:       1 * time.Minute,
		RequstTimeout:           5 * time.Second,
		RequestInterceptor:      defaultRequestInterceptor,
		ConnectInterceptor:      defaultConnectInterceptor,
		DisconnectInterceptor:   defaultDisconnectInterceptor,
		StateRouteTTL:           5 * time.Minute,
		StateRouteSweepInterval: 1 * time.Second,
	}
}

// Registry 网关转发所依赖的最小服务发现能力。
//
// 生产环境使用 *cluster.Registry，它还实现了下面的可选能力接口
// （节点事件订阅、存活查询、状态快照），网关会据此启用即时路由失效与兜底扫描；
// 测试替身只需实现这三个核心方法即可接入。
type Registry interface {
	GetGRPCDesc(serviceCode int32) (cluster.GRPCServiceDesc, bool)
	AllocGRPCNode(serviceCode int32, sess cluster.Session) (ulid.ULID, error)
	GetGRPCConn(nodeID ulid.ULID) (*grpc.ClientConn, error)
}

// nodeDeleteSubscriber 可选能力：订阅节点从服务发现中删除的事件
type nodeDeleteSubscriber interface {
	SubscribeDelete(ctx context.Context, handler func(entry cluster.NodeEntry))
}

// nodeUpdateSubscriber 可选能力：订阅节点条目更新（含标记下线）事件
type nodeUpdateSubscriber interface {
	SubscribeUpdate(ctx context.Context, handler func(entry cluster.NodeEntry))
}

// routeLivenessRegistry 可选能力：判断路由指向的节点是否仍然可用
type routeLivenessRegistry interface {
	NodeUsable(nodeID ulid.ULID) bool
	NodeServes(nodeID ulid.ULID, serviceCode int32) bool
}

// nodeSnapshotRegistry 可选能力：导出当前所有节点的状态快照，用于兜底扫描
type nodeSnapshotRegistry interface {
	SnapshotNodes() map[ulid.ULID]cluster.NodeState
}

// Validate 有效性检查
func (opt *Options) Validate() error {
	if opt.Registry == nil {
		return errors.New("registry is nil")
	} else if opt.Transporter == nil {
		return errors.New("transporter is nil")
	} else if opt.Initializer == nil {
		return errors.New("initializer is nil")
	} else if opt.EventBus == nil {
		return errors.New("eventBus is nil")
	} else if opt.Multicast == nil {
		return errors.New("multicast subscriber is nil")
	}

	return nil
}

// Option 网关配置选项
type Option func(opt *Options)

// WithRegistry 设置服务注册中心
func WithRegistry(registry Registry) Option {
	return func(opt *Options) {
		opt.Registry = registry
	}
}

// Transporter 网关传输层接口
type Transporter interface {
	CompleteNodeEntry(entry *cluster.NodeEntry)
	Serve(ctx context.Context) (chan Session, error)
	Shutdown(ctx context.Context) error
}

// WithTransporter 设置传输层
func WithTransporter(transporter Transporter) Option {
	return func(opt *Options) {
		opt.Transporter = transporter
	}
}

// Initializer 连接初始化，会在客户端与网关建立网络连接后调用，初始化完成之后网关才会开始转发请求
//
// metadata用于网关转发的所有grpc request，
// userID会作为session唯一标识使用，会被自动加入到metadata中，
// 如果希望中断初始化且不打印错误日志，return io.EOF错误即可
type Initializer func(ctx context.Context, sess Session) (userID string, md metadata.MD, err error)

// WithInitializer 设置连接初始化逻辑
func WithInitializer(initializer Initializer) Option {
	return func(opt *Options) {
		opt.Initializer = initializer
	}
}

// RequestInterceptor 请求拦截器
//
// 每次收到客户端请求都会执行，return pass=false会中断当次请求
type RequestInterceptor func(ctx context.Context, sess Session, req *nh.Request) (pass bool, err error)

var defaultRequestInterceptor = func(ctx context.Context, sess Session, req *nh.Request) (pass bool, err error) {
	return true, nil
}

// WithRequestInterceptor 设置请求拦截器
func WithRequestInterceptor(interceptor RequestInterceptor) Option {
	return func(opt *Options) {
		opt.RequestInterceptor = interceptor
	}
}

// ConnectInterceptor 在连接创建之后执行自定义操作，返回错误会中断连接
type ConnectInterceptor func(ctx context.Context, sess Session) error

var defaultConnectInterceptor = func(ctx context.Context, sess Session) error {
	return nil
}

// WithConnectInterceptor 设置连接拦截器
func WithConnectInterceptor(interceptor ConnectInterceptor) Option {
	return func(opt *Options) {
		opt.ConnectInterceptor = interceptor
	}
}

// DisconnectInterceptor 在连接断开前执行自定操作
type DisconnectInterceptor func(ctx context.Context, sess Session)

var defaultDisconnectInterceptor = func(ctx context.Context, sess Session) {}

// WithDisconnectInterceptor 设置断开连接拦截器
func WithDisconnectInterceptor(interceptor DisconnectInterceptor) Option {
	return func(opt *Options) {
		opt.DisconnectInterceptor = interceptor
	}
}

// WithEventBus 设置事件总线
func WithEventBus(bus *event.Bus) Option {
	return func(opt *Options) {
		opt.EventBus = bus
	}
}

// WithMulticast 设置广播组件
func WithMulticast(multicast multicast.Subscriber) Option {
	return func(opt *Options) {
		opt.Multicast = multicast
	}
}

// WithRequestLogger 设置请求日志记录器
func WithRequestLogger(logger logger.Logger) Option {
	return func(opt *Options) {
		opt.RequestLogger = logger
	}
}

// WithKeepaliveInterval 设置网络连接保持活跃时间，默认1分钟
//
// 客户端在没有业务消息的情况下，需要定时向服务器端发送心跳消息
// 服务器端如果检测到客户端连接超过这个时间还没有任何读写，就会认为此连接已断线，会触发主动断线操作
func WithKeepaliveInterval(interval time.Duration) Option {
	return func(opt *Options) {
		opt.KeepaliveInterval = interval.Abs()
	}
}

// WithRequestTimeout 设置每次请求的接口执行超时时间，默认5秒
func WithRequestTimeout(timeout time.Duration) Option {
	return func(opt *Options) {
		opt.RequstTimeout = timeout.Abs()
	}
}

// GoPool goroutine pool
type GoPool interface {
	Submit(task func()) error
}

// WithGoPool 设置goroutine pool
func WithGoPool(pool GoPool) Option {
	return func(opt *Options) {
		opt.GoPool = pool
	}
}

// SetMaxMessageSize 设置客户端消息最大长度，在网关启动之前调用才有效
func SetMaxMessageSize(size int) {
	codec.MaxMessageSize = size
}

// WithStateRouteTTL 设置账号断线后状态路由的保留时间，默认5分钟
//
// 保留期内同一账号重连会沿用原有路由；超过保留期且未重连才清除路由。
func WithStateRouteTTL(ttl time.Duration) Option {
	return func(opt *Options) {
		opt.StateRouteTTL = ttl.Abs()
	}
}

// WithStateRouteSweepInterval 设置状态路由兜底扫描间隔，默认1秒
func WithStateRouteSweepInterval(interval time.Duration) Option {
	return func(opt *Options) {
		opt.StateRouteSweepInterval = interval.Abs()
	}
}
