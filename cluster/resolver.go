package cluster

import (
	"fmt"
	"math/rand"
	"sync"

	"github.com/joyparty/gokit"
	"github.com/joyparty/nodehub/logger"
	"github.com/oklog/ulid/v2"
	"github.com/samber/lo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// grpcResolver grpc服务发现
//
// 锁的语义：
//   - 写锁保护节点、服务、负载均衡器的整体更新，也是关闭无用grpc连接的唯一入口
//   - 读锁保护“先选节点再取连接”这段逻辑，避免选到一个马上就要被删除的节点
type grpcResolver struct {
	sync.RWMutex

	// serviceCode => GRPCServiceDesc
	services *gokit.MapOf[int32, GRPCServiceDesc]

	// 所有在线节点 nodeID => NodeEntry
	allNodes *gokit.MapOf[ulid.ULID, NodeEntry]

	// 所有状态为正常的节点 serviceCode => []NodeEntry
	okNodes *gokit.MapOf[int32, []NodeEntry]

	// 每个服务的负载均衡器
	// serviceCode => Balancer
	serviceBalancer *gokit.MapOf[int32, Balancer]

	// endpoint => *grpc.ClientConn
	conns *gokit.MapOf[string, *grpc.ClientConn]

	dialOptions []grpc.DialOption
}

// newGRPCResolver 创建grpc服务发现
func newGRPCResolver(dialOptions ...grpc.DialOption) *grpcResolver {
	return &grpcResolver{
		allNodes:        gokit.NewMapOf[ulid.ULID, NodeEntry](),
		services:        gokit.NewMapOf[int32, GRPCServiceDesc](),
		okNodes:         gokit.NewMapOf[int32, []NodeEntry](),
		serviceBalancer: gokit.NewMapOf[int32, Balancer](),
		conns:           gokit.NewMapOf[string, *grpc.ClientConn](),
		dialOptions: append([]grpc.DialOption{
			// 内部服务节点之间不需要加密
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}, dialOptions...),
	}
}

// Update 更新条目
func (r *grpcResolver) Update(node NodeEntry) {
	if len(node.GRPC.Services) == 0 {
		return
	}

	r.Lock()
	defer r.Unlock()

	r.allNodes.Store(node.ID, node)
	for _, desc := range node.GRPC.Services {
		// code为负数的是框架内置服务，不需要服务发现
		if desc.Code > 0 {
			// 网关可以一直开启不重启，所以允许新的节点配置覆盖已有配置
			r.services.Store(desc.Code, desc)
			r.updateServiceNodes(desc.Code)
			r.updateBalancer(desc.Code)
		}
	}

	// 节点下线后立刻关闭它的连接，避免请求被发往已关闭的节点；
	// 节点恢复上线后会重新建立连接
	r.sweepConns()
}

// Remove 删除条目
func (r *grpcResolver) Remove(node NodeEntry) {
	if len(node.GRPC.Services) == 0 {
		return
	}

	r.Lock()
	defer r.Unlock()

	r.allNodes.Delete(node.ID)
	for _, desc := range node.GRPC.Services {
		// code为负数的是框架内置服务，不需要服务发现
		if desc.Code > 0 {
			r.updateServiceNodes(desc.Code)
			r.updateBalancer(desc.Code)
		}
	}

	r.sweepConns()
}

// updateServiceNodes 更新服务可用节点，调用者必须持有写锁
func (r *grpcResolver) updateServiceNodes(serviceCode int32) {
	nodes := []NodeEntry{}
	r.allNodes.Range(func(_ ulid.ULID, node NodeEntry) bool {
		if node.State == NodeOK &&
			lo.SomeBy(node.GRPC.Services, func(desc GRPCServiceDesc) bool {
				return desc.Code == serviceCode
			}) {
			nodes = append(nodes, node)
		}
		return true
	})

	if len(nodes) == 0 {
		r.okNodes.Delete(serviceCode)
	} else {
		r.okNodes.Store(serviceCode, nodes)
	}
}

func (r *grpcResolver) updateBalancer(serviceCode int32) {
	// 私有服务不使用负载均衡
	desc, ok := r.services.Load(serviceCode)
	if !ok || !desc.Public {
		return
	}

	nodes, _ := r.okNodes.Load(serviceCode)

	// balancer不考虑在使用过程中增减节点，每次节点变更都重新生成相关服务的负载均衡器
	if len(nodes) == 0 {
		r.serviceBalancer.Delete(serviceCode)
	} else {
		r.serviceBalancer.Store(serviceCode, NewBalancer(serviceCode, nodes))
	}
}

// GetDesc 获取服务描述
func (r *grpcResolver) GetDesc(serviceCode int32) (GRPCServiceDesc, bool) {
	return r.services.Load(serviceCode)
}

// AllocNode 根据负载均衡策略分配可用节点
func (r *grpcResolver) AllocNode(serviceCode int32, sess Session) (nodeID ulid.ULID, err error) {
	r.RLock()
	defer r.RUnlock()

	balancer, foundBalancer := r.serviceBalancer.Load(serviceCode)
	if !foundBalancer {
		err = ErrNoNodeAvailable
		return
	}

	return balancer.Pick(sess)
}

// PickNode 随机选择可用节点
func (r *grpcResolver) PickNode(serviceCode int32) (nodeID ulid.ULID, err error) {
	r.RLock()
	defer r.RUnlock()

	nodes, _ := r.okNodes.Load(serviceCode)
	if l := len(nodes); l == 0 {
		err = ErrNoNodeAvailable
	} else if l == 1 {
		nodeID = nodes[0].ID
	} else {
		nodeID = nodes[rand.Intn(l)].ID
	}
	return
}

// GetConn 获取节点连接
func (r *grpcResolver) GetConn(nodeID ulid.ULID) (conn *grpc.ClientConn, err error) {
	r.RLock()
	defer r.RUnlock()

	return r.connOfNode(nodeID)
}

// NodeUsable 节点是否存在且未下线
func (r *grpcResolver) NodeUsable(nodeID ulid.ULID) bool {
	r.RLock()
	defer r.RUnlock()

	node, ok := r.allNodes.Load(nodeID)
	return ok && node.State != NodeDown
}

// NodeServes 节点是否提供指定服务
func (r *grpcResolver) NodeServes(nodeID ulid.ULID, serviceCode int32) bool {
	r.RLock()
	defer r.RUnlock()

	node, ok := r.allNodes.Load(nodeID)
	if !ok {
		return false
	}

	_, ok = lo.Find(node.GRPC.Services, func(desc GRPCServiceDesc) bool {
		return desc.Code == serviceCode
	})
	return ok
}

// connOfNode 获取节点连接，调用者必须持有至少读锁
func (r *grpcResolver) connOfNode(nodeID ulid.ULID) (*grpc.ClientConn, error) {
	node, foundNode := r.allNodes.Load(nodeID)
	if !foundNode || node.State == NodeDown {
		return nil, ErrNodeNotFoundOrDown
	}

	return r.getConnLocked(node.GRPC.Endpoint)
}

// getConnByEndpoint 按endpoint获取连接
//
// 用于节点管理接口：网关节点只注册框架内置服务（负数code），不会进入服务发现表，
// 但同样需要能够获取它的grpc连接。
func (r *grpcResolver) getConnByEndpoint(endpoint string) (*grpc.ClientConn, error) {
	r.RLock()
	defer r.RUnlock()

	return r.getConnLocked(endpoint)
}

// getConnLocked 获取endpoint连接，调用者必须持有至少读锁
func (r *grpcResolver) getConnLocked(endpoint string) (*grpc.ClientConn, error) {
	if conn, ok := r.conns.Load(endpoint); ok {
		return conn, nil
	}

	conn, err := grpc.NewClient(endpoint, r.dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("dial grpc, %w", err)
	}

	// 并发创建时只保留一个连接，另一个立刻释放，避免连接泄漏
	if actual, loaded := r.conns.LoadOrStore(endpoint, conn); loaded {
		_ = conn.Close()
		return actual, nil
	}

	return conn, nil
}

// sweepConns 关闭不再被任何在线节点使用的连接，调用者必须持有写锁
func (r *grpcResolver) sweepConns() {
	live := map[string]struct{}{}
	r.allNodes.Range(func(_ ulid.ULID, node NodeEntry) bool {
		if node.State != NodeDown && node.GRPC.Endpoint != "" {
			live[node.GRPC.Endpoint] = struct{}{}
		}
		return true
	})

	r.conns.Range(func(endpoint string, conn *grpc.ClientConn) bool {
		if _, ok := live[endpoint]; ok {
			return true
		}

		// 先摘除再关闭，避免关闭过程中被新的请求取到
		r.conns.Delete(endpoint)
		if err := conn.Close(); err != nil {
			logger.Error("close unused grpc conn", "endpoint", endpoint, "error", err)
		}
		return true
	})
}

func (r *grpcResolver) Close() {
	r.Lock()
	defer r.Unlock()

	r.conns.Range(func(key string, value *grpc.ClientConn) bool {
		_ = value.Close()
		r.conns.Delete(key)
		return true
	})
}

func (r *grpcResolver) DumpData() map[string]any {
	r.RLock()
	defer r.RUnlock()

	service := map[int32]GRPCServiceDesc{}
	r.services.Range(func(key int32, value GRPCServiceDesc) bool {
		service[key] = value
		return true
	})

	allNodes := map[ulid.ULID]NodeEntry{}
	r.allNodes.Range(func(key ulid.ULID, value NodeEntry) bool {
		allNodes[key] = value
		return true
	})

	okNodes := map[int32][]ulid.ULID{}
	r.okNodes.Range(func(key int32, value []NodeEntry) bool {
		okNodes[key] = lo.Map(value, func(v NodeEntry, _ int) ulid.ULID {
			return v.ID
		})
		return true
	})

	return map[string]any{
		"services": service,
		"allNodes": allNodes,
		"okNodes":  okNodes,
	}
}
