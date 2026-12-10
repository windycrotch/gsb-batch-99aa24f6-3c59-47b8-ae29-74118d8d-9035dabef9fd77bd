package gateway

import (
	"hash/maphash"
	"sync"

	"github.com/oklog/ulid/v2"
)

// stateTableShards 路由表分片数量，避免全局锁在高并发请求路径上成为瓶颈
const stateTableShards = 64

type stateTableShard struct {
	mu sync.RWMutex
	// sessionID => serviceCode => nodeID
	routes map[string]map[int32]ulid.ULID
}

// stateTable 有状态路由表
//
// 不变量：一个账号（session id）对每个有状态服务最多保留一条路由，
// 并且路由只允许指向当前存在且未下线的节点。
//
// 路由以账号ID为键，而不是连接对象：同一账号重连后会沿用原有路由；
// 旧连接被替换或断开时，不会误删新连接持有的路由。
type stateTable struct {
	seed   maphash.Seed
	shards [stateTableShards]*stateTableShard
}

func newStateTable() *stateTable {
	st := &stateTable{
		seed: maphash.MakeSeed(),
	}

	for i := range st.shards {
		st.shards[i] = &stateTableShard{
			routes: make(map[string]map[int32]ulid.ULID),
		}
	}

	return st
}

func (st *stateTable) shard(sessID string) *stateTableShard {
	var h maphash.Hash
	h.SetSeed(st.seed)
	_, _ = h.WriteString(sessID)

	return st.shards[h.Sum64()%stateTableShards]
}

// Find 查询路由
func (st *stateTable) Find(sessID string, serviceCode int32) (nodeID ulid.ULID, ok bool) {
	s := st.shard(sessID)

	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes, ok := s.routes[sessID]
	if !ok {
		return
	}

	nodeID, ok = nodes[serviceCode]
	return
}

// Store 保存路由
func (st *stateTable) Store(sessID string, serviceCode int32, nodeID ulid.ULID) {
	s := st.shard(sessID)

	s.mu.Lock()
	defer s.mu.Unlock()

	nodes, ok := s.routes[sessID]
	if !ok {
		nodes = make(map[int32]ulid.ULID)
		s.routes[sessID] = nodes
	}
	nodes[serviceCode] = nodeID
}

// Remove 删除单条路由
func (st *stateTable) Remove(sessID string, serviceCode int32) {
	s := st.shard(sessID)

	s.mu.Lock()
	defer s.mu.Unlock()

	nodes, ok := s.routes[sessID]
	if !ok {
		return
	}

	delete(nodes, serviceCode)
	if len(nodes) == 0 {
		delete(s.routes, sessID)
	}
}

// CleanNode 删除所有指向指定节点的路由
//
// 必须遍历一个账号下的全部服务路由（而不是命中第一条就停止），
// 否则同一账号的多个有状态服务指向同一下线节点时会残留路由。
func (st *stateTable) CleanNode(nodeID ulid.ULID) {
	for _, s := range st.shards {
		s.mu.Lock()
		for sessID, nodes := range s.routes {
			for serviceCode, id := range nodes {
				if id == nodeID {
					delete(nodes, serviceCode)
				}
			}

			if len(nodes) == 0 {
				delete(s.routes, sessID)
			}
		}
		s.mu.Unlock()
	}
}

// ReplaceNode 把所有指向 oldID 的路由替换为 newID
func (st *stateTable) ReplaceNode(oldID, newID ulid.ULID) {
	for _, s := range st.shards {
		s.mu.Lock()
		for _, nodes := range s.routes {
			for serviceCode, nodeID := range nodes {
				if nodeID == oldID {
					nodes[serviceCode] = newID
				}
			}
		}
		s.mu.Unlock()
	}
}

// CleanSession 删除一个账号的全部路由
func (st *stateTable) CleanSession(sessID string) {
	s := st.shard(sessID)

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.routes, sessID)
}

// PruneRoutes 删除所有使 isUsable 返回 false 的路由。
//
// isUsable 会在持有分片写锁的情况下调用，因此必须足够轻量，
// 且不能再回调 stateTable 的方法（避免重复加锁）。
// 返回删除的路由数量。
func (st *stateTable) PruneRoutes(isUsable func(nodeID ulid.ULID) bool) (removed int) {
	for _, s := range st.shards {
		s.mu.Lock()
		for sessID, nodes := range s.routes {
			for serviceCode, id := range nodes {
				if !isUsable(id) {
					delete(nodes, serviceCode)
					removed++
				}
			}

			if len(nodes) == 0 {
				delete(s.routes, sessID)
			}
		}
		s.mu.Unlock()
	}

	return
}

// Count 当前路由表中的账号数与路由条数，仅用于测试与监控
func (st *stateTable) Count() (sessions int, routes int) {
	for _, s := range st.shards {
		s.mu.RLock()
		for _, nodes := range s.routes {
			sessions++
			routes += len(nodes)
		}
		s.mu.RUnlock()
	}

	return
}
