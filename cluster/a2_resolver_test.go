package cluster

import (
	"errors"
	"testing"
)

// TestA2_ResolverNodeLifecycle 验证节点下线/删除后连接被释放、路由状态不可用，
// 节点恢复上线后可以重新选中并重建连接。
func TestA2_ResolverNodeLifecycle(t *testing.T) {
	node := genTestEntries(1)[0]
	resolver := newGRPCResolver()

	updateResolver(resolver, []NodeEntry{node}, nil)

	conn, err := resolver.GetConn(node.ID)
	if err != nil {
		t.Fatalf("get conn of ok node: %v", err)
	} else if conn == nil {
		t.Fatal("nil conn")
	}

	if !resolver.NodeUsable(node.ID) || !resolver.NodeServes(node.ID, node.GRPC.Services[0].Code) {
		t.Fatal("fresh node should be usable and serve its services")
	}

	// 标记下线：不得再交出连接，且底层grpc连接必须被释放
	node.State = NodeDown
	updateResolver(resolver, []NodeEntry{node}, nil)

	if _, err := resolver.GetConn(node.ID); !errors.Is(err, ErrNodeNotFoundOrDown) {
		t.Fatalf("down node must return ErrNodeNotFoundOrDown, got %v", err)
	}
	if resolver.NodeUsable(node.ID) {
		t.Fatal("down node must not be usable")
	}
	if _, ok := resolver.conns.Load(node.GRPC.Endpoint); ok {
		t.Fatal("grpc conn of down node must be released")
	}

	// 恢复上线：重新可用并能重建连接
	node.State = NodeOK
	updateResolver(resolver, []NodeEntry{node}, nil)

	if !resolver.NodeUsable(node.ID) {
		t.Fatal("recovered node must be usable")
	}
	if _, err := resolver.GetConn(node.ID); err != nil {
		t.Fatalf("recovered node must be dialable: %v", err)
	}

	// 从发现中删除：连接释放且不可用
	updateResolver(resolver, nil, []NodeEntry{node})
	if resolver.NodeUsable(node.ID) {
		t.Fatal("removed node must not be usable")
	}
	if _, ok := resolver.conns.Load(node.GRPC.Endpoint); ok {
		t.Fatal("grpc conn of removed node must be released")
	}
}

// TestA2_ResolverConcurrentUpdates 并发更新节点条目不产生竞态或丢失节点
func TestA2_ResolverConcurrentUpdates(t *testing.T) {
	resolver := newGRPCResolver()
	entries := genTestEntries(30)

	updateResolver(resolver, entries, nil)
	if got := resolver.allNodes.Count(); got != int64(len(entries)) {
		t.Fatalf("expected %d nodes, got %d", len(entries), got)
	}

	// 并发把所有节点反复在 ok/down 之间切换
	done := make(chan struct{})
	go func() {
		defer close(done)
		for round := 0; round < 5; round++ {
			for i := range entries {
				entries[i].State = NodeDown
				resolver.Update(entries[i])
				entries[i].State = NodeOK
				resolver.Update(entries[i])
			}
		}
	}()

	// 同时并发分配与取连接
	allocDone := make(chan struct{})
	go func() {
		defer close(allocDone)
		sess := &a2ClusterSession{id: "account", addr: "127.0.0.1:1"}
		for i := 0; i < 200; i++ {
			code := entries[i%len(entries)].GRPC.Services[0].Code
			_, _ = resolver.AllocNode(code, sess)
			_, _ = resolver.PickNode(code)
			_ = resolver.DumpData()
		}
	}()

	<-done
	<-allocDone

	// 最终全部恢复为ok
	updateResolver(resolver, entries, nil)
	if got := resolver.allNodes.Count(); got != int64(len(entries)) {
		t.Fatalf("after churn expected %d nodes, got %d", len(entries), got)
	}
}

type a2ClusterSession struct {
	id   string
	addr string
}

func (s *a2ClusterSession) ID() string         { return s.id }
func (s *a2ClusterSession) RemoteAddr() string { return s.addr }
