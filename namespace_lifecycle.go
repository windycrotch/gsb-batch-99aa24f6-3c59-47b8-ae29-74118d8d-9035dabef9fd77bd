package ipam

import (
	"sync"
	"sync/atomic"
)

// namespaceGuard linearizes namespace-scoped operations against namespace
// deletion for a single Ipamer instance.
//
// Every operation that reads or mutates address data of a namespace takes the
// shared (read) lock for its whole duration, including its optimistic-lock
// retry loop. DeleteNamespace takes the exclusive (write) lock. Consequently a
// deletion can never interleave with the read-modify-write sequence of an
// allocation: an allocation either completes before the deletion acquires the
// write lock (and is therefore part of the "all succeed" side of the
// interleaving), or it acquires the read lock only after the deletion committed
// and is rejected through the deleted tombstone (the "all rejected" side).
//
// Guard entries are never removed: a freshly allocated guard for the same name
// must not replace a guard that another goroutine is still using.
type namespaceGuard struct {
	// op is the per-namespace operation lock. Readers use RLock, deletion
	// uses Lock.
	op sync.RWMutex
	// deleted is set atomically once a namespace deletion has committed.
	// It is cleared again when the namespace is created (or re-created).
	deleted atomic.Bool
}

// namespaceGate owns the per-namespace guards of one Ipamer.
type namespaceGate struct {
	mu     sync.Mutex
	guards map[string]*namespaceGuard
}

func newNamespaceGate() *namespaceGate {
	return &namespaceGate{guards: make(map[string]*namespaceGuard)}
}

// guardFor returns the guard for the given namespace, creating it on first
// use. The map itself is protected by the gate mutex; the returned guard has
// its own operation lock.
func (g *namespaceGate) guardFor(namespace string) *namespaceGuard {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.guards == nil {
		g.guards = make(map[string]*namespaceGuard)
	}
	guard, ok := g.guards[namespace]
	if !ok {
		guard = &namespaceGuard{}
		g.guards[namespace] = guard
	}
	return guard
}

// beginRead acquires the shared operation lock and rejects calls targeting a
// namespace whose deletion already committed. The returned release function
// must be called when the operation finishes.
func (g *namespaceGate) beginRead(namespace string) (release func(), err error) {
	guard := g.guardFor(namespace)
	guard.op.RLock()
	if guard.deleted.Load() {
		guard.op.RUnlock()
		return nil, ErrNamespaceDoesNotExist
	}
	return guard.op.RUnlock, nil
}

// beginExclusive acquires the exclusive operation lock for a state-changing
// operation and rejects calls targeting a namespace whose deletion already
// committed. Serializing all mutations of a namespace makes the
// read-modify-write allocation path conflict-free inside one Ipamer and
// linearizes it against DeleteNamespace. The returned release function must
// be called when the operation finishes.
func (g *namespaceGate) beginExclusive(namespace string) (release func(), err error) {
	guard := g.guardFor(namespace)
	guard.op.Lock()
	if guard.deleted.Load() {
		guard.op.Unlock()
		return nil, ErrNamespaceDoesNotExist
	}
	return guard.op.Unlock, nil
}

// beginDelete acquires the exclusive operation lock for deletion itself
// without a tombstone check (the caller commits the deletion and then sets
// the tombstone).
func (g *namespaceGate) beginDelete(namespace string) (guard *namespaceGuard, release func()) {
	guard = g.guardFor(namespace)
	guard.op.Lock()
	return guard, guard.op.Unlock
}

// markActive clears a deletion tombstone, e.g. after the namespace is
// (re-)created.
func (g *namespaceGate) markActive(namespace string) {
	g.guardFor(namespace).deleted.Store(false)
}
