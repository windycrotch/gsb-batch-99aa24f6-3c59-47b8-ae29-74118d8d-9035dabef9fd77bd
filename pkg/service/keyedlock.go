package service

import (
	"context"
	"sync"
)

// keyedLocker serializes operations by an arbitrary string key (for magellan,
// a BMC URI + system ID pair). It exists so that concurrent, conflicting
// power operations against the same target take effect one at a time — a
// later "on" cannot interleave with an in-flight "off" — while operations on
// different targets proceed in parallel.
//
// Locks are acquired context-first: a caller whose context is cancelled while
// queued (client disconnect, request deadline, shutdown) stops waiting and
// returns the context error instead of eventually firing an operation nobody
// is still waiting for. Slots are reference-counted and removed when idle, so
// the locker does not grow without bound as targets come and go.
type keyedLocker struct {
	mu    sync.Mutex
	slots map[string]*lockSlot
}

// lockSlot is a single-key mutex: the channel holds at most one token, and
// refs counts the holder plus queued waiters so an idle slot can be dropped.
type lockSlot struct {
	sem  chan struct{}
	refs int
}

func newKeyedLocker() *keyedLocker {
	return &keyedLocker{slots: make(map[string]*lockSlot)}
}

// Lock acquires the lock for key, blocking until it is free or ctx is done.
// On success it returns an unlock function that must be called exactly once.
// On context cancellation it returns the context error and no unlock func.
func (l *keyedLocker) Lock(ctx context.Context, key string) (func(), error) {
	l.mu.Lock()
	slot, ok := l.slots[key]
	if !ok {
		slot = &lockSlot{sem: make(chan struct{}, 1)}
		l.slots[key] = slot
	}
	slot.refs++
	l.mu.Unlock()

	select {
	case slot.sem <- struct{}{}:
		return func() { l.unlock(key, slot) }, nil
	case <-ctx.Done():
		l.mu.Lock()
		slot.refs--
		if slot.refs == 0 {
			delete(l.slots, key)
		}
		l.mu.Unlock()
		return nil, ctx.Err()
	}
}

// Len reports the number of live lock slots (held or contended). It exists
// for tests and diagnostics that assert slots are cleaned up when idle.
func (l *keyedLocker) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.slots)
}

func (l *keyedLocker) unlock(key string, slot *lockSlot) {
	<-slot.sem
	l.mu.Lock()
	slot.refs--
	if slot.refs == 0 {
		delete(l.slots, key)
	}
	l.mu.Unlock()
}
