package gomail

import (
	"container/list"
	"context"
	"sync"
)

// idempotencyRecord is the stored outcome of one idempotent send. done is
// closed when the first send for the key completes; result and err are set
// before that, so any caller that observed done may read them
type idempotencyRecord struct {
	done      chan struct{}
	result    *SendResult // outcome of the first send (nil when the send failed)
	err       error
	completed bool
}

// idempotencyEntry is a store element: the idempotency key plus its record
type idempotencyEntry struct {
	key string
	rec *idempotencyRecord
}

// idempotencyStore records the outcome of idempotent sends so one idempotency
// key produces at most one real delivery per service instance. It is bounded
// to max records; once full, the least recently used completed records are
// evicted (records still in flight are kept, so the store can briefly exceed
// max by the number of concurrent sends). The store is in memory only and is
// lost when the process restarts.
type idempotencyStore struct {
	mu   sync.Mutex
	list *list.List // front = most recently used; values are *idempotencyEntry
	recs map[string]*list.Element
	max  int
}

// newIdempotencyStore returns a store keeping at most max records
func newIdempotencyStore(max int) *idempotencyStore {
	if max <= 0 {
		max = defaultMaxIdempotencyKeys
	}
	return &idempotencyStore{
		list: list.New(),
		recs: make(map[string]*list.Element, max),
		max:  max,
	}
}

// acquire returns the record for the key. The first caller is the leader and
// must send and then call complete; every other caller gets the shared record
// and must wait for done instead of sending
func (s *idempotencyStore) acquire(key string) (rec *idempotencyRecord, leader bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if el, ok := s.recs[key]; ok {
		s.list.MoveToFront(el)
		return el.Value.(*idempotencyEntry).rec, false
	}

	rec = &idempotencyRecord{done: make(chan struct{})}
	s.recs[key] = s.list.PushFront(&idempotencyEntry{key: key, rec: rec})
	s.evictLocked()
	return rec, true
}

// complete records the outcome of the leader's send and wakes every waiter.
// Only the first call has an effect
func (s *idempotencyStore) complete(rec *idempotencyRecord, result *SendResult, err error) {
	s.mu.Lock()
	if rec.completed {
		s.mu.Unlock()
		return
	}
	if result != nil {
		sent := *result
		rec.result = &sent
	}
	rec.err = err
	rec.completed = true
	s.mu.Unlock()

	close(rec.done)
}

// len returns the number of records currently stored
func (s *idempotencyStore) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recs)
}

// evictLocked drops the least recently used completed records until the store
// is within its limit. Records still in flight are never evicted
func (s *idempotencyStore) evictLocked() {
	for len(s.recs) > s.max {
		el := s.list.Back()
		for el != nil && !el.Value.(*idempotencyEntry).rec.completed {
			el = el.Prev()
		}
		if el == nil {
			return // every record is in flight; allow the overflow
		}
		delete(s.recs, el.Value.(*idempotencyEntry).key)
		s.list.Remove(el)
	}
}

// sendIdempotent sends the email at most once for its idempotency key: the
// first call (the leader) sends, while concurrent and later calls with the
// same key wait for and return the recorded outcome - the first send's result
// or its error - without calling any provider again
func (m *MailService) sendIdempotent(ctx context.Context, email *Email, providers []ServiceProvider) (result *SendResult, err error) {
	store := m.idemStore()
	rec, leader := store.acquire(email.IdempotencyKey)
	if !leader {
		select {
		case <-rec.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if rec.result != nil {
			sent := *rec.result
			return &sent, rec.err
		}
		return nil, rec.err
	}

	defer func() {
		if result == nil && err == nil {
			err = ErrSendInterrupted // the send panicked before completing
		}
		store.complete(rec, result, err)
	}()
	return m.send(ctx, email, providers)
}
