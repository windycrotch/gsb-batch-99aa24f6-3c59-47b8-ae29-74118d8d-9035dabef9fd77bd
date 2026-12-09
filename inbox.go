package inbox

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrorInboxIsFull = errors.New("Inbox is full")
)

type message struct {
	createdAt time.Time
	from      string
	message   []byte
}

// waiter represents the single long-polling getter currently allowed to take
// messages from an inbox. A newer Get replaces (displaces) the previous
// waiter by closing its done channel; a displaced waiter never touches the
// message queue, so it cannot swallow a message meant for its replacement.
type waiter struct {
	wake chan struct{} // buffered (1): signaled after a message is enqueued
	done chan struct{} // closed when this waiter is displaced by a newer Get
}

type inbox struct {
	mu             sync.Mutex
	lastAccessedAt time.Time
	password       string
	messages       chan *message
	waiter         *waiter
	retired        bool
}

func newInbox(password string, size int) *inbox {
	return &inbox{
		lastAccessedAt: time.Now(),
		password:       password,
		messages:       make(chan *message, size),
	}
}

// Put appends a message to the inbox. If the inbox has been retired (removed
// from the mailboxes map while a stale reference was still in flight) it
// returns ErrorInboxNotFound so a message never lands in an unreachable
// inbox. If the queue is full it returns ErrorInboxIsFull.
func (i *inbox) Put(from string, msg []byte) error {
	i.mu.Lock()
	if i.retired {
		i.mu.Unlock()
		return ErrorInboxNotFound
	}
	// Enqueue while holding the lock so the retired check and the send are
	// atomic: a message can never enter an inbox that is being reclaimed.
	select {
	case i.messages <- &message{
		createdAt: time.Now(),
		from:      from,
		message:   msg,
	}:
	default:
		i.mu.Unlock()
		return ErrorInboxIsFull
	}
	w := i.waiter
	i.mu.Unlock()

	if w != nil {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (i *inbox) Get(ctx *context.Context) (from string, msg []byte) {
	if ctx != nil {
		return i.getWithContext(ctx)
	}
	return i.getWithoutContext()
}

// getWithoutContext is a non-blocking take of the oldest queued message.
func (i *inbox) getWithoutContext() (from string, msg []byte) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.lastAccessedAt = time.Now()
	select {
	case m := <-i.messages:
		return m.from, m.message
	default:
		return "", nil
	}
}

// getWithContext blocks until a message is available, the context is done
// (e.g. the HTTP client disconnected), or this waiter is displaced by a
// newer Get on the same inbox. At most one waiter per inbox is allowed to
// take messages at any moment.
func (i *inbox) getWithContext(ctx *context.Context) (from string, msg []byte) {
	i.mu.Lock()
	i.lastAccessedAt = time.Now()
	if i.retired {
		// The inbox is being reclaimed; don't park a waiter on an
		// unreachable inbox.
		i.mu.Unlock()
		return "", nil
	}
	// Fast path: a message is already queued.
	select {
	case m := <-i.messages:
		i.mu.Unlock()
		return m.from, m.message
	default:
	}
	// Displace the previous waiter (if any): it must stop immediately and
	// is not allowed to take messages anymore.
	if i.waiter != nil {
		close(i.waiter.done)
	}
	w := &waiter{
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	i.waiter = w
	i.mu.Unlock()

	var m *message
	select {
	case <-w.wake:
		// A message was enqueued for us. Only take one if we are still
		// the registered waiter; otherwise leave it for our replacement.
		i.mu.Lock()
		if i.waiter == w {
			select {
			case m = <-i.messages:
			default:
			}
		}
		i.mu.Unlock()
	case <-w.done:
		// Displaced by a newer Get: return empty right away.
	case <-(*ctx).Done():
		// Client disconnected or request timed out.
	}

	i.mu.Lock()
	if i.waiter == w {
		i.waiter = nil
	}
	i.lastAccessedAt = time.Now()
	i.mu.Unlock()

	if m == nil {
		return "", nil
	}
	return m.from, m.message
}

// tryRetire atomically checks whether the inbox is idle (no blocked waiter
// and untouched since deadline) and, if so, marks it retired. Once retired,
// Put fails with ErrorInboxNotFound and Get stops parking new waiters, so no
// message can enter an inbox that is being reclaimed. The caller is
// responsible for removing the inbox from the mailboxes map while holding
// the mailboxes lock, making retire-and-remove atomic with respect to
// lookups.
func (i *inbox) tryRetire(deadline time.Time) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.waiter != nil || i.lastAccessedAt.After(deadline) {
		return false
	}
	i.retired = true
	return true
}

func (i *inbox) IsEmpty() bool {
	return len(i.messages) == 0
}

func (i *inbox) CheckPassword(password string) bool {
	return i.password == password
}

// Locked reports whether a long-polling Get is currently parked on this
// inbox.
func (i *inbox) Locked() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.waiter != nil
}
