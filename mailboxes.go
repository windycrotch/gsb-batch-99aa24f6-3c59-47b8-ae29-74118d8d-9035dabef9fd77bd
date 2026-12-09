package inbox

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Mailboxes holds all inboxes and when to timeout inboxes
type Mailboxes struct {
	mu            sync.Mutex
	inboxes       map[string]*inbox
	InboxCapacity int
	InboxTimeout  time.Duration
}

// New creates new empty Mailboxes structure with default timeouts
func New() *Mailboxes {
	return &Mailboxes{
		inboxes:       map[string]*inbox{},
		InboxCapacity: 100,
		InboxTimeout:  time.Minute,
	}
}

var (
	// ErrorIncorrectPassword is used whenever an operation tried to validate
	// inbox password and the password doesn't match the one in the inbox
	ErrorIncorrectPassword = errors.New("Incorrect password")
	// ErrorInboxNotFound is used when an operation tries to access an inbox but
	// the inbox doesn't exist
	ErrorInboxNotFound = errors.New("Inbox not found")
)

// lookup returns the inbox stored under name, or creates, stores and returns
// a new one if none exists. An inbox found in the map is guaranteed not to
// be retired: Clean retires and removes inboxes atomically under m.mu.
func (m *Mailboxes) lookup(name, password string) *inbox {
	m.mu.Lock()
	defer m.mu.Unlock()
	inbox, ok := m.inboxes[name]
	if !ok {
		inbox = newInbox(password, m.InboxCapacity)
		m.inboxes[name] = inbox
	}
	return inbox
}

// Get the oldest message from `to` inbox, making sure the inbox password
// matches, it returns the message sender and the message, and an error if
// occurred This will also will restart the timeout for this inbox if context is
// passed the function will wait until the context is done or a message is
// available
func (m *Mailboxes) Get(to, password string, ctx *context.Context) (from string, message []byte, err error) {
	inbox := m.lookup(to, password)

	if !inbox.CheckPassword(password) {
		err = ErrorIncorrectPassword
		return
	}

	from, message = inbox.Get(ctx)
	return
}

// Put will put a message `msg` at the end of `to` inbox from inbox owned by
// `from` if the password `password` matches the one stored in `from` inbox.
// If `from` Inbox doesn't exist it will be created with `password`.
// If `to` inbox doesn't exist it will return ErrorInboxNotFound
// When the `from` inbox exist and the password doesn't match it will return ErrorIncorrectPassword
func (m *Mailboxes) Put(from, to, password string, msg []byte) error {
	m.mu.Lock()
	toInbox, ok := m.inboxes[to]
	if !ok {
		m.mu.Unlock()
		return ErrorInboxNotFound
	}
	fromInbox, ok := m.inboxes[from]
	if !ok {
		fromInbox = newInbox(password, m.InboxCapacity)
		m.inboxes[from] = fromInbox
	}
	m.mu.Unlock()

	if !fromInbox.CheckPassword(password) {
		return ErrorIncorrectPassword
	}

	// If the `to` inbox was retired and removed after we looked it up, this
	// returns ErrorInboxNotFound instead of enqueueing into an unreachable
	// inbox.
	return toInbox.Put(from, msg)
}

// Clean will delete timed out inboxes and messages
func (m *Mailboxes) Clean() {
	inboxDeadline := time.Now().Add(m.InboxTimeout * -1)
	m.mu.Lock()
	for k, v := range m.inboxes {
		// Retiring and deleting happen under the same lock, so a
		// concurrent Get/Put either finds the inbox fully usable or
		// doesn't find it at all.
		if v.tryRetire(inboxDeadline) {
			delete(m.inboxes, k)
		}
	}
	m.mu.Unlock()
}
