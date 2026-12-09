package adapter

import (
	"sort"
	"sync"
)

// PresenceRegistry is the authoritative, concurrency-safe online roster.
//
// Invariants:
//   - An email is present iff it has at least one live socket connection
//     (multi-device logins share one roster entry).
//   - Every socket connection is tracked by its unique Socket.IO connection id,
//     so disconnecting one device only removes that device's connection.
//   - The roster snapshot is always a sorted, deduplicated []string of emails.
//
// All map access happens under mu; callers that need to pair a state change
// with a broadcast should hold the adapter's presenceBroadcastMu so that
// snapshots and their corresponding "onlineUsers" broadcasts are ordered.
type PresenceRegistry struct {
	mu          sync.RWMutex
	connections map[string]map[string]struct{} // email -> set of socket connection IDs
}

func NewPresenceRegistry() *PresenceRegistry {
	return &PresenceRegistry{
		connections: make(map[string]map[string]struct{}),
	}
}

// Connect records a live connection for email. It returns true only when this
// is the first connection for the email (the email newly became online).
// Registering the same connection id twice is idempotent.
func (r *PresenceRegistry) Connect(email, connID string) (becameOnline bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	conns, ok := r.connections[email]
	if !ok {
		conns = make(map[string]struct{})
		r.connections[email] = conns
	}
	if _, exists := conns[connID]; exists {
		return false
	}
	conns[connID] = struct{}{}
	return len(conns) == 1
}

// Disconnect removes one connection of an email. It returns true when the
// email has no remaining connections and was removed from the roster (i.e.
// the LAST device of that account went offline).
func (r *PresenceRegistry) Disconnect(email, connID string) (becameOffline bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	conns, ok := r.connections[email]
	if !ok {
		return false
	}
	delete(conns, connID)
	if len(conns) == 0 {
		delete(r.connections, email)
		return true
	}
	return false
}

// Snapshot returns a fresh, sorted, deduplicated copy of the online emails.
func (r *PresenceRegistry) Snapshot() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	emails := make([]string, 0, len(r.connections))
	for email := range r.connections {
		emails = append(emails, email)
	}
	sort.Strings(emails)
	return emails
}

// OnlineEmailCount returns the number of distinct online emails.
func (r *PresenceRegistry) OnlineEmailCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.connections)
}

// ConnectionCount returns the number of live connections for an email.
func (r *PresenceRegistry) ConnectionCount(email string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.connections[email])
}

// Has reports whether the email currently has at least one connection.
func (r *PresenceRegistry) Has(email string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.connections[email]) > 0
}
