package storage

import (
	"errors"
	"game-server-selector/internal/models"
	"game-server-selector/internal/pkg/search"
	"sync"
	"time"
)

var (
	// ErrNotFound is returned when an operation targets a room that does not
	// exist (or has already been reclaimed).
	ErrNotFound = errors.New("server not found")
	// ErrAlreadyExists is returned when Add is called with an ID that is
	// already present.
	ErrAlreadyExists = errors.New("server already exists")
)

// InMemoryStorage is a map of rooms guarded by a single RWMutex.
//
// All mutations (Add/Update/Delete and the conditional reclaim removal) take
// the same write lock, so the expiry check-and-delete performed by reclaim is
// atomic with respect to concurrent updates: an update that commits a fresh
// UpdatedAt before the removal's re-check causes the room to be kept.
//
// Reclaim is idempotent: a room is deleted by at most one reclaim call; later
// triggers observe an empty candidate set or missing entries and report zero
// removals.
type InMemoryStorage struct {
	servers map[string]models.ServerModel
	mu      sync.RWMutex
	search  search.SearchService

	// now is the clock used when an Update does not carry a timestamp. It is
	// a seam for deterministic tests; production uses time.Now.
	now func() time.Time
}

func NewInMemoryStorage() Storage {
	return newInMemoryStorage(time.Now)
}

// NewInMemoryStorageWithClock builds a storage with an injectable clock. It is
// intended for tests that need deterministic commit timestamps.
func NewInMemoryStorageWithClock(now func() time.Time) *InMemoryStorage {
	return newInMemoryStorage(now)
}

func newInMemoryStorage(now func() time.Time) *InMemoryStorage {
	ss := search.NewSearchService()
	if now == nil {
		now = time.Now
	}
	return &InMemoryStorage{
		search:  ss,
		servers: make(map[string]models.ServerModel),
		now:     now,
	}
}

func (s *InMemoryStorage) Get(key string) (models.ServerModel, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	server, ok := s.servers[key]
	if !ok {
		return models.ServerModel{}, ErrNotFound
	}
	return server, nil
}

// Update atomically replaces the entry for key. It never creates a room:
// an unknown key yields ErrNotFound.
//
// Writes carrying an UpdatedAt older than the committed one are stale writes
// that lost the concurrent race (the newer write already committed). They are
// ignored without error so that old payloads can neither overwrite newer data
// nor roll the freshness timestamp backwards (which would make a live room
// look expired). A write without a timestamp is stamped at commit time, so
// concurrent updates converge on the last write that acquires the lock.
func (s *InMemoryStorage) Update(key string, server models.ServerModel) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	current, ok := s.servers[key]
	if !ok {
		return ErrNotFound
	}

	server.ID = key
	// Creation time is immutable: always preserve the original value.
	server.CreatedAt = current.CreatedAt

	if !server.UpdatedAt.IsZero() && server.UpdatedAt.Before(current.UpdatedAt) {
		// Stale write: the newer committed state wins; keep it untouched.
		return nil
	}
	if server.UpdatedAt.IsZero() {
		server.UpdatedAt = s.now()
	}

	s.servers[key] = server
	return nil
}

// Delete removes an existing room and reports ErrNotFound for an unknown key.
// Callers use the returned error to decide whether the count may decrease.
func (s *InMemoryStorage) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.servers[key]; !ok {
		return ErrNotFound
	}
	delete(s.servers, key)
	return nil
}

func (s *InMemoryStorage) List() ([]models.ServerModel, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	servers := make([]models.ServerModel, 0, len(s.servers))
	for _, server := range s.servers {
		servers = append(servers, server)
	}
	return servers, nil
}

func (s *InMemoryStorage) Search(req []models.SearchRequest) ([]models.ServerModel, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	servers := make([]models.ServerModel, 0)
	for _, server := range s.servers {
		if s.matches(req, server) {
			servers = append(servers, server)
		}
	}
	return servers, nil
}

func (s *InMemoryStorage) Add(server models.ServerModel) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.servers[server.ID]; exists {
		return ErrAlreadyExists
	}
	s.servers[server.ID] = server
	return nil
}

// Count returns the number of rooms currently held by the catalog.
func (s *InMemoryStorage) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.servers)
}

// ListLive returns only rooms that are alive at now and runs an atomic
// reclamation pass over expired rooms. The returned removed count is the
// number of rooms deleted by this call.
func (s *InMemoryStorage) ListLive(now time.Time, ttl time.Duration) ([]models.ServerModel, int, error) {
	s.mu.RLock()
	live := make([]models.ServerModel, 0, len(s.servers))
	candidates := make([]models.ServerModel, 0)
	for _, server := range s.servers {
		if server.IsExpired(now, ttl) {
			candidates = append(candidates, server)
		} else {
			live = append(live, server)
		}
	}
	s.mu.RUnlock()

	removed, survivors := s.reclaimCandidates(candidates, now, ttl)
	live = append(live, survivors...)
	return live, removed, nil
}

// SearchLive returns only matching rooms that are alive at now and runs the
// same atomic reclamation pass as ListLive.
func (s *InMemoryStorage) SearchLive(req []models.SearchRequest, now time.Time, ttl time.Duration) ([]models.ServerModel, int, error) {
	s.mu.RLock()
	live := make([]models.ServerModel, 0)
	candidates := make([]models.ServerModel, 0)
	for _, server := range s.servers {
		if server.IsExpired(now, ttl) {
			candidates = append(candidates, server)
		} else if s.matches(req, server) {
			live = append(live, server)
		}
	}
	s.mu.RUnlock()

	removed, survivors := s.reclaimCandidates(candidates, now, ttl)
	for _, survivor := range survivors {
		if s.matches(req, survivor) {
			live = append(live, survivor)
		}
	}
	return live, removed, nil
}

// ReclaimExpired removes every room expired at now. It is safe to call from
// list/search handlers, a background sweeper, or an explicit admin trigger,
// any number of times and concurrently.
func (s *InMemoryStorage) ReclaimExpired(now time.Time, ttl time.Duration) (int, error) {
	s.mu.RLock()
	candidates := make([]models.ServerModel, 0)
	for _, server := range s.servers {
		if server.IsExpired(now, ttl) {
			candidates = append(candidates, server)
		}
	}
	s.mu.RUnlock()

	removed, _ := s.reclaimCandidates(candidates, now, ttl)
	return removed, nil
}

// reclaimCandidates conditionally deletes the given expired snapshots.
//
// The re-check and the delete run under one write lock. For each candidate we
// inspect the committed entry:
//   - missing: another reclaim pass already removed it; that pass owns the
//     metric accounting, so this call does not count it;
//   - no longer expired: a concurrent update refreshed it; keep it and return
//     the current state as a survivor so the caller's live result includes it;
//   - still expired: delete exactly this room and count the removal once.
func (s *InMemoryStorage) reclaimCandidates(candidates []models.ServerModel, now time.Time, ttl time.Duration) (int, []models.ServerModel) {
	if len(candidates) == 0 {
		return 0, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	removed := 0
	survivors := make([]models.ServerModel, 0)

	for _, candidate := range candidates {
		current, ok := s.servers[candidate.ID]
		if !ok {
			continue
		}
		if !current.IsExpired(now, ttl) {
			// Refreshed by a concurrent update between the snapshot and the
			// removal point: the room is valid again and must be preserved.
			survivors = append(survivors, current)
			continue
		}
		delete(s.servers, candidate.ID)
		removed++
	}
	return removed, survivors
}

// matches reports whether the room satisfies every search condition. A
// malformed condition (unknown field, type mismatch) makes the room a
// non-match instead of aborting the whole query.
func (s *InMemoryStorage) matches(req []models.SearchRequest, server models.ServerModel) bool {
	ok, err := s.search.SearchOne(req, server.ToServer())
	return err == nil && ok
}
