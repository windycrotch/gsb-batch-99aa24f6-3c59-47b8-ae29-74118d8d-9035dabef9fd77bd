package storage

import (
	"game-server-selector/internal/models"
	"time"
)

type Storage interface {
	Add(server models.ServerModel) error
	Get(key string) (models.ServerModel, error)
	// Update replaces an existing entry. It must fail with ErrNotFound when
	// the key does not exist instead of creating a new entry.
	Update(key string, server models.ServerModel) error
	// Delete removes an existing entry. It must fail with ErrNotFound when the
	// key does not exist, so callers only account for removals that happened.
	Delete(key string) error
	List() ([]models.ServerModel, error)
	Search(req []models.SearchRequest) ([]models.ServerModel, error)
}

// ExpiryReclaimer is an optional capability implemented by storages that can
// filter live entries and atomically reclaim expired ones.
//
// Every removal is conditional on the entry still being expired at the removal
// point, inside the same lock that guards updates: a concurrent update that
// refreshed the room after it was observed as expired makes the removal skip
// that room. Each real removal is reported to exactly one caller, so repeated
// or overlapping reclaim triggers never produce duplicate side effects.
type ExpiryReclaimer interface {
	// ListLive returns the rooms alive at now and reclaims expired rooms.
	// The second return value is the number of rooms this call actually
	// removed (and therefore the number of metric decrements the caller owes).
	ListLive(now time.Time, ttl time.Duration) ([]models.ServerModel, int, error)
	// SearchLive is ListLive restricted to rooms matching req.
	SearchLive(req []models.SearchRequest, now time.Time, ttl time.Duration) ([]models.ServerModel, int, error)
	// ReclaimExpired removes every room expired at now and reports how many
	// were removed by this call. Safe to invoke repeatedly and concurrently.
	ReclaimExpired(now time.Time, ttl time.Duration) (int, error)
}

// Counter is an optional capability for storages that report their current
// entry count without materialising the whole catalog.
type Counter interface {
	Count() int
}
