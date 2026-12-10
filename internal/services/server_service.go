package services

import (
	"game-server-selector/internal/models"
	"game-server-selector/internal/storage"
	"time"
)

type ServerService interface {
	GetServer(ID string) (models.ServerModel, error)
	UpdateServer(ID string, server models.ServerModel) error
	DeleteServer(ID string) error
	ListServers() ([]models.ServerModel, error)
	SearchServers(search []models.SearchRequest) ([]models.ServerModel, error)
	CreateServer(server models.ServerModel) error
}

// ExpiryReclaimer is the capability used by the domain to read only live
// rooms while letting the storage atomically reclaim expired ones.
type ExpiryReclaimer interface {
	ListLive(now time.Time, ttl time.Duration) ([]models.ServerModel, int, error)
	SearchLive(search []models.SearchRequest, now time.Time, ttl time.Duration) ([]models.ServerModel, int, error)
	ReclaimExpired(now time.Time, ttl time.Duration) (int, error)
}

type serverService struct {
	storage       storage.Storage
	metricService MetricService
}

func NewServerService(s storage.Storage, m MetricService) ServerService {
	return &serverService{
		storage:       s,
		metricService: m,
	}
}

func (s *serverService) GetServer(ID string) (models.ServerModel, error) {
	return s.storage.Get(ID)
}

func (s *serverService) UpdateServer(ID string, server models.ServerModel) error {
	return s.storage.Update(ID, server)
}

// DeleteServer removes the room first and only then decreases the online
// count. A failed or repeated deletion (room already gone) returns the
// storage error without touching the metric, so the count can never drift
// down because of a duplicate reclaim/delete trigger.
func (s *serverService) DeleteServer(ID string) error {
	if err := s.storage.Delete(ID); err != nil {
		return err
	}
	s.metricService.DecServerCount()
	return nil
}

func (s *serverService) ListServers() ([]models.ServerModel, error) {
	return s.storage.List()
}

func (s *serverService) SearchServers(search []models.SearchRequest) ([]models.ServerModel, error) {
	return s.storage.Search(search)
}

// CreateServer persists the room first and only increases the online count
// after the storage accepted it. A failed creation leaves the metric untouched.
func (s *serverService) CreateServer(server models.ServerModel) error {
	if err := s.storage.Add(server); err != nil {
		return err
	}
	s.metricService.IncServerCount()
	return nil
}

func (s *serverService) ListLive(now time.Time, ttl time.Duration) ([]models.ServerModel, int, error) {
	reclaimer, ok := s.storage.(storage.ExpiryReclaimer)
	if !ok {
		servers, err := s.storage.List()
		if err != nil {
			return nil, 0, err
		}
		return filterLive(servers, now, ttl), 0, nil
	}

	servers, removed, err := reclaimer.ListLive(now, ttl)
	if err != nil {
		return nil, 0, err
	}
	s.accountRemovals(removed)
	return servers, removed, nil
}

func (s *serverService) SearchLive(search []models.SearchRequest, now time.Time, ttl time.Duration) ([]models.ServerModel, int, error) {
	reclaimer, ok := s.storage.(storage.ExpiryReclaimer)
	if !ok {
		servers, err := s.storage.Search(search)
		if err != nil {
			return nil, 0, err
		}
		return filterLive(servers, now, ttl), 0, nil
	}

	servers, removed, err := reclaimer.SearchLive(search, now, ttl)
	if err != nil {
		return nil, 0, err
	}
	s.accountRemovals(removed)
	return servers, removed, nil
}

func (s *serverService) ReclaimExpired(now time.Time, ttl time.Duration) (int, error) {
	reclaimer, ok := s.storage.(storage.ExpiryReclaimer)
	if !ok {
		return 0, nil
	}
	removed, err := reclaimer.ReclaimExpired(now, ttl)
	if err != nil {
		return removed, err
	}
	s.accountRemovals(removed)
	return removed, nil
}

// accountRemovals decreases the online count exactly once per room that the
// storage really deleted. The storage reports each removal to exactly one
// caller, so overlapping or repeated reclaim passes cannot double-count.
func (s *serverService) accountRemovals(removed int) {
	for i := 0; i < removed; i++ {
		s.metricService.DecServerCount()
	}
}

func filterLive(servers []models.ServerModel, now time.Time, ttl time.Duration) []models.ServerModel {
	live := make([]models.ServerModel, 0, len(servers))
	for _, server := range servers {
		if !server.IsExpired(now, ttl) {
			live = append(live, server)
		}
	}
	return live
}
