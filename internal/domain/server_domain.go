package domain

import (
	"game-server-selector/internal/models"
	"game-server-selector/internal/services"
	"time"

	"github.com/google/uuid"
)

type ServerDomain interface {
	CreateServer(req models.CreateServerRequest) (models.ServerModel, error)
	GetServer(ID string) (models.Server, error)
	UpdateServer(ID string, req models.UpdateServerRequest) (models.Server, error)
	DeleteServer(ID string) error
	ListServers() ([]models.Server, error)
	SearchServers(search []models.SearchRequest) ([]models.Server, error)
}

// ExpiryReclaimer is an optional capability implemented by *serverDomain. It
// lets the process-wide sweeper and the explicit HTTP trigger run the same
// reliable, idempotent reclamation used by list/search.
type ExpiryReclaimer interface {
	ReclaimExpired() (int, error)
}

type serverDomain struct {
	serverService services.ServerService
	configService services.ConfigService
}

func NewServerDomain(s services.ServerService, c services.ConfigService) ServerDomain {
	return &serverDomain{
		serverService: s,
		configService: c,
	}
}

func (s *serverDomain) CreateServer(req models.CreateServerRequest) (models.ServerModel, error) {
	now := time.Now()
	server := models.ServerModel{
		ID:                 uuid.New().String(),
		Name:               req.Name,
		Port:               req.Port,
		IP:                 req.IP,
		CustomData:         req.CustomData,
		Capacity:           req.Capacity,
		CurrentPlayerCount: req.CurrentPlayerCount,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if err := s.serverService.CreateServer(server); err != nil {
		return models.ServerModel{}, err
	}
	return server, nil
}

func (s *serverDomain) GetServer(ID string) (models.Server, error) {
	serverModel, err := s.serverService.GetServer(ID)
	if err != nil {
		return models.Server{}, err
	}
	return serverModel.ToServer(), nil
}

// UpdateServer applies the request to the existing room and refreshes its
// last-update timestamp.
//
// The existence check happens first (and the storage update independently
// refuses unknown IDs), so updating a missing room fails with
// storage.ErrNotFound instead of creating one. Concurrent updates are
// serialized by the storage lock; a stale write carrying an older timestamp is
// suppressed by the storage, and the returned state is re-read from the
// catalog so callers always observe the converged last valid write.
func (s *serverDomain) UpdateServer(ID string, req models.UpdateServerRequest) (models.Server, error) {
	current, err := s.serverService.GetServer(ID)
	if err != nil {
		return models.Server{}, err
	}

	current.Name = req.Name
	current.Port = req.Port
	current.IP = req.IP
	current.CustomData = req.CustomData
	current.Capacity = req.Capacity
	current.CurrentPlayerCount = req.CurrentPlayerCount
	current.UpdatedAt = time.Now()

	if err := s.serverService.UpdateServer(ID, current); err != nil {
		return models.Server{}, err
	}

	// Re-read the authoritative stored state: when this write was a stale
	// loser the storage kept the newer write, and the response must reflect
	// what clients will subsequently see.
	stored, err := s.serverService.GetServer(ID)
	if err != nil {
		return models.Server{}, err
	}
	return stored.ToServer(), nil
}

func (s *serverDomain) DeleteServer(ID string) error {
	return s.serverService.DeleteServer(ID)
}

func (s *serverDomain) ListServers() ([]models.Server, error) {
	serverModelList, err := s.liveList(time.Now())
	if err != nil {
		return nil, err
	}
	return toServers(serverModelList), nil
}

func (s *serverDomain) SearchServers(search []models.SearchRequest) ([]models.Server, error) {
	serverModelList, err := s.searchLive(search, time.Now())
	if err != nil {
		return nil, err
	}
	return toServers(serverModelList), nil
}

// ReclaimExpired runs one reliable, repeatable reclamation pass and returns
// the number of rooms actually removed.
func (s *serverDomain) ReclaimExpired() (int, error) {
	reclaimer, ok := s.serverService.(services.ExpiryReclaimer)
	if !ok {
		return 0, nil
	}
	return reclaimer.ReclaimExpired(time.Now(), s.expiryTTL())
}

func (s *serverDomain) liveList(now time.Time) ([]models.ServerModel, error) {
	ttl := s.expiryTTL()
	if reclaimer, ok := s.serverService.(services.ExpiryReclaimer); ok {
		servers, _, err := reclaimer.ListLive(now, ttl)
		return servers, err
	}

	// Fallback for storages without atomic live reclaim: filter expired
	// entries out of the result.
	servers, err := s.serverService.ListServers()
	if err != nil {
		return nil, err
	}
	return filterExpired(servers, now, ttl), nil
}

func (s *serverDomain) searchLive(search []models.SearchRequest, now time.Time) ([]models.ServerModel, error) {
	ttl := s.expiryTTL()
	if reclaimer, ok := s.serverService.(services.ExpiryReclaimer); ok {
		servers, _, err := reclaimer.SearchLive(search, now, ttl)
		return servers, err
	}

	servers, err := s.serverService.SearchServers(search)
	if err != nil {
		return nil, err
	}
	return filterExpired(servers, now, ttl), nil
}

func (s *serverDomain) expiryTTL() time.Duration {
	seconds := s.configService.GetServerDirtySeconds()
	if seconds <= 0 {
		seconds = 60
	}
	return time.Duration(seconds) * time.Second
}

func filterExpired(servers []models.ServerModel, now time.Time, ttl time.Duration) []models.ServerModel {
	live := make([]models.ServerModel, 0, len(servers))
	for _, serverModel := range servers {
		if !serverModel.IsExpired(now, ttl) {
			live = append(live, serverModel)
		}
	}
	return live
}

func toServers(serverModels []models.ServerModel) []models.Server {
	serverList := make([]models.Server, 0, len(serverModels))
	for _, serverModel := range serverModels {
		serverList = append(serverList, serverModel.ToServer())
	}
	return serverList
}
