package models

import "time"

type ServerModel struct {
	ID                 string                 `json:"id"`
	Name               string                 `json:"name"`
	IP                 string                 `json:"ip"`
	Port               int                    `json:"port"`
	Capacity           int                    `json:"capacity"`
	CurrentPlayerCount int                    `json:"current_player_count"`
	CustomData         map[string]interface{} `json:"custom_data"`
	CreatedAt          time.Time              `json:"created_at"`
	UpdatedAt          time.Time              `json:"updated_at"`
}
type Server struct {
	Name               string                 `json:"name"`
	IP                 string                 `json:"ip"`
	Port               int                    `json:"port"`
	Capacity           int                    `json:"capacity"`
	CurrentPlayerCount int                    `json:"current_player_count"`
	CustomData         map[string]interface{} `json:"custom_data"`
	CreatedAt          time.Time              `json:"created_at"`
	UpdatedAt          time.Time              `json:"updated_at"`
}

// IsExpired reports whether the server has not been refreshed for at least ttl
// relative to now. The expiry boundary is inclusive: a room whose last
// update is exactly ttl old is considered offline.
func (s ServerModel) IsExpired(now time.Time, ttl time.Duration) bool {
	return now.Sub(s.UpdatedAt) >= ttl
}

func (s *ServerModel) ToServer() Server {
	return Server{
		Name:               s.Name,
		IP:                 s.IP,
		Port:               s.Port,
		Capacity:           s.Capacity,
		CurrentPlayerCount: s.CurrentPlayerCount,
		CustomData:         s.CustomData,
		CreatedAt:          s.CreatedAt,
		UpdatedAt:          s.UpdatedAt,
	}
}
