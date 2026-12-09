package zero

import (
	"crypto/rand"
	"errors"
	"fmt"
)

// Session represents one accepted client connection and its attached data.
type Session struct {
	sID      string
	uID      string
	conn     *Conn
	settings map[string]interface{}
}

// newUUIDv4 returns a random RFC 4122 version 4 UUID string.
// It uses only the standard library so the package has no external
// dependencies and builds fully offline.
func newUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing is not recoverable for a long-lived server;
		// callers only use the id as a map key, so fall back deterministically.
		return fmt.Sprintf("%016x-%016x", b[:8], b[8:])
	}
	// Set version (4) and variant (RFC 4122).
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// NewSession create a new session
func NewSession(conn *Conn) *Session {
	session := &Session{
		sID:      newUUIDv4(),
		uID:      "",
		conn:     conn,
		settings: make(map[string]interface{}),
	}

	return session
}

// GetSessionID get session ID
func (s *Session) GetSessionID() string {
	return s.sID
}

// BindUserID bind a user ID to session
func (s *Session) BindUserID(uid string) {
	s.uID = uid
}

// GetUserID get user ID
func (s *Session) GetUserID() string {
	return s.uID
}

// GetConn get zero.Conn pointer
func (s *Session) GetConn() *Conn {
	return s.conn
}

// SetConn set a zero.Conn to session
func (s *Session) SetConn(conn *Conn) {
	s.conn = conn
}

// GetSetting get setting
func (s *Session) GetSetting(key string) interface{} {
	if v, ok := s.settings[key]; ok {
		return v
	}

	return nil
}

// SetSetting set a setting
func (s *Session) SetSetting(key string, value interface{}) {
	s.settings[key] = value
}

// errSessionNotFound is returned when a unicast targets an unknown session.
var errSessionNotFound = errors.New("session not found")
