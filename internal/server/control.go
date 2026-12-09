// control.go handles the client control plane (registration, data-conn parking, heartbeats).

package server

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// isClosed checks if the error is due to listener being closed.
func (s *Server) isClosed(err error) bool {
	return errors.Is(err, net.ErrClosed)
}

// startControlPlane accepts incoming client connections (registrations and data sockets)
// and dispatches each to handleControlConnection in a separate goroutine.
func (s *Server) startControlPlane() error {
	fmt.Printf("Control plane listening on %s\n", s.controlListener.Addr().String())

	for {
		conn, err := s.controlListener.Accept()
		if err != nil {
			if s.isClosed(err) {
				return nil // Graceful shutdown
			}
			return err
		}
		go s.handleControlConnection(conn)
	}
}

// registerSubdomain reserves a custom or random subdomain for a new client
// generation. It initializes the ClientConnection with a dedicated dataConns
// buffer (the tenant quota queue) and registers it in the tunnels map.
//
// If the requested name is still owned by a live control generation the
// registration fails with "already in use". If the previous generation has
// already ended (its control read loop returned and convergence started) the
// new generation supersedes it atomically; the old generation's queued
// channels are converged immediately and its later teardown cannot remove the
// new routing entry.
func (s *Server) registerSubdomain(conn net.Conn, requested string) (string, string, error) {
	secret, err := generateSessionSecret()
	if err != nil {
		return "", "", err
	}

	subdomain := strings.ToLower(strings.TrimSpace(requested))
	if subdomain != "" {
		if err := ValidateSubdomain(subdomain); err != nil {
			return "", "", err
		}

		client := s.newClientConnection(conn, subdomain, secret)
		if err := s.installSession(subdomain, client); err != nil {
			return "", "", err
		}
		return subdomain, secret, nil
	}

	// generate random subdomain, retry 5 times in case of collision

	for range 5 {
		sub, err := GenerateReadableSubdomain()
		if err != nil {
			return "", "", err
		}
		client := s.newClientConnection(conn, sub, secret)
		if err := s.installSession(sub, client); err == nil {
			return sub, secret, nil
		}
	}

	return "", "", fmt.Errorf("failed to generate unique subdomain")
}

// newClientConnection builds a fresh registration generation with its own
// quota queue and lifecycle state.
func (s *Server) newClientConnection(conn net.Conn, subdomain, secret string) ClientConnection {
	s.regMu.Lock()
	s.generation++
	generation := s.generation
	s.regMu.Unlock()

	return ClientConnection{
		conn:          conn,
		subdomain:     subdomain,
		dataConns:     make(chan net.Conn, defaultDataConnBuffer),
		sessionSecret: secret,
		generation:    generation,
		life:          newSessionLife(generation),
	}
}

// reconnectSupersedeGrace bounds how long a re-registration waits for the
// previous generation's control handler to finish detecting a close that the
// client already initiated. A genuinely live duplicate never closes its done
// channel, so after this grace the registration is still rejected as before.
const reconnectSupersedeGrace = 250 * time.Millisecond

// installSession stores next as the current generation for sub. A live
// existing generation keeps the name and returns an error. A retired or
// retiring generation is superseded: the new entry is stored and the old
// queue is drained/closed right away so reconnects within seconds regain the
// full quota without touching the new session.
func (s *Server) installSession(sub string, next ClientConnection) error {
	s.regMu.Lock()
	defer s.regMu.Unlock()

	if raw, ok := s.tunnels.Load(sub); ok {
		old, ok := raw.(ClientConnection)
		if !ok || old.life == nil {
			return fmt.Errorf("subdomain '%s' is already in use", sub)
		}

		if !old.life.isClosed() {
			// The old control peer may have just disconnected while its
			// read handler has not yet run convergence. Wait briefly for the
			// generation to retire; done is closed before the old teardown
			// takes regMu (see convergeSession ordering), so this cannot
			// deadlock.
			select {
			case <-old.life.Done():
			case <-time.After(reconnectSupersedeGrace):
				return fmt.Errorf("subdomain '%s' is already in use", sub)
			}
		}

		s.tunnels.Store(sub, next)
		// Converge the stale generation now. Its control handler's deferred
		// convergence will call retire again (idempotent) and CAS-remove,
		// which is a no-op because the current life pointer differs.
		old.life.retire(old.dataConns)
		return nil
	}

	s.tunnels.Store(sub, next)
	return nil
}

// unregisterIfCurrent deletes the routing entry for c only when c's
// generation is still the installed one. This prevents an old session's
// teardown from deleting a newer session that re-registered the same name.
func (s *Server) unregisterIfCurrent(c ClientConnection) {
	s.regMu.Lock()
	defer s.regMu.Unlock()

	if raw, ok := s.tunnels.Load(c.subdomain); ok {
		if cur, ok := raw.(ClientConnection); ok && cur.life == c.life {
			s.tunnels.Delete(c.subdomain)
		}
	}
}

// convergeSession is the single convergence path shared by active control
// disconnect and heartbeat/idle timeout. It retires the generation (closing
// queued-but-unused data channels and waking waiting visitors) and removes
// the subdomain from routing unless a newer generation superseded it.
func (s *Server) convergeSession(c ClientConnection) {
	if c.life != nil {
		c.life.retire(c.dataConns)
	}
	s.unregisterIfCurrent(c)
}

// handleControlConnection processes an incoming client socket.
// It handles two distinct connection types:
//  1. Data connection (TypeData): stores the socket in the tenant's dataConns buffer
//     for proxying incoming public HTTP visitors.
//  2. Control connection (default): registers the subdomain, replies with the public URL,
//     and stays open to monitor client lifecycle and detect disconnects.
func (s *Server) handleControlConnection(conn net.Conn) {
	req, br, err := s.readHandshake(conn)
	if err != nil {
		conn.Close()
		return
	}

	if req.Type == protocol.TypeData {
		s.parkDataConnection(conn, br, req)
		return
	}

	s.handleControlRegistration(conn, br, req)
}

// readHandshake reads the single line-delimited JSON handshake. The wire
// protocol frames each handshake as one compact JSON object terminated by
// '\n' (clients use json.Encoder). Reading up to and including the newline
// with a buffered reader guarantees the framing byte is consumed from the
// socket before the connection is used for raw proxying or heartbeat reads.
//
// This matters for data connections: decoding with json.Decoder directly stops
// at the closing '}' and may leave the encoder's terminating '\n' in the
// kernel receive buffer when the bytes arrive in separate read segments. The
// proxy then copies that leftover newline to the public visitor as the first
// byte of the HTTP response, producing a malformed status line. The returned
// bufio.Reader must back all later reads on the connection so any bytes
// buffered together with the handshake are preserved.
func (s *Server) readHandshake(conn net.Conn) (protocol.TunnelRequest, *bufio.Reader, error) {
	_ = conn.SetReadDeadline(time.Now().Add(s.handshakeTimeout))

	br := bufio.NewReaderSize(conn, s.maxHandshakeBytes+1)
	line, err := br.ReadBytes('\n')

	_ = conn.SetReadDeadline(time.Time{})

	if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
		return protocol.TunnelRequest{}, br, err
	}
	if len(line) == 0 || len(line) > s.maxHandshakeBytes {
		return protocol.TunnelRequest{}, br, fmt.Errorf("handshake exceeds %d bytes", s.maxHandshakeBytes)
	}

	var req protocol.TunnelRequest
	if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
		return protocol.TunnelRequest{}, br, err
	}
	return req, br, nil
}

func (s *Server) parkDataConnection(conn net.Conn, br *bufio.Reader, req protocol.TunnelRequest) {
	val, ok := s.tunnels.Load(req.Subdomain)
	if !ok {
		conn.Close() // Subdomain not registered (or already converged), reject
		return
	}

	client := val.(ClientConnection)

	// Verify that this data socket holds the secret for this tunnel generation
	if subtle.ConstantTimeCompare([]byte(req.SessionSecret), []byte(client.sessionSecret)) != 1 {
		conn.Close() // Invalid session secret (e.g. a stale socket from a previous generation)
		return
	}

	// Route all later reads through the handshake buffer so no framing or
	// pipelined byte is lost; the parked value is the raw net.Conn as far as
	// the proxy is concerned.
	var parked net.Conn = &bufferedConn{Conn: conn, br: br}

	if client.life != nil {
		// park serializes against generation retirement: a retiring queue
		// closes this socket instead of accepting it.
		client.life.park(client.dataConns, parked)
		return
	}

	// Fallback for ClientConnection values constructed without lifecycle state.
	select {
	case client.dataConns <- parked: // Parked in tenant's pool
	default:
		_ = parked.Close() // Buffer full (10 sockets already waiting), drop excess
	}
}

func (s *Server) handleControlRegistration(conn net.Conn, br *bufio.Reader, req protocol.TunnelRequest) {
	defer conn.Close()

	if s.token != "" {
		matchedVal := subtle.ConstantTimeCompare([]byte(req.Token), []byte(s.token))
		if matchedVal != 1 {
			errUnauthorizedResp := protocol.TunnelResponse{Error: protocol.ErrUnauthorized}
			_ = json.NewEncoder(conn).Encode(&errUnauthorizedResp)
			return
		}
	}

	subdomain, sessionSecret, err := s.registerSubdomain(conn, req.Subdomain)
	if err != nil {
		_ = json.NewEncoder(conn).Encode(protocol.TunnelResponse{Error: err.Error()})
		return
	}

	raw, ok := s.tunnels.Load(subdomain)
	if !ok {
		// Impossible immediately after a successful install, but never leave
		// a control connection unattended without convergence state.
		return
	}
	session := raw.(ClientConnection)

	// Every exit from this handler after a successful registration converges
	// the generation. monitorHeartbeat returns both on an explicit peer close
	// (EOF/reset) and on the idle read deadline (heartbeat timeout), so the
	// three lifecycle cases share exactly one cleanup path. Defers run LIFO:
	// converge first, then the control socket is closed by the outer defer.
	defer s.convergeSession(session)

	publicURL := fmt.Sprintf("http://%s.%s:%d", subdomain, s.domain, s.publicPort)
	resp := protocol.TunnelResponse{
		Subdomain:      subdomain,
		PublicURL:      publicURL,
		SessionSecret:  sessionSecret,
		MaxConnections: defaultDataConnBuffer,
	}
	if err := json.NewEncoder(conn).Encode(resp); err != nil {
		return
	}

	s.monitorHeartbeat(br, conn, session.life)
}

func (s *Server) monitorHeartbeat(br *bufio.Reader, conn net.Conn, life *sessionLife) {
	buf := make([]byte, 1024)

	// keeping connection alive to detect disconnects
	// for other cases like ping we try to read again to check
	// that the connection is still alive
	for {
		_ = conn.SetReadDeadline(time.Now().Add(s.controlTimeout))
		if _, err := br.Read(buf); err != nil {
			// Both an explicit peer close (EOF/reset) and the heartbeat
			// idle deadline land here. Mark the generation ended immediately
			// so a fast reconnect can supersede without waiting for the
			// deferred convergence; the shared converge path drains the
			// queue and removes the routing entry afterwards.
			life.markEnded()
			return
		}
	}
}

func generateSessionSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
