package proxy

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/user/pggate/internal/config"
	"github.com/user/pggate/internal/logging"
	"github.com/user/pggate/internal/metrics"
	"github.com/user/pggate/internal/pool"
	"github.com/user/pggate/internal/router"
)

const (
	SSLRequestCode = 80877103
)

type Proxy struct {
	poolManager        *pool.PoolManager
	router             *router.Router
	queryTimeout       time.Duration
	clientReadTimeout  time.Duration
	clientWriteTimeout time.Duration
	tlsConfig          *tls.Config
}

type ProxyConfig struct {
	PoolManager        *pool.PoolManager
	Router             *router.Router
	QueryTimeout       time.Duration
	ClientReadTimeout  time.Duration
	ClientWriteTimeout time.Duration
	TLSConfig          *tls.Config
}

func NewProxy(cfg ProxyConfig) *Proxy {
	return &Proxy{
		poolManager:        cfg.PoolManager,
		router:             cfg.Router,
		queryTimeout:       cfg.QueryTimeout,
		clientReadTimeout:  cfg.ClientReadTimeout,
		clientWriteTimeout: cfg.ClientWriteTimeout,
		tlsConfig:          cfg.TLSConfig,
	}
}

// Session owns one client connection and the backend connections currently
// pinned to it.
//
// Ownership rules:
//   - A backend connection is returned to its pool ONLY after a complete
//     protocol cycle drained to ReadyForQuery and the session no longer needs
//     pinning (no open transaction, no active session variables).
//   - A connection that encountered any transport/protocol error, or is
//     still mid-cycle when the session ends, is Discard'ed (closed), never
//     returned to the pool. This guarantees another session can never reuse a
//     connection whose protocol cycle is unfinished.
//   - While a transaction is open or session variables are in effect, the
//     primary connection stays cached on the session and is never pooled.
type Session struct {
	ctx           context.Context
	cancel        context.CancelFunc
	clientConn    net.Conn
	backendRWConn net.Conn
	backendROConn net.Conn
	backendROPool *pool.Pool
	inTransaction bool
	sessionPinned bool
	extendedDest  router.Destination
	extendedQuery string
	proxy         *Proxy
	requestID     string
}

func generateRequestID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// writeClient writes a message to the client with a per-write deadline.
func (s *Session) writeClient(b []byte) error {
	if s.proxy.clientWriteTimeout > 0 {
		_ = s.clientConn.SetWriteDeadline(time.Now().Add(s.proxy.clientWriteTimeout))
		defer s.clientConn.SetWriteDeadline(time.Time{})
	}
	_, err := s.clientConn.Write(b)
	return err
}

// sendErrorToClient sends a PostgreSQL ErrorResponse message to the client.
// Fields: S=severity, C=code, M=message per PG wire protocol.
func (s *Session) sendErrorToClient(severity, code, message string) {
	var body []byte
	body = append(body, 'S')
	body = append(body, []byte(severity)...)
	body = append(body, 0)
	body = append(body, 'V') // non-localized severity
	body = append(body, []byte(severity)...)
	body = append(body, 0)
	body = append(body, 'C')
	body = append(body, []byte(code)...)
	body = append(body, 0)
	body = append(body, 'M')
	body = append(body, []byte(message)...)
	body = append(body, 0)
	body = append(body, 0) // terminator

	length := int32(4 + len(body))
	msg := make([]byte, 1+4+len(body))
	msg[0] = config.ErrorResponse
	binary.BigEndian.PutUint32(msg[1:5], uint32(length))
	copy(msg[5:], body)

	_ = s.writeClient(msg)
}

// sendReadyForQuery sends a ReadyForQuery message indicating idle state.
func (s *Session) sendReadyForQuery() {
	// ReadyForQuery: 'Z' + int32(5) + byte('I' = idle)
	msg := []byte{'Z', 0, 0, 0, 5, 'I'}
	_ = s.writeClient(msg)
}

func (p *Proxy) HandleClient(ctx context.Context, clientConn net.Conn) {
	reqID := generateRequestID()
	ctx = logging.WithRequestID(ctx, reqID)
	log := logging.FromContext(ctx)

	startupMsg, err := HandleHandshake(clientConn, p.tlsConfig)
	if err != nil {
		log.Error("handshake failed", "error", err)
		metrics.IncErrors("handshake")
		return
	}

	sessionCtx, cancel := context.WithCancel(ctx)
	session := &Session{
		ctx:        sessionCtx,
		cancel:     cancel,
		clientConn: clientConn,
		proxy:      p,
		requestID:  reqID,
	}
	defer session.Cleanup()

	if err := session.Init(startupMsg); err != nil {
		log.Error("session init failed", "error", err)
		metrics.IncErrors("session_init")
		return
	}

	metrics.AuthAttempts.WithLabelValues("success").Inc()
	session.Run()
}

func (s *Session) Init(startupMsg []byte) error {
	conn, err := s.ensureRW()
	if err != nil {
		return fmt.Errorf("failed to get primary connection for init: %w", err)
	}
	if _, err := conn.Write(startupMsg); err != nil {
		return fmt.Errorf("failed to forward startup message: %w", err)
	}
	if _, err := s.proxyResponse(conn); err != nil {
		return err
	}
	// The authentication/startup cycle completed at ReadyForQuery, a clean
	// boundary, and the session has no transaction or variable pin yet.
	// Return the handshake connection to the pool immediately: a session
	// that only ever sends read-only queries must not hold a primary
	// connection for its lifetime (which would starve primary failover and
	// pool capacity). The first write/transaction query re-acquires the
	// primary connection and pins it for the transaction as usual.
	s.releaseAtBoundary()
	return nil
}

func (s *Session) Run() {
	log := logging.FromContext(s.ctx)
	headerBuf := make([]byte, 5)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		// Refresh the client read deadline for every message: the configured
		// timeout is an idle/per-message limit, not an absolute deadline set
		// at accept time (which would kill long-lived high-throughput
		// sessions mid-run).
		if s.proxy.clientReadTimeout > 0 {
			_ = s.clientConn.SetReadDeadline(time.Now().Add(s.proxy.clientReadTimeout))
		}

		if _, err := io.ReadFull(s.clientConn, headerBuf[:1]); err != nil {
			if err != io.EOF {
				log.Debug("client read error", "error", err)
			}
			return
		}

		msgType := headerBuf[0]
		if _, err := io.ReadFull(s.clientConn, headerBuf[1:5]); err != nil {
			log.Error("error reading message length", "error", err)
			return
		}

		length := int32(binary.BigEndian.Uint32(headerBuf[1:5]))
		if length < 4 {
			log.Error("invalid message length", "length", length)
			s.sendErrorToClient("FATAL", "08P01", "invalid message length")
			return
		}
		if length > config.MaxMessageSize {
			log.Error("message too large", "length", length, "max", config.MaxMessageSize)
			s.sendErrorToClient("FATAL", "08P01", fmt.Sprintf("message size %d exceeds maximum %d", length, config.MaxMessageSize))
			return
		}

		msgBody := make([]byte, length-4)
		if len(msgBody) > 0 {
			if _, err := io.ReadFull(s.clientConn, msgBody); err != nil {
				log.Error("error reading message body", "error", err)
				return
			}
		}

		metrics.BytesTransferred.WithLabelValues("client_to_proxy").Add(float64(5 + len(msgBody)))

		fullMsg := buildMessage(msgType, headerBuf[1:5], msgBody)

		switch msgType {
		case config.QueryMessage:
			if err := s.handleSimpleQuery(fullMsg, msgBody); err != nil {
				log.Error("query handling error", "error", err)
				return
			}

		case config.ParseMessage:
			if err := s.handleParse(fullMsg, msgBody); err != nil {
				log.Error("parse handling error", "error", err)
				return
			}

		case config.BindMessage, config.ExecuteMessage,
			config.DescribeMessage, config.CloseMessage:
			if err := s.forwardExtended(fullMsg); err != nil {
				log.Error("extended protocol error", "msg_type", string(msgType), "error", err)
				return
			}

		case config.SyncMessage:
			if err := s.handleSync(fullMsg); err != nil {
				log.Error("sync handling error", "error", err)
				return
			}

		case config.FlushMessage:
			if err := s.handleFlush(fullMsg); err != nil {
				log.Error("flush handling error", "error", err)
				return
			}

		case config.TerminateMessage:
			log.Debug("client terminated connection")
			return

			// COPY protocol: client sends CopyData/CopyDone/CopyFail during COPY FROM
		case config.CopyData, config.CopyDone, config.CopyFail:
			if err := s.forwardCopyFromClient(fullMsg); err != nil {
				log.Error("copy protocol error", "error", err)
				return
			}

		default:
			if err := s.forwardToPrimary(fullMsg); err != nil {
				log.Error("forward to primary error", "msg_type", string(msgType), "error", err)
				return
			}
		}
	}
}

// routeState returns the session pinning state used for routing decisions.
func (s *Session) routePinned() bool {
	return s.inTransaction || s.sessionPinned
}

func (s *Session) countRoute(dest router.Destination) {
	if dest == router.Primary {
		metrics.IncPrimaryQueries()
	} else {
		metrics.IncReplicaQueries()
	}
}

func (s *Session) handleSimpleQuery(fullMsg, msgBody []byte) error {
	metrics.IncTotalQueries()
	query := string(msgBody[:len(msgBody)-1])
	log := logging.FromContext(s.ctx)
	log.Debug("query", "sql", query)

	dest := s.proxy.router.Route(query, s.routePinned())
	s.countRoute(dest)

	// A Replica decision means the router verified a pure read-only statement
	// with no open transaction/variable pin. Those are safe to fail over to
	// another healthy replica or the primary on a transport error, and the
	// connection is acquired per-query and returned immediately at the
	// ReadyForQuery boundary.
	if dest == router.Replica && !s.routePinned() {
		return s.handleReadOnlySimple(fullMsg)
	}

	return s.handlePrimarySimple(fullMsg, query)
}

// handleReadOnlySimple dispatches a verified read-only query to a replica
// (with primary fallback inside GetRO) and transparently retries once on
// another backend if the connection fails before any response bytes reach
// the client.
func (s *Session) handleReadOnlySimple(fullMsg []byte) error {
	var lastErr error

	for attempt := 0; attempt < 2; attempt++ {
		conn, pool, err := s.proxy.poolManager.GetRO(s.ctx)
		if err != nil {
			lastErr = err
			metrics.IncErrors("backend_conn")
			break
		}
		metrics.IncBackendQuery(pool.Role(), pool.Address())

		if s.proxy.queryTimeout > 0 {
			_ = conn.SetDeadline(time.Now().Add(s.proxy.queryTimeout))
		}
		start := time.Now()

		if _, err := conn.Write(fullMsg); err != nil {
			_ = conn.SetDeadline(time.Time{})
			s.proxy.poolManager.DiscardRO(conn, pool)
			s.proxy.poolManager.ReportBackendFailure(pool, err)
			lastErr = err
			continue
		}

		forwarded, respErr := s.proxyResponse(conn)
		_ = conn.SetDeadline(time.Time{})

		if respErr != nil {
			metrics.IncErrors("proxy_response")
			s.proxy.poolManager.DiscardRO(conn, pool)
			s.proxy.poolManager.ReportBackendFailure(pool, respErr)
			if forwarded == 0 {
				// No bytes streamed to the client yet: the read-only query
				// is safe to replay on another backend.
				lastErr = respErr
				continue
			}
			// Partial result already sent; close the query cleanly with an
			// error and ReadyForQuery so the client can handle it.
			s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend response interrupted: %v", respErr))
			s.sendReadyForQuery()
			return nil
		}

		metrics.ObserveQueryDuration(pool.Role(), time.Since(start))
		// Clean protocol boundary: return the connection to its pool.
		s.proxy.poolManager.PutRO(conn, pool)
		return nil
	}

	logging.FromContext(s.ctx).Warn("read query failed on all backends", "error", lastErr)
	metrics.IncErrors("backend_conn")
	s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", lastErr))
	s.sendReadyForQuery()
	return nil // session survives; the client may retry
}

// handlePrimarySimple dispatches a write/transaction/pinned query on the
// session's cached primary connection. Transaction statements always reuse
// the same backend connection for the whole transaction.
func (s *Session) handlePrimarySimple(fullMsg []byte, query string) error {
	conn, err := s.ensureRW()
	if err != nil {
		metrics.IncErrors("backend_conn")
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil // don't kill the session — client can retry
	}
	metrics.IncBackendQuery(router.Primary.String(), s.proxy.poolManager.RWPool.Address())

	if s.proxy.queryTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(s.proxy.queryTimeout))
	}
	start := time.Now()

	if _, err := conn.Write(fullMsg); err != nil {
		metrics.IncErrors("backend_write")
		return s.failBackend(router.Primary, fmt.Errorf("error forwarding query to backend: %w", err))
	}

	if _, err := s.proxyResponse(conn); err != nil {
		metrics.IncErrors("proxy_response")
		return s.failBackend(router.Primary, fmt.Errorf("error proxying response: %w", err))
	}
	metrics.ObserveQueryDuration(router.Primary.String(), time.Since(start))

	// Update session state from the completed query, then release whatever
	// is safe to multiplex. COMMIT/ROLLBACK clears the transaction pin and
	// RESET clears the variable pin; releaseAtBoundary returns the primary
	// connection immediately so the next read can use a replica.
	s.applyQueryState(router.ClassifyQueryState(query))
	s.releaseAtBoundary()
	return nil
}

func (s *Session) handleParse(fullMsg, msgBody []byte) error {
	metrics.IncTotalQueries()
	query := s.extractQueryFromParse(msgBody)
	log := logging.FromContext(s.ctx)
	log.Debug("parse", "sql", query)
	s.extendedQuery = query

	s.extendedDest = s.proxy.router.Route(query, s.routePinned())
	s.countRoute(s.extendedDest)

	conn, err := s.getBackendConn(s.extendedDest)
	if err != nil {
		metrics.IncErrors("backend_conn")
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}

	metrics.IncBackendQuery(s.extendedDest.String(), s.backendPoolAddress(s.extendedDest))

	if _, err := conn.Write(fullMsg); err != nil {
		metrics.IncErrors("backend_write")
		return s.failBackend(s.extendedDest, fmt.Errorf("error forwarding Parse to backend: %w", err))
	}
	return nil
}

func (s *Session) forwardExtended(fullMsg []byte) error {
	conn, err := s.getBackendConn(s.extendedDest)
	if err != nil {
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}
	if _, err := conn.Write(fullMsg); err != nil {
		return s.failBackend(s.extendedDest, fmt.Errorf("error forwarding extended message: %w", err))
	}
	return nil
}

// handleSync completes an extended-protocol cycle: forwards Sync, drains the
// backend response stream to ReadyForQuery, updates transaction/variable
// state and returns connections to the pool only at this clean boundary.
func (s *Session) handleSync(fullMsg []byte) error {
	conn, err := s.getBackendConn(s.extendedDest)
	if err != nil {
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}

	if s.proxy.queryTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(s.proxy.queryTimeout))
	}

	if _, err := conn.Write(fullMsg); err != nil {
		return s.failBackend(s.extendedDest, fmt.Errorf("error forwarding Sync: %w", err))
	}
	if _, err := s.proxyResponse(conn); err != nil {
		return s.failBackend(s.extendedDest, fmt.Errorf("error proxying Sync response: %w", err))
	}
	_ = conn.SetDeadline(time.Time{})

	// The cycle completed at ReadyForQuery; now the state effects of the
	// parsed query are known and connections may be multiplexed.
	s.applyQueryState(router.ClassifyQueryState(s.extendedQuery))
	s.releaseAtBoundary()
	return nil
}

// handleFlush forwards Flush and relays the already-produced backend output
// up to the end of the flushed batch (CommandComplete/ErrorResponse). Unlike
// Sync, Flush does not produce ReadyForQuery, so the connection MUST stay
// pinned to this session; it is not returned to the pool here.
func (s *Session) handleFlush(fullMsg []byte) error {
	conn, err := s.getBackendConn(s.extendedDest)
	if err != nil {
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}

	if s.proxy.queryTimeout > 0 {
		_ = conn.SetDeadline(time.Now().Add(s.proxy.queryTimeout))
	}
	if _, err := conn.Write(fullMsg); err != nil {
		return s.failBackend(s.extendedDest, fmt.Errorf("error forwarding Flush: %w", err))
	}
	if err := s.proxyFlushResponse(conn); err != nil {
		return s.failBackend(s.extendedDest, fmt.Errorf("error proxying Flush response: %w", err))
	}
	_ = conn.SetDeadline(time.Time{})
	return nil
}

// proxyFlushResponse relays backend messages produced after a Flush until a
// batch-end marker (CommandComplete or ErrorResponse), preserving order.
func (s *Session) proxyFlushResponse(backendConn net.Conn) error {
	headerBuf := make([]byte, 5)
	for {
		if _, err := io.ReadFull(backendConn, headerBuf[:1]); err != nil {
			return err
		}
		msgType := headerBuf[0]
		if _, err := io.ReadFull(backendConn, headerBuf[1:5]); err != nil {
			return err
		}
		length := int32(binary.BigEndian.Uint32(headerBuf[1:5]))
		if length < 4 || length > config.MaxMessageSize {
			return fmt.Errorf("invalid backend message length %d", length)
		}
		body := make([]byte, length-4)
		if len(body) > 0 {
			if _, err := io.ReadFull(backendConn, body); err != nil {
				return err
			}
		}
		resp := buildMessage(msgType, headerBuf[1:5], body)
		if err := s.writeClient(resp); err != nil {
			return err
		}
		metrics.BytesTransferred.WithLabelValues("proxy_to_client").Add(float64(len(resp)))

		switch msgType {
		case config.CommandComplete, config.ErrorResponse, config.ReadyForQuery:
			return nil
		}
	}
}

func (s *Session) forwardToPrimary(fullMsg []byte) error {
	conn, err := s.ensureRW()
	if err != nil {
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}
	if _, err := conn.Write(fullMsg); err != nil {
		return s.failBackend(router.Primary, fmt.Errorf("error forwarding message to RW backend: %w", err))
	}
	if _, err := s.proxyResponse(conn); err != nil {
		return s.failBackend(router.Primary, fmt.Errorf("error proxying RW response: %w", err))
	}
	return nil
}

// forwardCopyFromClient forwards COPY data messages (CopyData, CopyDone, CopyFail)
// from the client to the backend during a COPY FROM STDIN operation.
func (s *Session) forwardCopyFromClient(fullMsg []byte) error {
	// COPY always goes to primary (it is a write operation)
	conn, err := s.ensureRW()
	if err != nil {
		s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection failed: %v", err))
		s.sendReadyForQuery()
		return nil
	}
	if _, err := conn.Write(fullMsg); err != nil {
		return s.failBackend(router.Primary, fmt.Errorf("error forwarding COPY data: %w", err))
	}

	// After CopyDone or CopyFail, the backend sends CommandComplete + ReadyForQuery
	// (or ErrorResponse + ReadyForQuery). We need to proxy that response.
	msgType := fullMsg[0]
	if msgType == config.CopyDone || msgType == config.CopyFail {
		if _, err := s.proxyResponse(conn); err != nil {
			return s.failBackend(router.Primary, fmt.Errorf("error proxying COPY response: %w", err))
		}
		s.releaseAtBoundary()
	}
	return nil
}

// proxyCopyToClient handles COPY TO STDOUT: streams CopyData messages from backend
// to client until CopyDone or ErrorResponse is received.
func (s *Session) proxyCopyToClient(backendConn net.Conn) error {
	headerBuf := make([]byte, 5)
	for {
		if _, err := io.ReadFull(backendConn, headerBuf[:1]); err != nil {
			return err
		}
		msgType := headerBuf[0]

		if _, err := io.ReadFull(backendConn, headerBuf[1:5]); err != nil {
			return err
		}
		length := int32(binary.BigEndian.Uint32(headerBuf[1:5]))

		body := make([]byte, length-4)
		if len(body) > 0 {
			if _, err := io.ReadFull(backendConn, body); err != nil {
				return err
			}
		}

		resp := buildMessage(msgType, headerBuf[1:5], body)
		if err := s.writeClient(resp); err != nil {
			return err
		}
		metrics.BytesTransferred.WithLabelValues("proxy_to_client").Add(float64(len(resp)))

		// CopyDone or ErrorResponse ends the COPY stream.
		// After that, backend sends CommandComplete + ReadyForQuery via normal proxyResponse.
		if msgType == config.CopyDone || msgType == config.ErrorResponse {
			return nil
		}
	}
}

// failBackend handles a backend transport/protocol failure. The dirty
// connection is always discarded (closed) so it can never be reused in an
// unfinished protocol state. If the session is inside a transaction the
// backend transaction is lost, so the session must end with FATAL; otherwise
// an ErrorResponse + ReadyForQuery keeps the client session alive.
func (s *Session) failBackend(dest router.Destination, cause error) error {
	log := logging.FromContext(s.ctx)
	log.Warn("backend disconnected", "destination", dest.String(), "in_transaction", s.inTransaction, "error", cause)

	if dest == router.Primary {
		s.proxy.poolManager.ReportBackendFailure(s.proxy.poolManager.RWPool, cause)
		s.discardRW()
	} else {
		pool := s.backendROPool
		s.proxy.poolManager.DiscardRO(s.backendROConn, pool)
		s.proxy.poolManager.ReportBackendFailure(pool, cause)
		s.backendROConn = nil
		s.backendROPool = nil
	}
	metrics.IncErrors("backend_disconnect")

	if s.inTransaction {
		s.sendErrorToClient("FATAL", "08006", fmt.Sprintf("backend disconnected during transaction: %v", cause))
		return cause // Run closes the client connection; Cleanup has nothing pooled
	}

	s.sendErrorToClient("ERROR", "08006", fmt.Sprintf("backend connection lost: %v", cause))
	s.sendReadyForQuery()
	return nil // session survives
}

func buildMessage(msgType byte, lengthBytes, body []byte) []byte {
	msg := make([]byte, 1+4+len(body))
	msg[0] = msgType
	copy(msg[1:5], lengthBytes)
	copy(msg[5:], body)
	return msg
}

// ensureRW returns the session's pinned primary connection, acquiring one
// from the pool on first use (including the Init handshake).
func (s *Session) ensureRW() (net.Conn, error) {
	if s.backendRWConn == nil {
		conn, err := s.proxy.poolManager.GetRW(s.ctx)
		if err != nil {
			return nil, err
		}
		s.backendRWConn = conn
	}
	return s.backendRWConn, nil
}

func (s *Session) getBackendConn(dest router.Destination) (net.Conn, error) {
	if dest == router.Primary {
		return s.ensureRW()
	}
	if s.backendROConn == nil {
		conn, pool, err := s.proxy.poolManager.GetRO(s.ctx)
		if err != nil {
			return nil, err
		}
		s.backendROConn = conn
		s.backendROPool = pool
	}
	return s.backendROConn, nil
}

func (s *Session) backendPoolAddress(dest router.Destination) string {
	if dest == router.Primary {
		return s.proxy.poolManager.RWPool.Address()
	}
	if s.backendROPool != nil {
		return s.backendROPool.Address()
	}
	return ""
}

// returnRW hands the pinned primary connection back to the pool at a clean
// protocol boundary.
func (s *Session) returnRW() {
	if s.backendRWConn != nil {
		s.proxy.poolManager.PutRW(s.backendRWConn)
		s.backendRWConn = nil
	}
}

// returnRO hands the pinned read connection back to its pool at a clean
// protocol boundary.
func (s *Session) returnRO() {
	if s.backendROConn != nil {
		s.proxy.poolManager.PutRO(s.backendROConn, s.backendROPool)
		s.backendROConn = nil
		s.backendROPool = nil
	}
}

// discardRW closes the session's primary connection without returning it.
func (s *Session) discardRW() {
	if s.backendRWConn != nil {
		s.proxy.poolManager.DiscardRW(s.backendRWConn)
		s.backendRWConn = nil
	}
}

// discardRO closes the session's read connection without returning it.
func (s *Session) discardRO() {
	if s.backendROConn != nil {
		s.proxy.poolManager.DiscardRO(s.backendROConn, s.backendROPool)
		s.backendROConn = nil
		s.backendROPool = nil
	}
}

// releaseAtBoundary returns both cached connections when the session is idle
// (no transaction, no active variables). While pinned, the primary connection
// is retained; any stray read connection is returned.
func (s *Session) releaseAtBoundary() {
	if s.inTransaction || s.sessionPinned {
		s.returnRO()
		return
	}
	s.returnRW()
	s.returnRO()
}

// applyQueryState updates the session pinning state from a completed query.
func (s *Session) applyQueryState(st router.QueryState) {
	if st.TxnStart {
		s.inTransaction = true
	}
	if st.TxnEnd {
		s.inTransaction = false
	}
	switch st.Var {
	case router.VarSet:
		s.sessionPinned = true
	case router.VarReset:
		s.sessionPinned = false
	case router.VarSetLocal:
		// Scoped to the transaction; the inTransaction pin covers it and
		// the transaction-end transition releases the connection.
	}
}

func (s *Session) extractQueryFromParse(msgBody []byte) string {
	var i int
	for i = 0; i < len(msgBody); i++ {
		if msgBody[i] == 0 {
			break
		}
	}
	i++

	if i >= len(msgBody) {
		return ""
	}

	var j int
	for j = i; j < len(msgBody); j++ {
		if msgBody[j] == 0 {
			break
		}
	}

	return string(msgBody[i:j])
}

// proxyResponse relays a full backend response stream to the client until
// ReadyForQuery. It returns the number of messages forwarded (used to decide
// whether a failed stream is still safely retryable) and the first error.
func (s *Session) proxyResponse(backendConn net.Conn) (int, error) {
	headerBuf := make([]byte, 5)
	forwarded := 0
	for {
		if _, err := io.ReadFull(backendConn, headerBuf[:1]); err != nil {
			return forwarded, err
		}
		msgType := headerBuf[0]

		if _, err := io.ReadFull(backendConn, headerBuf[1:5]); err != nil {
			return forwarded, err
		}
		length := int32(binary.BigEndian.Uint32(headerBuf[1:5]))
		if length < 4 || length > config.MaxMessageSize {
			return forwarded, fmt.Errorf("invalid backend message length %d", length)
		}

		body := make([]byte, length-4)
		if len(body) > 0 {
			if _, err := io.ReadFull(backendConn, body); err != nil {
				return forwarded, err
			}
		}

		resp := buildMessage(msgType, headerBuf[1:5], body)
		if err := s.writeClient(resp); err != nil {
			return forwarded, err
		}
		forwarded++

		metrics.BytesTransferred.WithLabelValues("proxy_to_client").Add(float64(len(resp)))

		// Handle Authentication Request
		if msgType == config.Authentification {
			if len(body) >= 4 {
				authType := binary.BigEndian.Uint32(body[:4])
				if authType != 0 {
					if err := s.handleAuthResponse(backendConn); err != nil {
						return forwarded, err
					}
					continue
				}
			}
		}

		// COPY TO STDOUT: backend sends CopyOutResponse, then streams CopyData
		if msgType == config.CopyOutResponse {
			if err := s.proxyCopyToClient(backendConn); err != nil {
				return forwarded, err
			}
			// After CopyDone, backend sends CommandComplete + ReadyForQuery
			// which will be caught by the next iteration
			continue
		}

		// COPY FROM STDIN: backend sends CopyInResponse, then waits for client data
		if msgType == config.CopyInResponse {
			// Return control to Run() — client will send CopyData/CopyDone/CopyFail
			// which are handled by the CopyData/CopyDone/CopyFail case in Run()
			return forwarded, nil
		}

		if msgType == config.ReadyForQuery {
			return forwarded, nil
		}
	}
}

func (s *Session) handleAuthResponse(backendConn net.Conn) error {
	headerBuf := make([]byte, 5)
	if _, err := io.ReadFull(s.clientConn, headerBuf[:1]); err != nil {
		return err
	}
	msgType := headerBuf[0]

	if _, err := io.ReadFull(s.clientConn, headerBuf[1:5]); err != nil {
		return err
	}
	length := int32(binary.BigEndian.Uint32(headerBuf[1:5]))

	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(s.clientConn, body); err != nil {
			return err
		}
	}

	msg := buildMessage(msgType, headerBuf[1:5], body)
	if _, err := backendConn.Write(msg); err != nil {
		return err
	}

	return nil
}

// Cleanup runs when the client session ends. Any backend connection still
// held is necessarily outside a safe return boundary (or the session died
// mid-cycle), so it is discarded/closed rather than pooled. This is the
// defense-in-depth guarantee that an unfinished protocol cycle can never be
// reused by another session.
func (s *Session) Cleanup() {
	s.cancel()
	s.discardRW()
	s.discardRO()
}

func HandleHandshake(clientConn net.Conn, tlsConfig *tls.Config) ([]byte, error) {
	buf := make([]byte, 8)
	if _, err := io.ReadFull(clientConn, buf[:4]); err != nil {
		return nil, fmt.Errorf("failed to read packet length: %w", err)
	}
	length := int32(binary.BigEndian.Uint32(buf[:4]))
	if length < 8 {
		return nil, fmt.Errorf("packet too short: %d", length)
	}
	if length > config.MaxMessageSize {
		return nil, fmt.Errorf("startup message too large: %d", length)
	}
	if _, err := io.ReadFull(clientConn, buf[4:8]); err != nil {
		return nil, fmt.Errorf("failed to read protocol code: %w", err)
	}
	code := int32(binary.BigEndian.Uint32(buf[4:8]))
	if code == SSLRequestCode {
		if tlsConfig != nil {
			if _, err := clientConn.Write([]byte("S")); err != nil {
				return nil, fmt.Errorf("failed to write SSL accept: %w", err)
			}
			tlsConn := tls.Server(clientConn, tlsConfig)
			if err := tlsConn.Handshake(); err != nil {
				return nil, fmt.Errorf("TLS handshake failed: %w", err)
			}
			return HandleHandshake(tlsConn, nil)
		}
		if _, err := clientConn.Write([]byte("N")); err != nil {
			return nil, fmt.Errorf("failed to write SSL response: %w", err)
		}
		return HandleHandshake(clientConn, tlsConfig)
	}

	rest := make([]byte, length-8)
	if _, err := io.ReadFull(clientConn, rest); err != nil {
		return nil, fmt.Errorf("failed to read rest of StartupMessage: %w", err)
	}

	startupMsg := append(buf[:8], rest...)
	return startupMsg, nil
}
