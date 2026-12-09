// Package testpg provides a minimal, protocol-faithful mock PostgreSQL
// backend used by PgGate's integration tests and the reproducible load
// harness. It implements just enough of the PostgreSQL wire protocol v3.0
// (handshake/auth, simple query 'Q', and the extended query flow) to drive
// the proxy and to attribute every query to the backend that actually
// received it.
//
// The mock is intentionally strict about protocol framing: it records
// protocol violations and per-connection query sequences so tests can
// verify transaction pinning and connection reuse invariants.
package testpg

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Query kinds used for routing attribution.
const (
	KindBegin    = "begin"
	KindCommit   = "commit"
	KindRollback = "rollback"
	KindWrite    = "write"
	KindRead     = "read"
	KindSet      = "set"
	KindReset    = "reset"
	KindOther    = "other"
)

// Stats is the aggregated traffic seen by one mock backend.
type Stats struct {
	Name            string `json:"name"`
	Addr            string `json:"addr"`
	Begin           int64  `json:"begin"`
	Commit          int64  `json:"commit"`
	Rollback        int64  `json:"rollback"`
	Write           int64  `json:"write"`
	Read            int64  `json:"read"`
	Set             int64  `json:"set"`
	Reset           int64  `json:"reset"`
	Other           int64  `json:"other"`
	Total           int64  `json:"total"`
	AcceptedConns   int64  `json:"accepted_conns"`
	ActiveConns     int64  `json:"active_conns"`
	ProtocolErrors  int64  `json:"protocol_errors"`
	LastQueryAtUnix int64  `json:"last_query_at_unix_nano"`
	Down            bool   `json:"down"`
}

// Server is a mock PostgreSQL backend.
type Server struct {
	name string
	addr string

	lnMu sync.Mutex
	ln   net.Listener
	down atomic.Bool

	acceptWG sync.WaitGroup

	connMu sync.Mutex
	conns  map[uint64]net.Conn
	nextID uint64
	seq    map[uint64][]string // connID -> query kinds in order
	seqMu  sync.Mutex

	beginCount    atomic.Int64
	commitCount   atomic.Int64
	rollbackCount atomic.Int64
	writeCount    atomic.Int64
	readCount     atomic.Int64
	setCount      atomic.Int64
	resetCount    atomic.Int64
	otherCount    atomic.Int64
	totalCount    atomic.Int64
	accepted      atomic.Int64
	active        atomic.Int64
	protoErrors   atomic.Int64
	lastQueryNS   atomic.Int64

	// QueryDelay adds artificial latency to every query response, useful for
	// latency/queueing tests.
	QueryDelay time.Duration
}

// New starts a mock server listening on addr (use "127.0.0.1:0" for a random
// port). The returned server is immediately serving.
func New(name, addr string) (*Server, error) {
	s := &Server{
		name:  name,
		addr:  addr,
		conns: make(map[uint64]net.Conn),
		seq:   make(map[uint64][]string),
	}
	if err := s.listen(); err != nil {
		return nil, err
	}
	s.acceptWG.Add(1)
	go s.acceptLoop()
	return s, nil
}

func (s *Server) listen() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.lnMu.Lock()
	s.ln = ln
	s.addr = ln.Addr().String()
	s.lnMu.Unlock()
	s.down.Store(false)
	return nil
}

// Addr returns the actual listening address.
func (s *Server) Addr() string {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

// Name returns the logical backend name.
func (s *Server) Name() string { return s.name }

// IsDown reports whether the mock is in crashed state (port closed).
func (s *Server) IsDown() bool { return s.down.Load() }

// Kill simulates a backend crash: the listening socket is closed and every
// established connection is torn down. The Stats/sequence state is retained.
func (s *Server) Kill() {
	s.down.Store(true)
	s.lnMu.Lock()
	if s.ln != nil {
		_ = s.ln.Close()
		s.ln = nil
	}
	s.lnMu.Unlock()

	s.connMu.Lock()
	for id, c := range s.conns {
		_ = c.Close()
		delete(s.conns, id)
	}
	s.connMu.Unlock()
}

// Revive brings the mock back on the same address (best effort; on Windows
// the port may briefly be unavailable after Kill). It retries for up to 5s.
func (s *Server) Revive() error {
	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if err := s.listen(); err == nil {
			s.acceptWG.Add(1)
			go s.acceptLoop()
			return nil
		} else {
			lastErr = err
			time.Sleep(50 * time.Millisecond)
		}
	}
	return fmt.Errorf("revive %s on %s: %w", s.name, s.addr, lastErr)
}

// Close permanently stops the server.
func (s *Server) Close() {
	s.Kill()
}

// Stats returns a point-in-time snapshot of counters.
func (s *Server) Stats() Stats {
	return Stats{
		Name:            s.name,
		Addr:            s.Addr(),
		Begin:           s.beginCount.Load(),
		Commit:          s.commitCount.Load(),
		Rollback:        s.rollbackCount.Load(),
		Write:           s.writeCount.Load(),
		Read:            s.readCount.Load(),
		Set:             s.setCount.Load(),
		Reset:           s.resetCount.Load(),
		Other:           s.otherCount.Load(),
		Total:           s.totalCount.Load(),
		AcceptedConns:   s.accepted.Load(),
		ActiveConns:     s.active.Load(),
		ProtocolErrors:  s.protoErrors.Load(),
		LastQueryAtUnix: s.lastQueryNS.Load(),
		Down:            s.down.Load(),
	}
}

// ConnectionSequences returns the ordered query kinds observed on each
// backend connection ID. Useful for asserting transaction pinning.
func (s *Server) ConnectionSequences() map[uint64][]string {
	s.seqMu.Lock()
	defer s.seqMu.Unlock()
	out := make(map[uint64][]string, len(s.seq))
	for id, seq := range s.seq {
		cp := make([]string, len(seq))
		copy(cp, seq)
		out[id] = cp
	}
	return out
}

func (s *Server) noteQuery(connID uint64, kind string) {
	s.totalCount.Add(1)
	s.lastQueryNS.Store(time.Now().UnixNano())
	switch kind {
	case KindBegin:
		s.beginCount.Add(1)
	case KindCommit:
		s.commitCount.Add(1)
	case KindRollback:
		s.rollbackCount.Add(1)
	case KindWrite:
		s.writeCount.Add(1)
	case KindRead:
		s.readCount.Add(1)
	case KindSet:
		s.setCount.Add(1)
	case KindReset:
		s.resetCount.Add(1)
	default:
		s.otherCount.Add(1)
	}
	s.seqMu.Lock()
	s.seq[connID] = append(s.seq[connID], kind)
	s.seqMu.Unlock()
}

func (s *Server) acceptLoop() {
	defer s.acceptWG.Done()
	for {
		s.lnMu.Lock()
		ln := s.ln
		s.lnMu.Unlock()
		if ln == nil {
			return
		}
		c, err := ln.Accept()
		if err != nil {
			return
		}
		s.accepted.Add(1)
		s.active.Add(1)
		s.connMu.Lock()
		s.nextID++
		id := s.nextID
		s.conns[id] = c
		s.connMu.Unlock()
		go s.handleConn(id, c)
	}
}

func (s *Server) removeConn(id uint64, c net.Conn) {
	s.active.Add(-1)
	s.connMu.Lock()
	if cur, ok := s.conns[id]; ok && cur == c {
		delete(s.conns, id)
	}
	s.connMu.Unlock()
	_ = c.Close()
}

func (s *Server) handleConn(id uint64, c net.Conn) {
	defer s.removeConn(id, c)

	// A buffered reader lets us distinguish a PostgreSQL StartupMessage
	// (whose length high byte is 0x00) from a frontend message (whose first
	// byte is a type tag such as 'Q'/'P'). The proxy's pooled replica
	// connections may speak queries directly without a fresh startup, and a
	// reused primary connection may carry another StartupMessage; the mock
	// accepts all of these so it faithfully exercises the proxy's pooling.
	br := bufio.NewReader(c)

	// Per-connection transaction state drives the ReadyForQuery status byte.
	inTxn := false
	lastQuery := ""

	hdr := make([]byte, 5)
	for {
		first, err := br.ReadByte()
		if err != nil {
			return
		}
		if first == 0 {
			// StartupMessage (or a re-handshake on a pooled conn): the first
			// byte was the high byte of the 4-byte length. Consume the rest
			// of the length + the 4-byte protocol code.
			head := make([]byte, 7)
			if _, err := io.ReadFull(br, head); err != nil {
				return
			}
			length := int(binary.BigEndian.Uint32(append([]byte{0}, head[0:3]...)))
			code := binary.BigEndian.Uint32(head[3:7])
			if err := s.serveStartup(br, c, length, code); err != nil {
				return
			}
			inTxn = false
			continue
		}

		msgType := first
		hdr[0] = msgType
		if _, err := io.ReadFull(br, hdr[1:5]); err != nil {
			return
		}
		length := int(binary.BigEndian.Uint32(hdr[1:5]))
		if length < 4 || length > 64*1024*1024 {
			s.protoErrors.Add(1)
			return
		}
		body := make([]byte, length-4)
		if len(body) > 0 {
			if _, err := io.ReadFull(br, body); err != nil {
				return
			}
		}

		switch msgType {
		case 'Q': // Simple Query
			query := cstring(body)
			kind := Classify(query)
			s.noteQuery(id, kind)
			if s.QueryDelay > 0 {
				time.Sleep(s.QueryDelay)
			}
			switch kind {
			case KindBegin:
				inTxn = true
				if err := sendMessage(c, 'C', []byte("BEGIN\x00")); err != nil {
					return
				}
			case KindCommit:
				inTxn = false
				if err := sendMessage(c, 'C', []byte("COMMIT\x00")); err != nil {
					return
				}
			case KindRollback:
				inTxn = false
				if err := sendMessage(c, 'C', []byte("ROLLBACK\x00")); err != nil {
					return
				}
			case KindWrite:
				tag := commandTag(query, "INSERT 0 1")
				if err := sendMessage(c, 'C', append([]byte(tag), 0)); err != nil {
					return
				}
			case KindSet:
				if err := sendMessage(c, 'C', []byte("SET\x00")); err != nil {
					return
				}
			case KindReset:
				if err := sendMessage(c, 'C', []byte("RESET\x00")); err != nil {
					return
				}
			case KindRead:
				if err := s.sendSelectResult(c, query); err != nil {
					return
				}
			default:
				if err := sendMessage(c, 'C', []byte("OK\x00")); err != nil {
					return
				}
			}
			status := byte('I')
			if inTxn {
				status = 'T'
			}
			if err := sendReady(c, status); err != nil {
				return
			}

		case 'P': // Parse (extended)
			lastQuery = extractParseQuery(body)
			kind := Classify(lastQuery)
			s.noteQuery(id, kind)
			if err := sendMessage(c, '1', nil); err != nil { // ParseComplete
				return
			}

		case 'B': // Bind
			if err := sendMessage(c, '2', nil); err != nil { // BindComplete
				return
			}

		case 'D': // Describe
			// Always describe a single integer column.
			if err := sendRowDescription(c); err != nil {
				return
			}

		case 'E': // Execute
			kind := Classify(lastQuery)
			if s.QueryDelay > 0 {
				time.Sleep(s.QueryDelay)
			}
			if kind == KindRead {
				if err := s.sendSelectResult(c, lastQuery); err != nil {
					return
				}
			} else {
				tag := "INSERT 0 1"
				if kind == KindCommit {
					inTxn = false
					tag = "COMMIT"
				} else if kind == KindBegin {
					inTxn = true
					tag = "BEGIN"
				}
				if err := sendMessage(c, 'C', append([]byte(tag), 0)); err != nil {
					return
				}
			}

		case 'S': // Sync
			status := byte('I')
			if inTxn {
				status = 'T'
			}
			if err := sendReady(c, status); err != nil {
				return
			}

		case 'H': // Flush — flush pending output; no ReadyForQuery.
			// Responses for the preceding Parse/Bind/Execute were already
			// emitted inline above; nothing more to send.

		case 'C': // Close
			if err := sendMessage(c, '3', nil); err != nil { // CloseComplete
				return
			}

		case 'X': // Terminate
			return

		default:
			// Unknown frontend message: ignore rather than desync.
		}
	}
}

// serveStartup completes the PostgreSQL startup/authentication exchange for
// a StartupMessage whose 8-byte length+code header has already been consumed.
func (s *Server) serveStartup(r io.Reader, c net.Conn, length int, code uint32) error {
	if length < 8 || length > 64*1024*1024 {
		return fmt.Errorf("bad startup length %d", length)
	}
	if code == 80877103 { // SSLRequest — the harness never uses TLS to mocks
		if _, err := c.Write([]byte{'N'}); err != nil {
			return err
		}
		return nil
	}
	rest := make([]byte, length-8)
	if len(rest) > 0 {
		if _, err := io.ReadFull(r, rest); err != nil {
			return err
		}
	}

	// AuthenticationOk: R, length 8, auth type 0 (trust).
	if err := sendMessage(c, 'R', []byte{0, 0, 0, 0}); err != nil {
		return err
	}
	// ParameterStatus (helps protocol clients).
	for _, kv := range [][2]string{{"server_version", "16.0 (mock)"}, {"client_encoding", "UTF8"}, {"integer_datetimes", "on"}} {
		body := append(append([]byte(kv[0]), 0), []byte(kv[1])...)
		body = append(body, 0)
		if err := sendMessage(c, 'S', body); err != nil {
			return err
		}
	}
	// BackendKeyData: pid + key.
	keyBody := make([]byte, 8)
	binary.BigEndian.PutUint32(keyBody[0:4], uint32(time.Now().UnixNano()&0x7fffffff))
	binary.BigEndian.PutUint32(keyBody[4:8], 42)
	if err := sendMessage(c, 'K', keyBody); err != nil {
		return err
	}
	return sendReady(c, 'I')
}

func (s *Server) sendSelectResult(c net.Conn, query string) error {
	// RowDescription: one column "col" of type int4 (OID 23).
	if err := sendRowDescription(c); err != nil {
		return err
	}
	// DataRow with a deterministic value derived from the query text so the
	// client can verify results without a real database.
	val := fmt.Sprintf("%d", len(query))
	rowBody := make([]byte, 2+4+len(val))
	binary.BigEndian.PutUint16(rowBody[0:2], 1)
	binary.BigEndian.PutUint32(rowBody[2:6], uint32(len(val)))
	copy(rowBody[6:], val)
	if err := sendMessage(c, 'D', rowBody); err != nil {
		return err
	}
	return sendMessage(c, 'C', []byte("SELECT 1\x00"))
}

func sendRowDescription(c net.Conn) error {
	// field count = 1
	body := make([]byte, 0, 32)
	body = binary.BigEndian.AppendUint16(body, 1)
	body = append(body, "col"...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint32(body, 0)          // table OID
	body = binary.BigEndian.AppendUint16(body, 0)          // column attribute
	body = binary.BigEndian.AppendUint32(body, 23)         // int4 OID
	body = binary.BigEndian.AppendUint16(body, 4)          // size
	body = binary.BigEndian.AppendUint32(body, 0xFFFFFFFF) // typmod = -1
	body = binary.BigEndian.AppendUint16(body, 0)          // text format
	return sendMessage(c, 'T', body)
}

func sendReady(c net.Conn, status byte) error {
	return sendMessage(c, 'Z', []byte{status})
}

func sendMessage(c net.Conn, msgType byte, body []byte) error {
	msg := make([]byte, 5+len(body))
	msg[0] = msgType
	binary.BigEndian.PutUint32(msg[1:5], uint32(4+len(body)))
	copy(msg[5:], body)
	_, err := c.Write(msg)
	return err
}

func cstring(b []byte) string {
	for i, x := range b {
		if x == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}

func extractParseQuery(body []byte) string {
	// Parse body: query\0 + int16 num param type OIDs + ...
	return cstring(body)
}

// Classify maps a SQL statement to a mock query kind using lightweight
// keyword rules (the real proxy uses pg_query; the mock only needs stable
// attribution for the workloads the harness generates).
func Classify(query string) string {
	q := trimUpper(query)
	// Strip leading comments/whitespace minimally.
	switch {
	case hasPrefix(q, "BEGIN"), hasPrefix(q, "START TRANSACTION"):
		return KindBegin
	case hasPrefix(q, "COMMIT"), hasPrefix(q, "END"):
		return KindCommit
	case hasPrefix(q, "ROLLBACK"), hasPrefix(q, "ABORT"):
		return KindRollback
	case hasPrefix(q, "SET "), q == "SET", hasPrefix(q, "SET\t"), hasPrefix(q, "SET\n"):
		return KindSet
	case hasPrefix(q, "RESET"):
		return KindReset
	case hasPrefix(q, "SELECT"), hasPrefix(q, "SHOW"), hasPrefix(q, "VALUES"), hasPrefix(q, "WITH"):
		// WITH may contain writes; the harness workload uses plain SELECT.
		return KindRead
	case hasPrefix(q, "INSERT"), hasPrefix(q, "UPDATE"), hasPrefix(q, "DELETE"),
		hasPrefix(q, "CREATE"), hasPrefix(q, "DROP"), hasPrefix(q, "ALTER"),
		hasPrefix(q, "TRUNCATE"), hasPrefix(q, "GRANT"), hasPrefix(q, "REVOKE"),
		hasPrefix(q, "CALL"), hasPrefix(q, "DO"), hasPrefix(q, "COPY"):
		return KindWrite
	default:
		return KindOther
	}
}

func trimUpper(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == ';' {
			if len(out) == 0 || out[len(out)-1] != ' ' {
				out = append(out, ' ')
			}
			continue
		}
		if ch >= 'a' && ch <= 'z' {
			ch -= 32
		}
		out = append(out, ch)
	}
	return string(out)
}

func hasPrefix(s, p string) bool {
	return len(s) >= len(p) && s[:len(p)] == p
}

func commandTag(query, fallback string) string {
	// Very small helper to make tags realistic; not load-bearing.
	return fallback
}
