package pool

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/user/pggate/internal/logging"
	"github.com/user/pggate/internal/metrics"
)

var bufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 8192)
		return &b
	},
}

func GetBuf() *[]byte  { return bufPool.Get().(*[]byte) }
func PutBuf(b *[]byte) { bufPool.Put(b) }

// PooledConn is an idle backend connection together with its last-use time.
type PooledConn struct {
	Conn     net.Conn
	lastUsed time.Time
}

// Pool is a bounded, multiplexing connection pool for one backend endpoint.
//
// Capacity accounting:
//   - `slots` is a counting semaphore (channel of capacity maxSize). Every
//     live connection owns one token, acquired before dialing and released
//     only when the connection is permanently closed. This makes maxSize a
//     hard limit even under concurrent checkouts.
//   - `idle` holds clean, protocol-boundary connections available for reuse.
//   - `activeCount` is the number of connections currently checked out by a
//     session (the Prometheus "active" gauge).
//
// A connection is returned via Put only after the session has drained the
// backend protocol cycle to ReadyForQuery. Dirty connections (error,
// mid-cycle teardown) must be removed with Discard so they can never be
// handed to another session.
type Pool struct {
	address         string
	role            string // "primary" or "replica"
	idle            chan *PooledConn
	slots           chan struct{}
	maxSize         int
	idleTimeout     time.Duration
	cleanupInterval time.Duration
	acquireTimeout  time.Duration
	healthTimeout   time.Duration
	activeCount     atomic.Int64
	tlsConfig       *tls.Config

	mu     sync.Mutex
	closed bool
	done   chan struct{}

	// Circuit breaker / health state.
	healthy       atomic.Bool
	failures      atomic.Int64
	failThreshold int64
}

type PoolConfig struct {
	Address         string
	Role            string
	MaxSize         int
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
	AcquireTimeout  time.Duration
	HealthTimeout   time.Duration
	TLSConfig       *tls.Config
}

func NewPool(cfg PoolConfig) *Pool {
	if cfg.MaxSize <= 0 {
		cfg.MaxSize = 10
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 60 * time.Second
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = 30 * time.Second
	}
	if cfg.AcquireTimeout <= 0 {
		cfg.AcquireTimeout = 5 * time.Second
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = 1 * time.Second
	}

	p := &Pool{
		address:         cfg.Address,
		role:            cfg.Role,
		maxSize:         cfg.MaxSize,
		idleTimeout:     cfg.IdleTimeout,
		cleanupInterval: cfg.CleanupInterval,
		acquireTimeout:  cfg.AcquireTimeout,
		healthTimeout:   cfg.HealthTimeout,
		idle:            make(chan *PooledConn, cfg.MaxSize),
		slots:           make(chan struct{}, cfg.MaxSize),
		done:            make(chan struct{}),
		tlsConfig:       cfg.TLSConfig,
		failThreshold:   3,
	}
	p.healthy.Store(true)
	// Publish the initial health series so scrapers always see the backend.
	metrics.SetBackendHealth(p.role, p.address, true)

	// Pre-warm half the pool. Failures are non-fatal: Get dials on demand.
	for i := 0; i < cfg.MaxSize/2; i++ {
		select {
		case p.slots <- struct{}{}:
		default:
			break
		}
		conn, err := p.createConn()
		if err != nil {
			p.releaseSlot()
			logging.L().Warn("pool pre-warm failed", "address", cfg.Address, "error", err)
			break
		}
		p.idle <- &PooledConn{Conn: conn, lastUsed: time.Now()}
	}

	p.updateMetrics()
	go p.cleanupIdleConnections()

	return p
}

func (p *Pool) Address() string { return p.address }
func (p *Pool) Role() string    { return p.role }
func (p *Pool) Healthy() bool   { return p.healthy.Load() }

// SetHealthy updates the routable flag and the metrics gauge. On every
// transition it drains idle connections: when a backend goes down its idle
// sockets are dead/steerable-away, and when it comes back the old idle
// connections may predate the outage. Checked-out connections are owned by
// sessions and handled via Put/Discard.
func (p *Pool) SetHealthy(h bool) {
	was := p.healthy.Swap(h)
	metrics.SetBackendHealth(p.role, p.address, h)
	if h {
		p.failures.Store(0)
	}
	if was != h {
		logging.L().Info("backend health changed", "address", p.address, "healthy", h)
		p.drainIdleConns()
	}
}

// RecordFailure increments the consecutive-failure counter and trips the
// pool unhealthy after failThreshold failures.
func (p *Pool) RecordFailure() {
	count := p.failures.Add(1)
	if count >= p.failThreshold {
		p.SetHealthy(false)
	}
}

// RecordSuccess clears the failure counter and marks the pool healthy.
func (p *Pool) RecordSuccess() {
	p.failures.Store(0)
	p.SetHealthy(true)
}

func (p *Pool) createConn() (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", p.address, 3*time.Second)
	if err != nil {
		return nil, err
	}
	if p.tlsConfig != nil {
		tlsConn := tls.Client(conn, p.tlsConfig)
		if err := tlsConn.Handshake(); err != nil {
			conn.Close()
			return nil, fmt.Errorf("TLS handshake failed: %w", err)
		}
		return tlsConn, nil
	}
	return conn, nil
}

// Get checks out a connection: prefer a clean idle connection; otherwise
// wait for a returned connection or a free capacity slot and dial.
//
// Dial failures are retried a few times with a short backoff (preserving
// fast failure detection); pool exhaustion waits are event-driven on the
// idle channel instead of polling with fixed sleeps.
func (p *Pool) Get(ctx context.Context) (net.Conn, error) {
	start := time.Now()
	defer func() {
		metrics.PoolGetDuration.WithLabelValues(p.role).Observe(time.Since(start).Seconds())
	}()

	// Fast path: an idle connection is immediately available.
	select {
	case pc := <-p.idle:
		return p.borrow(pc), nil
	default:
	}

	acqCtx, cancel := context.WithTimeout(ctx, p.acquireTimeout)
	defer cancel()

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		select {
		case <-acqCtx.Done():
			return nil, fmt.Errorf("pool %s acquire timed out: %w", p.address, acqCtx.Err())
		case pc := <-p.idle:
			return p.borrow(pc), nil
		case p.slots <- struct{}{}:
			// Acquired a capacity token. A return may have raced us into the
			// idle channel, so prefer it and release the unused token.
			select {
			case pc := <-p.idle:
				p.releaseSlot()
				return p.borrow(pc), nil
			default:
			}

			conn, err := p.createConn()
			if err != nil {
				p.releaseSlot()
				lastErr = err
				p.RecordFailure()
				if attempt < 2 {
					select {
					case <-acqCtx.Done():
						return nil, fmt.Errorf("pool %s acquire timed out: %w", p.address, acqCtx.Err())
					case <-time.After(100 * time.Millisecond):
					}
				}
				continue
			}
			p.RecordSuccess()
			p.activeCount.Add(1)
			p.updateMetrics()
			return conn, nil
		}
	}
	return nil, fmt.Errorf("failed to get connection after retries: %w", lastErr)
}

func (p *Pool) borrow(pc *PooledConn) net.Conn {
	pc.lastUsed = time.Now()
	p.activeCount.Add(1)
	p.updateMetrics()
	p.RecordSuccess()
	return pc.Conn
}

// Put returns a clean, protocol-boundary-complete connection to the idle
// pool. The caller MUST only call Put after the backend cycle reached
// ReadyForQuery (or an equivalent clean boundary).
func (p *Pool) Put(conn net.Conn) {
	if conn == nil {
		return
	}
	p.activeCount.Add(-1)
	_ = conn.SetDeadline(time.Time{})

	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		_ = conn.Close()
		p.releaseSlot()
		p.updateMetrics()
		return
	}

	pc := &PooledConn{Conn: conn, lastUsed: time.Now()}
	select {
	case p.idle <- pc:
		p.updateMetrics()
	default:
		// Idle channel full: accounting says this cannot happen while
		// maxSize is respected, but never block the returning session.
		_ = conn.Close()
		p.releaseSlot()
		p.updateMetrics()
	}
}

// Discard permanently closes a checked-out connection that is dirty (a
// protocol error, a failed stream, or session teardown mid-cycle) and frees
// its capacity slot. It must never be returned to the idle pool.
func (p *Pool) Discard(conn net.Conn) {
	if conn == nil {
		return
	}
	p.activeCount.Add(-1)
	_ = conn.SetDeadline(time.Time{})
	_ = conn.Close()
	p.releaseSlot()
	p.updateMetrics()
}

// DiscardIdle closes and removes all currently idle connections and frees
// their slots. Checked-out connections are untouched.
func (p *Pool) drainIdleConns() {
	for {
		select {
		case pc := <-p.idle:
			_ = pc.Conn.Close()
			p.releaseSlot()
		default:
			p.updateMetrics()
			return
		}
	}
}

func (p *Pool) releaseSlot() {
	select {
	case <-p.slots:
	default:
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.done)
	p.mu.Unlock()

	// Drain and close all idle connections.
	for {
		select {
		case pc := <-p.idle:
			_ = pc.Conn.Close()
			p.releaseSlot()
		default:
			return
		}
	}
}

func (p *Pool) cleanupIdleConnections() {
	ticker := time.NewTicker(p.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			n := len(p.idle)
			for i := 0; i < n; i++ {
				select {
				case pc := <-p.idle:
					if time.Since(pc.lastUsed) > p.idleTimeout {
						_ = pc.Conn.Close()
						p.releaseSlot()
					} else {
						select {
						case p.idle <- pc:
						default:
							// Channel unexpectedly full; drop the connection.
							_ = pc.Conn.Close()
							p.releaseSlot()
						}
					}
				default:
					goto done
				}
			}
		done:
			p.updateMetrics()
		}
	}
}

func (p *Pool) updateMetrics() {
	idle := float64(len(p.idle))
	active := float64(p.activeCount.Load())
	metrics.PoolIdleConnections.WithLabelValues(p.role, p.address).Set(idle)
	metrics.PoolActiveConnections.WithLabelValues(p.role, p.address).Set(active)
}

// CheckHealth performs a fast TCP reachability probe and updates the health
// flag. A TCP connect success means the backend listener is accepting; the
// request-driven failure path plus the protocol-aware session handling cover
// deeper failures.
func (p *Pool) CheckHealth(ctx context.Context) bool {
	dialTimeout := p.healthTimeout
	if dialTimeout <= 0 {
		dialTimeout = time.Second
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", p.address)
	if err != nil {
		p.SetHealthy(false)
		return false
	}
	_ = conn.Close()
	p.SetHealthy(true)
	return true
}

// IdleCount returns the number of idle connections in the pool.
func (p *Pool) IdleCount() int {
	return len(p.idle)
}

// ActiveCount returns the number of active (checked-out) connections.
func (p *Pool) ActiveCount() int64 {
	return p.activeCount.Load()
}

// IsClosed reports whether the pool has been closed.
func (p *Pool) IsClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}
