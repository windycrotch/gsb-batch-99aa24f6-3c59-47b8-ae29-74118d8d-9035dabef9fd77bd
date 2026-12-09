package pool

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/user/pggate/internal/logging"
	"github.com/user/pggate/internal/metrics"
)

type PoolManager struct {
	RWPool        *Pool
	ROPool        []*Pool
	nextRO        int
	mu            sync.Mutex
	done          chan struct{}
	maxReplicaLag int64

	healthInterval time.Duration
	healthTimeout  time.Duration
}

type PoolManagerConfig struct {
	PrimaryAddr     string
	ReplicaAddrs    []string
	PrimarySize     int
	ReplicaSize     int
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
	AcquireTimeout  time.Duration
	HealthInterval  time.Duration
	HealthTimeout   time.Duration
	TLSConfig       *tls.Config
	MaxReplicaLag   int64 // seconds; 0 disables lag detection
}

func NewPoolManager(cfg PoolManagerConfig) *PoolManager {
	if cfg.HealthInterval <= 0 {
		cfg.HealthInterval = time.Second
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = time.Second
	}
	if cfg.AcquireTimeout <= 0 {
		cfg.AcquireTimeout = 5 * time.Second
	}

	pm := &PoolManager{
		maxReplicaLag:  cfg.MaxReplicaLag,
		healthInterval: cfg.HealthInterval,
		healthTimeout:  cfg.HealthTimeout,
		done:           make(chan struct{}),
		RWPool: NewPool(PoolConfig{
			Address:         cfg.PrimaryAddr,
			Role:            "primary",
			MaxSize:         cfg.PrimarySize,
			IdleTimeout:     cfg.IdleTimeout,
			CleanupInterval: cfg.CleanupInterval,
			AcquireTimeout:  cfg.AcquireTimeout,
			HealthTimeout:   cfg.HealthTimeout,
			TLSConfig:       cfg.TLSConfig,
		}),
	}

	for _, addr := range cfg.ReplicaAddrs {
		pm.ROPool = append(pm.ROPool, NewPool(PoolConfig{
			Address:         addr,
			Role:            "replica",
			MaxSize:         cfg.ReplicaSize,
			IdleTimeout:     cfg.IdleTimeout,
			CleanupInterval: cfg.CleanupInterval,
			AcquireTimeout:  cfg.AcquireTimeout,
			HealthTimeout:   cfg.HealthTimeout,
			TLSConfig:       cfg.TLSConfig,
		}))
	}

	go pm.healthCheckLoop()

	return pm
}

func (pm *PoolManager) GetRW(ctx context.Context) (net.Conn, error) {
	return pm.RWPool.Get(ctx)
}

func (pm *PoolManager) PutRW(conn net.Conn) {
	pm.RWPool.Put(conn)
}

// DiscardRW removes a dirty primary connection instead of returning it.
func (pm *PoolManager) DiscardRW(conn net.Conn) {
	pm.RWPool.Discard(conn)
}

// GetRO acquires a read connection. It selects candidate replicas under a
// short lock only to build the round-robin order; the potentially blocking
// pool acquisition happens WITHOUT the manager lock so one slow dial cannot
// stall all read routing. Unhealthy replicas are skipped; if every replica
// is unavailable the request transparently falls back to the primary.
func (pm *PoolManager) GetRO(ctx context.Context) (net.Conn, *Pool, error) {
	pm.mu.Lock()
	if len(pm.ROPool) == 0 {
		pm.mu.Unlock()
		conn, err := pm.RWPool.Get(ctx)
		return conn, pm.RWPool, err
	}
	n := len(pm.ROPool)
	// Advance the round-robin cursor by exactly one per acquisition so
	// successive calls start at successive replicas. The candidate order is
	// the rotation beginning at that cursor (unhealthy/failed candidates are
	// skipped within the unlocked loop).
	start := pm.nextRO % n
	pm.nextRO = (pm.nextRO + 1) % n
	order := make([]*Pool, 0, n)
	for i := 0; i < n; i++ {
		order = append(order, pm.ROPool[(start+i)%n])
	}
	pm.mu.Unlock()

	for _, pool := range order {
		if !pool.Healthy() {
			continue
		}
		conn, err := pool.Get(ctx)
		if err != nil {
			pool.RecordFailure()
			logging.L().Warn("replica get failed, trying next", "address", pool.Address(), "error", err)
			continue
		}
		return conn, pool, nil
	}

	// All replicas unhealthy (or their pools failed): fall back to primary.
	logging.L().Warn("all replicas unhealthy, falling back to primary")
	conn, err := pm.RWPool.Get(ctx)
	return conn, pm.RWPool, err
}

func (pm *PoolManager) PutRO(conn net.Conn, pool *Pool) {
	if pool == nil {
		pm.RWPool.Put(conn)
		return
	}
	pool.Put(conn)
}

// DiscardRO removes a dirty read connection from its originating pool. The
// pool may be a replica or the primary (read fallback).
func (pm *PoolManager) DiscardRO(conn net.Conn, pool *Pool) {
	if pool == nil {
		pm.RWPool.Discard(conn)
		return
	}
	pool.Discard(conn)
}

// ReportBackendFailure is invoked by the session when a query/stream on a
// checked-out connection fails at the transport level. Replica failures
// immediately remove that replica from the routable set (the background
// probe restores it when reachable again); primary failures are recorded
// for the circuit breaker.
func (pm *PoolManager) ReportBackendFailure(pool *Pool, err error) {
	if pool == nil {
		return
	}
	if pool.Role() == "replica" {
		logging.L().Warn("replica request failed, marking unhealthy",
			"address", pool.Address(), "error", err)
		pool.SetHealthy(false)
	} else {
		pool.RecordFailure()
	}
}

func (pm *PoolManager) Close() {
	close(pm.done)
	pm.RWPool.Close()
	for _, p := range pm.ROPool {
		p.Close()
	}
}

func (pm *PoolManager) healthCheckLoop() {
	ticker := time.NewTicker(pm.healthInterval)
	defer ticker.Stop()

	// Probe once shortly after startup so health gauges/state converge even
	// before the first tick.
	pm.checkOnce()

	for {
		select {
		case <-pm.done:
			return
		case <-ticker.C:
			pm.checkOnce()
		}
	}
}

// checkOnce probes the primary and all replicas concurrently so a single
// black-holed endpoint cannot delay health convergence for the others.
func (pm *PoolManager) checkOnce() {
	ctx, cancel := context.WithTimeout(context.Background(), pm.healthTimeout+2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		pm.RWPool.CheckHealth(ctx)
	}()

	pm.mu.Lock()
	pools := append([]*Pool(nil), pm.ROPool...)
	pm.mu.Unlock()

	for _, p := range pools {
		wg.Add(1)
		go func(p *Pool) {
			defer wg.Done()
			if !p.CheckHealth(ctx) {
				return
			}
			// If lag detection is enabled, check replica lag.
			if pm.maxReplicaLag > 0 {
				pm.checkReplicaLag(p)
			}
		}(p)
	}
	wg.Wait()
}

func (pm *PoolManager) checkReplicaLag(p *Pool) {
	conn, err := net.DialTimeout("tcp", p.Address(), 3*time.Second)
	if err != nil {
		return // already handled by CheckHealth
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	poolConn, err := p.Get(ctx)
	if err != nil {
		return
	}
	defer p.Put(poolConn)

	lagSeconds, err := QueryReplicaLagBytes(poolConn, 3*time.Second)
	if err != nil {
		logging.L().Debug("replica lag check failed", "address", p.Address(), "error", err)
		return
	}

	if lagSeconds < 0 {
		// Cannot determine lag (not a replica or WAL not received yet)
		return
	}

	if lagSeconds > pm.maxReplicaLag {
		logging.L().Warn("replica lag too high, marking unhealthy",
			"address", p.Address(), "lag_seconds", lagSeconds, "max", pm.maxReplicaLag)
		p.SetHealthy(false)
	} else if !p.Healthy() {
		// Lag recovered
		logging.L().Info("replica lag recovered", "address", p.Address(), "lag_seconds", lagSeconds)
		p.SetHealthy(true)
	}
}

func (pm *PoolManager) ReloadReplicas(addrs []string, replicaSize int, idleTimeout, cleanupInterval time.Duration, tlsCfg *tls.Config) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	existing := make(map[string]*Pool)
	for _, p := range pm.ROPool {
		existing[p.Address()] = p
	}

	newPools := make([]*Pool, 0, len(addrs))
	for _, addr := range addrs {
		if p, ok := existing[addr]; ok {
			newPools = append(newPools, p)
			delete(existing, addr)
		} else {
			newPools = append(newPools, NewPool(PoolConfig{
				Address:         addr,
				Role:            "replica",
				MaxSize:         replicaSize,
				IdleTimeout:     idleTimeout,
				CleanupInterval: cleanupInterval,
				AcquireTimeout:  5 * time.Second,
				HealthTimeout:   pm.healthTimeout,
				TLSConfig:       tlsCfg,
			}))
		}
	}

	// Close removed pools
	for _, p := range existing {
		p.Close()
	}

	pm.ROPool = newPools
	pm.nextRO = 0

	logging.L().Info("replicas reloaded", "count", len(newPools))
}

// HealthStatus returns a summary of pool health for use in health check endpoints.
func (pm *PoolManager) HealthStatus() map[string]bool {
	status := make(map[string]bool)
	status[fmt.Sprintf("primary:%s", pm.RWPool.Address())] = pm.RWPool.Healthy()
	pm.mu.Lock()
	defer pm.mu.Unlock()
	for _, p := range pm.ROPool {
		status[fmt.Sprintf("replica:%s", p.Address())] = p.Healthy()
	}
	return status
}

// BackendStatuses returns the ordered, label-ready health view used by the
// HTTP readiness/backends endpoints.
func (pm *PoolManager) BackendStatuses() []metrics.BackendStatus {
	out := []metrics.BackendStatus{
		{Role: "primary", Address: pm.RWPool.Address(), Healthy: pm.RWPool.Healthy()},
	}
	pm.mu.Lock()
	defer pm.mu.Unlock()
	for _, p := range pm.ROPool {
		out = append(out, metrics.BackendStatus{
			Role: "replica", Address: p.Address(), Healthy: p.Healthy(),
		})
	}
	return out
}
