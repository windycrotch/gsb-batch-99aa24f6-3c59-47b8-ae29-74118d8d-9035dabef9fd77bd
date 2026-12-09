package scheduler

/**
 * scheduler.go - schedule operations on backends and manages them
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"errors"
	"fmt"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats"
	"github.com/yyyar/gobetween/stats/counters"
)

const (
	/* Default drain timeout if not configured */
	DEFAULT_DRAIN_TIMEOUT = 30 * time.Second

	/* Interval of checking draining backends state */
	DRAIN_CHECK_INTERVAL = 100 * time.Millisecond

	/* Grace period to wait for stats to settle after force-closing
	 * backend connections, before removing the backend anyway */
	FORCE_CLOSE_GRACE = 5 * time.Second
)

/**
 * Backend Operation action
 */
type OpAction int

/**
 * Constants for backend operation
 */
const (
	IncrementConnection OpAction = iota
	DecrementConnection
	IncrementRefused
	IncrementTx
	IncrementRx
)

/**
 * Operation on backend
 */
type Op struct {
	target core.Target
	op     OpAction
	param  interface{}
}

/**
 * Request to elect backend
 */
type ElectRequest struct {
	Context  core.Context
	Response chan core.Backend
	Err      chan error
}

/**
 * Drain state of a backend that disappeared from discovery
 */
type drainState struct {

	/* When the drain has started */
	since time.Time

	/* Whether connections to this backend were force-closed */
	forceClosed bool

	/* When connections were force-closed */
	forceClosedAt time.Time
}

/**
 * Scheduler
 */
type Scheduler struct {

	/* Balancer impl */
	Balancer core.Balancer

	/* Discovery impl */
	Discovery *discovery.Discovery

	/* Healthcheck impl */
	Healthcheck *healthcheck.Healthcheck

	/* Max time to wait for connections of a removed backend
	 * to finish before force-closing them */
	DrainTimeout time.Duration

	/* Callback to force-close all alive connections to a backend.
	 * Set by the server that owns this scheduler */
	OnBackendForceClose func(core.Target)

	/* ----- backends ------*/

	/* Current cached backends map */
	backends map[core.Target]*core.Backend

	/* Backends that disappeared from discovery and are draining */
	draining map[core.Target]*drainState

	/* Cumulative count of successfully established backend connections */
	totalConnections uint64

	/* Stats */
	StatsHandler *stats.Handler

	/* ----- channels ----- */

	/* Backend operation channel */
	ops chan Op

	/* Stop channel */
	stop chan bool

	/* Closed when scheduler has fully stopped */
	done chan struct{}

	/* Elect backend channel */
	elect chan ElectRequest

	/* Indicates scheduler is stopping and draining remaining connections */
	stopping bool
}

/**
 * Start scheduler
 */
func (this *Scheduler) Start() {

	log := logging.For("scheduler")

	log.Info("Starting scheduler ", this.StatsHandler.Name)

	if this.DrainTimeout <= 0 {
		this.DrainTimeout = DEFAULT_DRAIN_TIMEOUT
	}

	this.ops = make(chan Op)
	this.elect = make(chan ElectRequest)
	this.stop = make(chan bool)
	this.done = make(chan struct{})
	this.backends = make(map[core.Target]*core.Backend)
	this.draining = make(map[core.Target]*drainState)

	this.Discovery.Start()
	this.Healthcheck.Start()

	// backends stats pusher ticker
	backendsPushTicker := time.NewTicker(2 * time.Second)

	// draining backends checker ticker
	drainTicker := time.NewTicker(DRAIN_CHECK_INTERVAL)

	/**
	 * Goroutine updates and manages backends
	 */
	go func() {
		for {
			select {

			/* ----- discovery ----- */

			// handle newly discovered backends
			case backends := <-this.Discovery.Discover():
				this.HandleBackendsUpdate(backends)
				this.Healthcheck.In <- this.Targets()
				this.StatsHandler.BackendsCounter.In <- this.Targets()
				this.StatsHandler.Backends <- this.Backends()
				this.pushConnections()

			/* ------ healthcheck ----- */

			// handle backend healthcheck result
			case checkResult := <-this.Healthcheck.Out:
				this.HandleBackendLiveChange(checkResult.Target, checkResult.Status == healthcheck.Healthy)

			/* ----- stats ----- */

			// push current backends to stats handler
			case <-backendsPushTicker.C:
				this.StatsHandler.Backends <- this.Backends()

			// handle new bandwidth stats of a backend
			case bs := <-this.StatsHandler.BackendsCounter.Out:
				this.HandleBackendStatsChange(bs.Target, &bs)

			/* ----- drain ----- */

			// check draining backends
			case <-drainTicker.C:
				this.HandleDrain()
				if this.stopping && len(this.backends) == 0 {
					backendsPushTicker.Stop()
					drainTicker.Stop()
					metrics.RemoveServer(fmt.Sprintf("%s", this.StatsHandler.Name), this.backends)
					close(this.done)
					return
				}

			/* ----- operations ----- */

			// handle backend operation
			case op := <-this.ops:
				this.HandleOp(op)

			// elect backend
			case electReq := <-this.elect:
				this.HandleBackendElect(electReq)

			/* ----- stop ----- */

			// handle scheduler stop: stop discovery and healthchecks and
			// gracefully drain all remaining backend connections
			case <-this.stop:
				log.Info("Stopping scheduler ", this.StatsHandler.Name)
				this.stopping = true
				this.Discovery.Stop()
				this.Healthcheck.Stop()

				// mark all remaining backends as draining
				now := time.Now()
				for t, b := range this.backends {
					b.Stats.Discovered = false
					b.Stats.Draining = true
					if _, ok := this.draining[t]; !ok {
						this.draining[t] = &drainState{since: now}
					}
				}

				if len(this.backends) == 0 {
					backendsPushTicker.Stop()
					drainTicker.Stop()
					metrics.RemoveServer(fmt.Sprintf("%s", this.StatsHandler.Name), this.backends)
					close(this.done)
					return
				}
			}
		}
	}()
}

/**
 * Returns targets of current backends
 */
func (this *Scheduler) Targets() []core.Target {

	keys := make([]core.Target, 0, len(this.backends))
	for k := range this.backends {
		keys = append(keys, k)
	}

	return keys
}

/**
 * Return current backends
 */
func (this *Scheduler) Backends() []core.Backend {

	backends := make([]core.Backend, 0, len(this.backends))
	for _, b := range this.backends {
		backends = append(backends, *b)
	}

	return backends
}

/**
 * Push current active/total connections counts to the stats handler.
 * Active connections is the exact number of alive proxied connections
 * (sum of per-backend active connections).
 */
func (this *Scheduler) pushConnections() {

	var active uint
	for _, b := range this.backends {
		active += b.Stats.ActiveConnections
	}

	this.StatsHandler.Connections <- stats.ConnectionsCount{
		Active: active,
		Total:  this.totalConnections,
	}
}

/**
 * Updated backend stats
 */
func (this *Scheduler) HandleBackendStatsChange(target core.Target, bs *counters.BandwidthStats) {

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.RxBytes = bs.RxTotal
	backend.Stats.TxBytes = bs.TxTotal
	backend.Stats.RxSecond = bs.RxSecond
	backend.Stats.TxSecond = bs.TxSecond

	metrics.ReportHandleBackendStatsChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, this.backends)
}

/**
 * Updated backend live status
 */
func (this *Scheduler) HandleBackendLiveChange(target core.Target, live bool) {

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.Live = live

	metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, live)
}

/**
 * Update backends map
 */
func (this *Scheduler) HandleBackendsUpdate(backends []core.Backend) {

	log := logging.For("scheduler")

	// first mark all existing backends as not discovered
	for _, b := range this.backends {
		b.Stats.Discovered = false
	}

	for _, b := range backends {
		oldB, ok := this.backends[b.Target]

		if ok {
			// if we have this backend, update it's discovery properties
			oldB.MergeFrom(b)
			// mark found backend as discovered
			oldB.Stats.Discovered = true
			// backend is back in discovery, cancel its drain if any
			if _, draining := this.draining[b.Target]; draining {
				log.Info("Backend ", b.Target.Address(), " is back in discovery, cancelling drain")
				delete(this.draining, b.Target)
				oldB.Stats.Draining = false
			}
			continue
		}

		b := b // b has to be local variable in order to make unique pointers
		b.Stats.Discovered = true
		this.backends[b.Target] = &b

		b.Stats.Live = this.Healthcheck.InitialBackendHealthCheckStatus() == healthcheck.Healthy
	}

	// backends that disappeared from discovery start draining:
	// they no longer receive new connections, but established
	// connections keep going until they finish or drain timeout hits
	now := time.Now()
	for t, b := range this.backends {
		if b.Stats.Discovered || b.Stats.Draining {
			continue
		}

		log.Info("Backend ", t.Address(), " disappeared from discovery, draining for up to ", this.DrainTimeout)

		b.Stats.Draining = true
		this.draining[t] = &drainState{since: now}
	}
}

/**
 * Check draining backends:
 * - remove backends whose connections have all finished
 * - force-close connections of backends that exceeded the drain timeout
 */
func (this *Scheduler) HandleDrain() {

	if len(this.draining) == 0 {
		return
	}

	log := logging.For("scheduler")
	now := time.Now()
	changed := false

	for t, state := range this.draining {

		backend, ok := this.backends[t]
		if !ok {
			delete(this.draining, t)
			continue
		}

		// all connections finished naturally, drain complete
		if backend.Stats.ActiveConnections == 0 {
			log.Info("Backend ", t.Address(), " drained, removing")
			metrics.RemoveBackend(this.StatsHandler.Name, backend)
			delete(this.backends, t)
			delete(this.draining, t)
			changed = true
			continue
		}

		// drain timeout exceeded, force-close remaining connections
		if !state.forceClosed && now.Sub(state.since) >= this.DrainTimeout {
			log.Warn("Drain timeout ", this.DrainTimeout, " exceeded for ", t.Address(), ", force-closing ", backend.Stats.ActiveConnections, " connection(s)")
			state.forceClosed = true
			state.forceClosedAt = now
			if this.OnBackendForceClose != nil {
				this.OnBackendForceClose(t)
			}
			continue
		}

		// connections did not die even after force-close, remove backend anyway
		if state.forceClosed && now.Sub(state.forceClosedAt) >= FORCE_CLOSE_GRACE {
			log.Warn("Backend ", t.Address(), " still has ", backend.Stats.ActiveConnections, " connection(s) after force-close, removing anyway")
			metrics.RemoveBackend(this.StatsHandler.Name, backend)
			delete(this.backends, t)
			delete(this.draining, t)
			changed = true
		}
	}

	if changed {
		this.StatsHandler.BackendsCounter.In <- this.Targets()
		this.StatsHandler.Backends <- this.Backends()
		this.pushConnections()
	}
}

/**
 * Perform backend election
 */
func (this *Scheduler) HandleBackendElect(req ElectRequest) {

	// no new connections are accepted while stopping
	if this.stopping {
		req.Err <- errors.New("server is stopping")
		return
	}

	// Filter only live and discovered backends
	var backends []*core.Backend
	for _, b := range this.backends {

		if !b.Stats.Live {
			continue
		}

		if !b.Stats.Discovered {
			continue
		}

		backends = append(backends, b)
	}

	// Elect backend
	backend, err := this.Balancer.Elect(req.Context, backends)
	if err != nil {
		req.Err <- err
		return
	}

	req.Response <- *backend
}

/**
 * Handle operation on the backend
 */
func (this *Scheduler) HandleOp(op Op) {

	// Increment global counter, even if
	// backend for this count may be out of discovery pool
	switch op.op {
	case IncrementTx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountWrite: op.param.(uint), Target: op.target}
		return
	case IncrementRx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountRead: op.param.(uint), Target: op.target}
		return
	}

	log := logging.For("scheduler")

	backend, ok := this.backends[op.target]
	if !ok {
		log.Warn("Trying op ", op.op, " on not tracked target ", op.target)
		return
	}

	switch op.op {
	case IncrementRefused:
		backend.Stats.RefusedConnections++
	case IncrementConnection:
		backend.Stats.ActiveConnections++
		backend.Stats.TotalConnections++
		this.totalConnections++
		this.pushConnections()
	case DecrementConnection:
		if backend.Stats.ActiveConnections > 0 {
			backend.Stats.ActiveConnections--
		} else {
			log.Warn("Active connections of ", op.target.Address(), " is already 0, ignoring decrement")
		}
		this.pushConnections()
	default:
		log.Warn("Don't know how to handle op ", op.op)
	}

	metrics.ReportHandleOp(fmt.Sprintf("%s", this.StatsHandler.Name), op.target, this.backends)
}

/**
 * Stop scheduler gracefully, waiting until all backend
 * connections are drained (or drain timeout hits)
 */
func (this *Scheduler) Stop() {
	select {
	case this.stop <- true:
	case <-this.done:
	}
	<-this.done
}

/**
 * Take elect backend for proxying
 */
func (this *Scheduler) TakeBackend(context core.Context) (*core.Backend, error) {
	r := ElectRequest{context, make(chan core.Backend), make(chan error)}

	select {
	case this.elect <- r:
	case <-this.done:
		return nil, errors.New("scheduler is stopped")
	}

	select {
	case err := <-r.Err:
		return nil, err
	case backend := <-r.Response:
		return &backend, nil
	case <-this.done:
		return nil, errors.New("scheduler is stopped")
	}
}

/**
 * Increment connection refused count for backend
 */
func (this *Scheduler) IncrementRefused(backend core.Backend) {
	select {
	case this.ops <- Op{backend.Target, IncrementRefused, nil}:
	case <-this.done:
	}
}

/**
 * Increment backend connection counter
 */
func (this *Scheduler) IncrementConnection(backend core.Backend) {
	select {
	case this.ops <- Op{backend.Target, IncrementConnection, nil}:
	case <-this.done:
	}
}

/**
 * Decrement backends connection counter
 */
func (this *Scheduler) DecrementConnection(backend core.Backend) {
	select {
	case this.ops <- Op{backend.Target, DecrementConnection, nil}:
	case <-this.done:
	}
}

/**
 * Increment Rx stats for backend
 */
func (this *Scheduler) IncrementRx(backend core.Backend, c uint) {
	select {
	case this.ops <- Op{backend.Target, IncrementRx, c}:
	case <-this.done:
	}
}

/**
 * Increment Tx stats for backends
 */
func (this *Scheduler) IncrementTx(backend core.Backend, c uint) {
	select {
	case this.ops <- Op{backend.Target, IncrementTx, c}:
	case <-this.done:
	}
}
