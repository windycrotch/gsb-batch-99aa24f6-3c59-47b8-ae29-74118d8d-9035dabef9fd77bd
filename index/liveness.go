package index

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/asticode/go-astikit"
)

// Liveness timing defaults. The websocket read deadline is far too long (tens
// of seconds) to notice a hard machine failure within the console's 2 second
// budget, so registered worker HTTP endpoints are probed actively:
//
//   - 3 consecutive misses at a 250ms cadence, each capped at 150ms, declare a
//     worker dead in under one second;
//   - a single successful probe after a death restores it, which covers the
//     transient-failure case where the websocket never actually dropped.
//
// A worker that genuinely restarts still re-registers over the websocket, and
// that re-registration republishes the full capability list.
const (
	defaultLivenessInterval  = 250 * time.Millisecond
	defaultLivenessTimeout   = 150 * time.Millisecond
	defaultLivenessThreshold = 3
)

type livenessState struct {
	addr   string
	misses int
	dead   bool
}

// livenessMonitor actively probes registered worker HTTP endpoints and reports
// death/recovery transitions.
type livenessMonitor struct {
	interval  time.Duration
	timeout   time.Duration
	threshold int
	client    *http.Client
	l         astikit.SeverityLogger

	// onDead is invoked outside the monitor lock when a worker crosses the
	// failure threshold for the first time.
	onDead func(name string)
	// onAlive is invoked outside the monitor lock when a previously dead
	// worker answers a probe again.
	onAlive func(name string)

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	sweepMu sync.Mutex // serializes sweeps so slow probes cannot pile up

	mu     sync.Mutex
	states map[string]*livenessState
}

func newLivenessMonitor(l astikit.SeverityLogger, onDead, onAlive func(name string)) *livenessMonitor {
	ctx, cancel := context.WithCancel(context.Background())
	return &livenessMonitor{
		interval:  defaultLivenessInterval,
		timeout:   defaultLivenessTimeout,
		threshold: defaultLivenessThreshold,
		client: &http.Client{Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   4,
			IdleConnTimeout:       30 * time.Second,
			ExpectContinueTimeout: time.Second,
		}},
		l:       l,
		onDead:  onDead,
		onAlive: onAlive,
		ctx:     ctx,
		cancel:  cancel,
		states:  make(map[string]*livenessState),
	}
}

// add registers (or refreshes) a worker endpoint. A fresh registration,
// including a re-registration after recovery, resets failure state.
func (m *livenessMonitor) add(name, addr string) {
	if name == "" || addr == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.states[name]; ok {
		st.addr = strings.TrimRight(addr, "/")
		st.misses = 0
		st.dead = false
	} else {
		m.states[name] = &livenessState{addr: strings.TrimRight(addr, "/")}
	}
}

// remove stops tracking a worker.
func (m *livenessMonitor) remove(name string) {
	m.mu.Lock()
	delete(m.states, name)
	m.mu.Unlock()
}

// markDead records that a worker was declared dead by another detector while
// keeping the endpoint under probing, so a recovery is still noticed.
func (m *livenessMonitor) markDead(name, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[name]
	if !ok {
		st = &livenessState{addr: strings.TrimRight(addr, "/")}
		m.states[name] = st
	}
	st.dead = true
	st.misses = m.threshold
}

// run starts the probe loop and returns immediately.
func (m *livenessMonitor) run() {
	m.wg.Add(1)
	go m.loop()
}

// stop cancels the loop and waits for any in-flight sweep to finish.
func (m *livenessMonitor) stop() {
	m.cancel()
	m.wg.Wait()
}

func (m *livenessMonitor) loop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.sweep()
		}
	}
}

func (m *livenessMonitor) sweep() {
	// Never run two sweeps concurrently.
	if !m.sweepMu.TryLock() {
		return
	}
	defer m.sweepMu.Unlock()

	m.mu.Lock()
	type target struct {
		name string
		addr string
	}
	var targets []target
	for name, st := range m.states {
		if st.addr != "" {
			targets = append(targets, target{name: name, addr: st.addr})
		}
	}
	m.mu.Unlock()

	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t target) {
			defer wg.Done()
			m.probe(t.name, t.addr)
		}(t)
	}
	wg.Wait()
}

func (m *livenessMonitor) probe(name, addr string) {
	ctx, cancel := context.WithTimeout(m.ctx, m.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/api/ok", nil)
	if err != nil {
		m.recordFailure(name)
		return
	}
	resp, err := m.client.Do(req)
	if err != nil {
		m.recordFailure(name)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	m.recordSuccess(name)
}

func (m *livenessMonitor) recordFailure(name string) {
	m.mu.Lock()
	st, ok := m.states[name]
	if !ok {
		m.mu.Unlock()
		return
	}
	st.misses++
	becameDead := !st.dead && st.misses >= m.threshold
	if becameDead {
		st.dead = true
	}
	m.mu.Unlock()

	if becameDead && m.onDead != nil {
		m.l.Debugf("index: liveness: worker %s is considered dead", name)
		// Invoke outside the lock; the callback dispatches messages and takes
		// its own locks.
		go m.onDead(name)
	}
}

func (m *livenessMonitor) recordSuccess(name string) {
	m.mu.Lock()
	st, ok := m.states[name]
	if !ok {
		m.mu.Unlock()
		return
	}
	wasDead := st.dead
	st.misses = 0
	st.dead = false
	m.mu.Unlock()

	if wasDead && m.onAlive != nil {
		m.l.Debugf("index: liveness: worker %s is reachable again", name)
		go m.onAlive(name)
	}
}
