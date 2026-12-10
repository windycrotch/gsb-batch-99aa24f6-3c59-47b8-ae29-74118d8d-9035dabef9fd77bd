package scanjob

import (
	"context"
	"strconv"
	"sync"
	"time"
)

// Event is broadcast whenever a job changes state. Job is always a fresh,
// safe-to-read snapshot (never the live record).
type Event struct {
	Type string `json:"type"`
	Job  *Job   `json:"job"`
}

// Scanner runs one plugin-version scan. *Runner is the production implementation;
// the interface exists so the manager can be tested without network/subprocess.
type Scanner interface {
	Run(ctx context.Context, slug, version string, setStatus func(Status)) (*Result, error)
}

// Config configures a Manager.
type Config struct {
	Concurrency int
	Runner      Scanner
	MaxJobs     int // cap on retained job history (0 = 5000)
	MaxCache    int // cap on cached results (0 = 4000)
}

// Manager owns the job queue, worker pool, result cache, and event bus.
//
// Concurrency model: every read or write of a Job's fields happens while holding
// m.mu. The runner never touches the shared Job — it returns a Result that
// runJob applies under m.mu. Readers (Get/List) and the event bus hand out
// deep-ish clones, so HTTP handlers never marshal a record that a worker is
// mutating.
type Manager struct {
	runner   Scanner
	maxJobs  int
	maxCache int

	mu         sync.RWMutex
	jobs       map[string]*Job
	order      []string
	cache      map[string]*Job // cacheKey -> completed job (immutable once stored)
	cacheOrder []string
	cancels    map[string]context.CancelFunc
	// inflight holds the single live job for a cacheKey whose result is not yet
	// terminal. Concurrent duplicate submissions share this job instead of
	// running a second scan, so two contradictory conclusions can never exist.
	inflight map[string]*Job
	batches  map[string]*BatchInfo

	qmu     sync.Mutex
	qcond   *sync.Cond
	pending []*Job
	closed  bool

	subMu  sync.Mutex
	subs   map[int]chan Event
	subSeq int

	seq   uint64
	seqMu sync.Mutex
	nowFn func() time.Time
}

// New builds a Manager and starts its worker pool.
func New(cfg Config) *Manager {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 4
	}
	if cfg.MaxJobs < 1 {
		cfg.MaxJobs = 5000
	}
	if cfg.MaxCache < 1 {
		cfg.MaxCache = 4000
	}
	m := &Manager{
		runner:   cfg.Runner,
		maxJobs:  cfg.MaxJobs,
		maxCache: cfg.MaxCache,
		jobs:     make(map[string]*Job),
		cache:    make(map[string]*Job),
		cancels:  make(map[string]context.CancelFunc),
		inflight: make(map[string]*Job),
		batches:  make(map[string]*BatchInfo),
		subs:     make(map[int]chan Event),
		nowFn:    time.Now,
	}
	m.qcond = sync.NewCond(&m.qmu)
	for i := 0; i < cfg.Concurrency; i++ {
		go m.worker()
	}
	return m
}

func (m *Manager) now() time.Time { return m.nowFn() }

func (m *Manager) nextSeq() uint64 {
	m.seqMu.Lock()
	defer m.seqMu.Unlock()
	m.seq++
	return m.seq
}

func (m *Manager) nextID() string {
	n := m.nextSeq()
	return "j" + strconv.FormatUint(n, 36) + strconv.FormatInt(m.now().UnixNano()%1296, 36)
}

// cloneJob returns a snapshot safe to hand out / send on the event bus. Findings
// are copied because the slice header would otherwise alias the live record.
func cloneJob(j *Job) *Job {
	c := *j
	if j.Findings != nil {
		c.Findings = append([]Finding(nil), j.Findings...)
	}
	return &c
}

// BatchInfo is the handle for a group of jobs submitted together. A batch is a
// unit of control: CancelBatch stops every job still owned by the batch.
type BatchInfo struct {
	ID        string    `json:"id"`
	Slug      string    `json:"slug"`
	CreatedAt time.Time `json:"created_at"`
	// JobIDs is every job submitted as part of the batch, in submission order,
	// including jobs that were de-duplicated against an existing submission.
	JobIDs []string `json:"job_ids"`
}

// Enqueue schedules a scan.
//
// De-duplication guarantees a single outcome per plugin version:
//   - If a completed result is cached (and force is false), a fresh done job
//     reusing that immutable result is returned immediately.
//   - If an identical scan is already queued or running — including a
//     concurrent submission — the caller gets the same in-flight job instead of
//     a second scan. Both callers then observe one identical conclusion.
//   - force only bypasses the completed-result cache; it never starts a second
//     concurrent scan of the same version.
func (m *Manager) Enqueue(slug, name, version, batchID string, force bool) *Job {
	m.mu.Lock()
	key := cacheKey(slug, version)

	if !force {
		if cached, ok := m.cache[key]; ok {
			job := m.newJobLocked(slug, name, version, batchID)
			job.Status = StatusDone
			job.Findings = cached.Findings
			job.Counts = cached.Counts
			job.EngineMS = cached.EngineMS
			job.Truncated = cached.Truncated
			job.FromCache = true
			job.StartedAt = m.now()
			job.FinishedAt = m.now()
			m.store(job)
			m.linkBatchLocked(batchID, job.ID)
			snap := cloneJob(job)
			m.mu.Unlock()
			m.broadcast(snap)
			return snap
		}
	}

	// Same version already in flight: share that job rather than run twice.
	if existing, ok := m.inflight[key]; ok {
		if batchID != "" {
			m.linkBatchLocked(batchID, existing.ID)
		}
		snap := cloneJob(existing)
		m.mu.Unlock()
		return snap
	}

	job := m.newJobLocked(slug, name, version, batchID)
	m.inflight[key] = job
	m.store(job)
	m.linkBatchLocked(batchID, job.ID)
	snap := cloneJob(job)
	m.mu.Unlock()

	m.broadcast(snap)
	m.dispatch(job)
	return snap
}

// newJobLocked allocates a queued Job without registering it (caller holds m.mu).
func (m *Manager) newJobLocked(slug, name, version, batchID string) *Job {
	return &Job{
		ID:         m.nextID(),
		BatchID:    batchID,
		Slug:       slug,
		PluginName: name,
		Version:    version,
		Status:     StatusQueued,
		QueuedAt:   m.now(),
	}
}

// linkBatchLocked records jobID under its batch (caller holds m.mu).
func (m *Manager) linkBatchLocked(batchID, jobID string) {
	if batchID == "" {
		return
	}
	b, ok := m.batches[batchID]
	if !ok {
		return // unknown batch handle; the job still carries BatchID for filtering
	}
	b.JobIDs = append(b.JobIDs, jobID)
}

// EnqueueBatch schedules many versions of one plugin under a shared batch id.
// The returned BatchInfo tracks every job actually associated with the batch,
// including de-duplicated submissions, so CancelBatch covers the whole request.
func (m *Manager) EnqueueBatch(slug, name string, versions []string, force bool) (string, []*Job) {
	m.mu.Lock()
	batchID := "b" + strconv.FormatUint(m.nextSeq(), 36) + strconv.FormatInt(m.now().Unix(), 36)
	m.batches[batchID] = &BatchInfo{ID: batchID, Slug: slug, CreatedAt: m.now()}
	m.mu.Unlock()

	jobs := make([]*Job, 0, len(versions))
	for _, v := range versions {
		jobs = append(jobs, m.Enqueue(slug, name, v, batchID, force))
	}
	return batchID, jobs
}

// store records a job (caller holds m.mu), evicting the oldest TERMINAL jobs when
// over capacity. In-flight jobs are never evicted (no orphaning).
func (m *Manager) store(job *Job) {
	if _, exists := m.jobs[job.ID]; !exists {
		m.order = append(m.order, job.ID)
	}
	m.jobs[job.ID] = job
	if len(m.order) <= m.maxJobs {
		return
	}
	kept := m.order[:0:0]
	overflow := len(m.order) - m.maxJobs
	for _, id := range m.order {
		j := m.jobs[id]
		if overflow > 0 && (j == nil || j.Status.Terminal()) {
			delete(m.jobs, id)
			delete(m.cancels, id)
			overflow--
			continue
		}
		kept = append(kept, id)
	}
	m.order = kept
	m.pruneBatchesLocked()
}

// pruneBatchesLocked drops batch handles whose jobs have all been evicted, so
// the batches map stays bounded alongside the job history (caller holds m.mu).
func (m *Manager) pruneBatchesLocked() {
	for id, b := range m.batches {
		alive := b.JobIDs[:0]
		for _, jid := range b.JobIDs {
			if _, ok := m.jobs[jid]; ok {
				alive = append(alive, jid)
			}
		}
		if len(alive) == 0 {
			delete(m.batches, id)
			continue
		}
		b.JobIDs = alive
	}
}

// cacheStore records a completed job's result (caller holds m.mu) with a cap.
func (m *Manager) cacheStore(job *Job) {
	key := cacheKey(job.Slug, job.Version)
	if _, exists := m.cache[key]; !exists {
		m.cacheOrder = append(m.cacheOrder, key)
	}
	m.cache[key] = job
	for len(m.cacheOrder) > m.maxCache {
		oldest := m.cacheOrder[0]
		m.cacheOrder = m.cacheOrder[1:]
		delete(m.cache, oldest)
	}
}

func (m *Manager) dispatch(job *Job) {
	m.qmu.Lock()
	m.pending = append(m.pending, job)
	m.qmu.Unlock()
	m.qcond.Signal()
}

// removePending drops a still-queued job from the worker queue so it can never
// start after cancellation. A running job is no longer in the queue and is
// unaffected.
func (m *Manager) removePending(id string) {
	m.qmu.Lock()
	for i, j := range m.pending {
		if j.ID == id {
			m.pending = append(m.pending[:i], m.pending[i+1:]...)
			break
		}
	}
	m.qmu.Unlock()
}

func (m *Manager) worker() {
	for {
		m.qmu.Lock()
		for len(m.pending) == 0 && !m.closed {
			m.qcond.Wait()
		}
		if m.closed && len(m.pending) == 0 {
			m.qmu.Unlock()
			return
		}
		job := m.pending[0]
		m.pending = m.pending[1:]
		m.qmu.Unlock()
		m.runJob(job)
	}
}

// releaseInflightLocked frees the in-flight slot for a version, but only while
// it still points at this job (a de-duplicated slot must never be clobbered).
// Idempotent and safe under both cancellation and normal completion.
func (m *Manager) releaseInflightLocked(job *Job) {
	key := cacheKey(job.Slug, job.Version)
	if cur, ok := m.inflight[key]; ok && cur.ID == job.ID {
		delete(m.inflight, key)
	}
}

func (m *Manager) runJob(job *Job) {
	m.mu.Lock()
	if job.Status.Terminal() { // canceled while still queued
		m.releaseInflightLocked(job)
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancels[job.ID] = cancel
	job.StartedAt = m.now()
	m.mu.Unlock()

	setStatus := func(s Status) {
		m.mu.Lock()
		if job.Status.Terminal() { // don't regress a canceled/finished job
			m.mu.Unlock()
			return
		}
		job.Status = s
		snap := cloneJob(job)
		m.mu.Unlock()
		m.broadcast(snap)
	}

	res, err := m.runner.Run(ctx, job.Slug, job.Version, setStatus)

	m.mu.Lock()
	delete(m.cancels, job.ID)
	job.FinishedAt = m.now()
	job.DurationMS = job.FinishedAt.Sub(job.StartedAt).Milliseconds()
	switch {
	case job.Status == StatusCanceled:
		// canceled mid-run; the terminal state was already broadcast by Cancel
	case err == context.Canceled:
		job.Status = StatusCanceled
	case err != nil:
		job.Status = StatusFailed
		job.Error = err.Error()
	case res != nil && res.Skipped:
		job.Status = StatusSkipped
		job.Error = res.SkipMsg
	default:
		job.Status = StatusDone
		if res != nil {
			job.Findings = res.Findings
			job.Counts = res.Counts
			job.EngineMS = res.EngineMS
			job.Truncated = res.Truncated
		}
		m.cacheStore(job)
	}
	m.releaseInflightLocked(job)
	alreadyTerminal := job.Status == StatusCanceled
	snap := cloneJob(job)
	m.mu.Unlock()
	cancel()
	if !alreadyTerminal { // Cancel already broadcast the terminal canceled snapshot
		m.broadcast(snap)
	}
}

// Get returns a snapshot of a job by id.
func (m *Manager) Get(id string) (*Job, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, false
	}
	return cloneJob(j), true
}

// List returns job snapshots newest-first, optionally filtered by batch id.
func (m *Manager) List(batchID string) []*Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Job, 0, len(m.order))
	for i := len(m.order) - 1; i >= 0; i-- {
		j := m.jobs[m.order[i]]
		if j == nil {
			continue
		}
		if batchID != "" && j.BatchID != batchID {
			continue
		}
		out = append(out, cloneJob(j))
	}
	return out
}

// Cancel cancels a queued or running job. The job is moved to the terminal
// canceled state synchronously, so every subsequent Get/List/event already
// shows a final state; the runner's context is cancelled so a running scan
// stops promptly. Returns false if the job is unknown or already terminal.
func (m *Manager) Cancel(id string) bool {
	m.mu.Lock()
	j, ok := m.jobs[id]
	if !ok || j.Status.Terminal() {
		m.mu.Unlock()
		return false
	}
	wasQueued := j.Status == StatusQueued
	j.Status = StatusCanceled
	j.FinishedAt = m.now()
	if wasQueued {
		// Never started: free its slot immediately so a resubmission can run,
		// and pull it from the worker queue so it never downloads/scans.
		m.releaseInflightLocked(j)
		m.removePending(id)
	}
	// A running job keeps its inflight slot until the worker unwinds, preventing
	// a resubmission from racing the still-stopping scan on the same directory.
	cancel := m.cancels[id]
	snap := cloneJob(j)
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.broadcast(snap)
	return true
}

// CancelBatchResult summarizes one batch cancellation.
type CancelBatchResult struct {
	BatchID  string `json:"batch_id"`
	Canceled int    `json:"canceled"` // jobs moved to canceled by this call
	Running  int    `json:"running"`  // of those, scans still unwinding at return
}

// CancelBatch cancels every non-terminal job that belongs to batchID.
//
// Queued jobs are marked canceled before any worker can start them (they will
// never download or scan); running jobs are marked terminal immediately and
// their contexts cancelled so they stop within the runner's shutdown latency.
// The whole operation is O(n) map/string work with no I/O on the hot path, so
// cancelling hundreds of queued tasks stays well under the latency budget.
func (m *Manager) CancelBatch(batchID string) (CancelBatchResult, bool) {
	m.mu.Lock()
	b, ok := m.batches[batchID]
	if !ok {
		// Fall back to any live job carrying this batch id.
		b = &BatchInfo{ID: batchID}
		seen := make(map[string]struct{})
		for _, id := range m.order {
			if j := m.jobs[id]; j != nil && j.BatchID == batchID {
				if _, dup := seen[id]; dup {
					continue
				}
				seen[id] = struct{}{}
				b.JobIDs = append(b.JobIDs, id)
			}
		}
		if len(b.JobIDs) == 0 {
			m.mu.Unlock()
			return CancelBatchResult{}, false
		}
	}

	res := CancelBatchResult{BatchID: batchID}
	type stop struct {
		cancel context.CancelFunc
		snap   *Job
	}
	var stops []stop
	for _, id := range b.JobIDs {
		j := m.jobs[id]
		if j == nil || j.Status.Terminal() {
			continue
		}
		wasQueued := j.Status == StatusQueued
		j.Status = StatusCanceled
		j.FinishedAt = m.now()
		if wasQueued {
			m.releaseInflightLocked(j)
			m.removePending(id)
		} else {
			res.Running++
		}
		res.Canceled++
		stops = append(stops, stop{cancel: m.cancels[id], snap: cloneJob(j)})
	}
	m.mu.Unlock()

	for _, st := range stops {
		if st.cancel != nil {
			st.cancel()
		}
		m.broadcast(st.snap)
	}
	return res, true
}

// Batch returns a snapshot of a batch handle.
func (m *Manager) Batch(batchID string) (*BatchInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.batches[batchID]
	if !ok {
		return nil, false
	}
	cp := *b
	cp.JobIDs = append([]string(nil), b.JobIDs...)
	return &cp, true
}

// CountByStatus tallies jobs in a batch (or all jobs when batchID is empty).
func (m *Manager) CountByStatus(batchID string) map[Status]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[Status]int)
	for _, id := range m.order {
		j := m.jobs[id]
		if j == nil {
			continue
		}
		if batchID != "" && j.BatchID != batchID {
			continue
		}
		out[j.Status]++
	}
	return out
}

// ScannedVersions returns the set of versions of slug with a cached result.
func (m *Manager) ScannedVersions(slug string) map[string]SeverityCounts {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]SeverityCounts)
	for _, j := range m.cache {
		if j.Slug == slug {
			out[j.Version] = j.Counts
		}
	}
	return out
}

// Stats is a global rollup for the dashboard.
type Stats struct {
	TotalJobs      int            `json:"total_jobs"`
	Running        int            `json:"running"`
	Queued         int            `json:"queued"`
	Done           int            `json:"done"`
	Failed         int            `json:"failed"`
	Skipped        int            `json:"skipped"`
	PluginsScanned int            `json:"plugins_scanned"`
	Findings       SeverityCounts `json:"findings"`
}

// Stats computes a snapshot of aggregate counters.
func (m *Manager) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var s Stats
	for _, j := range m.jobs {
		s.TotalJobs++
		switch j.Status {
		case StatusQueued:
			s.Queued++
		case StatusDownloading, StatusScanning:
			s.Running++
		case StatusDone:
			s.Done++
		case StatusFailed:
			s.Failed++
		case StatusSkipped:
			s.Skipped++
		}
	}
	for _, j := range m.cache {
		s.Findings.Critical += j.Counts.Critical
		s.Findings.High += j.Counts.High
		s.Findings.Medium += j.Counts.Medium
		s.Findings.Low += j.Counts.Low
		s.Findings.Info += j.Counts.Info
		s.Findings.Total += j.Counts.Total
	}
	s.PluginsScanned = len(m.cache)
	return s
}

// Subscribe registers an event listener; call the returned cancel to release it.
func (m *Manager) Subscribe() (<-chan Event, func()) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	id := m.subSeq
	m.subSeq++
	ch := make(chan Event, 128)
	m.subs[id] = ch
	return ch, func() {
		m.subMu.Lock()
		defer m.subMu.Unlock()
		if c, ok := m.subs[id]; ok {
			delete(m.subs, id)
			close(c)
		}
	}
}

func (m *Manager) broadcast(snap *Job) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for _, ch := range m.subs {
		select {
		case ch <- Event{Type: "job", Job: snap}:
		default: // drop for slow consumers
		}
	}
}

// Close stops the worker pool after draining queued jobs (for tests/shutdown).
func (m *Manager) Close() {
	m.qmu.Lock()
	m.closed = true
	m.qmu.Unlock()
	m.qcond.Broadcast()
}

// Diff compares findings between two scanned versions of a plugin.
type Diff struct {
	Slug     string    `json:"slug"`
	VersionA string    `json:"version_a"`
	VersionB string    `json:"version_b"`
	Added    []Finding `json:"added"`   // present in B, not A (introduced)
	Removed  []Finding `json:"removed"` // present in A, not B (fixed)
	Common   []Finding `json:"common"`  // present in both
}

// Diff computes the finding delta between two cached versions.
func (m *Manager) Diff(slug, a, b string) (*Diff, bool) {
	m.mu.RLock()
	ja, oka := m.cache[cacheKey(slug, a)]
	jb, okb := m.cache[cacheKey(slug, b)]
	m.mu.RUnlock()
	if !oka || !okb {
		return nil, false
	}
	setA := make(map[string]Finding, len(ja.Findings))
	for _, f := range ja.Findings {
		setA[f.Key] = f
	}
	setB := make(map[string]Finding, len(jb.Findings))
	for _, f := range jb.Findings {
		setB[f.Key] = f
	}
	d := &Diff{Slug: slug, VersionA: a, VersionB: b}
	for _, f := range jb.Findings {
		if _, ok := setA[f.Key]; ok {
			d.Common = append(d.Common, f)
		} else {
			d.Added = append(d.Added, f)
		}
	}
	for _, f := range ja.Findings {
		if _, ok := setB[f.Key]; !ok {
			d.Removed = append(d.Removed, f)
		}
	}
	sortFindings(d.Added)
	sortFindings(d.Removed)
	sortFindings(d.Common)
	return d, true
}
