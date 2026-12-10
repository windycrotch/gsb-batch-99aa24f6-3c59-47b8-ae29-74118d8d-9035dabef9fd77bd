package controllers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/config"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/renovate"
	"renovate-operator/scheduler"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// This file is the repeatable acceptance suite for the suspend/resume state axis
// (acceptance A1–A3, A5, A7):
//   - TestSuspendResumeFiftyRounds_ExactScheduleCounts: 50 suspend/resume
//     cycles through the real RenovateJobReconciler with a deterministic
//     recording scheduler; cron ticks are driven manually so the execution
//     count is exact and timing-independent.
//   - TestSuspendHeldDiscoveryTrigger_ExecutesOnceAfterResume: the one-shot
//     discovery annotation held while suspended drains exactly once on resume.
//   - TestConcurrentDiscoveryTriggers_CreationCap: 64 concurrent triggers on
//     the real DiscoveryAgent create at most one discovery Job (the per-job
//     parallel cap for discovery is one active run).
//   - TestSuspendedDiscoveryTriggers_ConcurrentBlocked: concurrent triggers on
//     a suspended job create nothing.
//   - TestSuspendedJobRunningExecutorJobStillReconciled: the Job controller
//     still finishes executor Jobs of a suspended RenovateJob (A5).

// relConfigOnce initializes the config singleton once for tests that build real
// Kubernetes Jobs through the production discovery agent.
var relConfigOnce sync.Once

func relInitConfig() {
	relConfigOnce.Do(func() {
		_ = config.InitializeConfigModule([]config.ConfigItemDescription{
			{Key: "JOB_TIMEOUT_SECONDS", Optional: true, Default: "1800"},
			{Key: "JOB_BACKOFF_LIMIT", Optional: true, Default: "1"},
			{Key: "JOB_TTL_SECONDS_AFTER_FINISHED", Optional: true, Default: "86400"},
		})
	})
}

func relTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatalf("add api scheme: %v", err)
	}
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add batch scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	return scheme
}

// relRecordingScheduler is a deterministic scheduler.Scheduler double that
// models the real registry invariant (at most one active entry per key) and
// lets the test drive a registered callback exactly once per simulated tick.
type relRecordingScheduler struct {
	mu              sync.Mutex
	active          map[string]*relScheduleEntry
	addReplaceCalls int
	addCalls        int
	removeCalls     int
	entryCreations  int
	maxActive       int
	fires           atomic.Int64
}

type relScheduleEntry struct {
	expr string
	fn   func() error
}

func newRelRecordingScheduler() *relRecordingScheduler {
	return &relRecordingScheduler{active: make(map[string]*relScheduleEntry)}
}

func (s *relRecordingScheduler) Start() {}
func (s *relRecordingScheduler) Stop()  {}

func (s *relRecordingScheduler) AddSchedule(expr, namespace, job string, fn func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := job + "-" + namespace
	// Mirror the hardened real scheduler: a raw AddSchedule replaces any
	// existing entry for the key instead of stacking a second cron entry.
	delete(s.active, key)
	s.active[key] = &relScheduleEntry{expr: expr, fn: fn}
	s.addCalls++
	s.entryCreations++
	s.observeMaxLocked()
	return nil
}

func (s *relRecordingScheduler) AddScheduleReplaceExisting(expr, namespace, job string, fn func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := job + "-" + namespace
	if entry, ok := s.active[key]; ok && entry.expr == expr {
		return nil // same expression already registered: idempotent no-op
	}
	s.active[key] = &relScheduleEntry{expr: expr, fn: fn}
	s.addReplaceCalls++
	s.entryCreations++
	s.observeMaxLocked()
	return nil
}

func (s *relRecordingScheduler) RemoveSchedule(namespace, job string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.active, job+"-"+namespace)
	s.removeCalls++
	s.observeMaxLocked()
}

func (s *relRecordingScheduler) GetNextRunOnSchedule(_, _ string) time.Time { return time.Time{} }

// Fire invokes the registered callback for key once, simulating one cron tick.
func (s *relRecordingScheduler) Fire(key string) error {
	s.mu.Lock()
	entry := s.active[key]
	s.mu.Unlock()
	if entry == nil {
		return errors.New("no active schedule for " + key)
	}
	s.fires.Add(1)
	return entry.fn()
}

func (s *relRecordingScheduler) activeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.active)
}

func (s *relRecordingScheduler) observeMaxLocked() {
	if len(s.active) > s.maxActive {
		s.maxActive = len(s.active)
	}
}

func (s *relRecordingScheduler) stats() (addReplace, remove, creations, maxActive int, fires int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addReplaceCalls, s.removeCalls, s.entryCreations, s.maxActive, s.fires.Load()
}

// relCountingDiscovery is an options-aware DiscoveryAgent double that counts
// creations by trigger source and reproduces the production suspend gate.
type relCountingDiscovery struct {
	mu                  sync.Mutex
	calls               int64
	creations           int64
	cronCreations       int64
	annotationCreations int64
	suspendedBlocked    int64
}

func (d *relCountingDiscovery) CreateDiscoveryJob(_ context.Context, job api.RenovateJob, opts renovate.DiscoveryJobOptions) (string, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	if job.Spec.GetSuspend() {
		atomic.AddInt64(&d.suspendedBlocked, 1)
		return "", renovate.ErrRenovateJobSuspended
	}
	atomic.AddInt64(&d.creations, 1)
	if opts.TriggerAllProjects {
		atomic.AddInt64(&d.cronCreations, 1)
	} else {
		atomic.AddInt64(&d.annotationCreations, 1)
	}
	return "gen-rel-stress", nil
}

func (d *relCountingDiscovery) GetDiscoveryJobStatus(context.Context, *api.RenovateJob) (api.RenovateProjectStatus, error) {
	return api.JobStatusCompleted, nil
}

func (d *relCountingDiscovery) ProcessDiscoveryJobResult(context.Context, *batchv1.Job, crdManager.RenovateJobIdentifier) error {
	return nil
}

func (d *relCountingDiscovery) counts() (total, cron, annotation, blocked int64) {
	return atomic.LoadInt64(&d.creations), atomic.LoadInt64(&d.cronCreations),
		atomic.LoadInt64(&d.annotationCreations), atomic.LoadInt64(&d.suspendedBlocked)
}

// relCountingJobClient counts Create calls for discovery Jobs at the client
// boundary, which is exactly the "number of discovery jobs created" the
// concurrency acceptance measures (including creates the fake tracker would
// later clean up).
type relCountingJobClient struct {
	crclient.Client
	discoveryCreates atomic.Int64
}

func (c *relCountingJobClient) Create(ctx context.Context, obj crclient.Object, opts ...crclient.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok && job.Labels[api.LabelJobType] == string(crdManager.DiscoveryJobType) {
		c.discoveryCreates.Add(1)
	}
	return c.Client.Create(ctx, obj, opts...)
}

func relStressReconciler(job *api.RenovateJob, sched scheduler.Scheduler, disc renovate.DiscoveryAgent, cl crclient.Client) *RenovateJobReconciler {
	mgr := &fakeManager{}
	mgr.getFn = func(context.Context, string, string) (*api.RenovateJob, error) { return job, nil }
	mgr.getProjectsByStatusFn = func(context.Context, crdManager.RenovateJobIdentifier, api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
		return nil, nil
	}
	return &RenovateJobReconciler{
		Manager:   mgr,
		Scheduler: sched,
		Discovery: disc,
		K8sClient: cl,
		GithubApp: &fakeGithubAppToken{},
		Policy:    policy.Policy{Disabled: true},
	}
}

// A3: fifty consecutive suspend/resume cycles must yield exactly fifty driven
// cron executions and fifty cron-driven discoveries, with at most one active
// schedule entry at any time and no duplicate registration.
func TestSuspendResumeFiftyRounds_ExactScheduleCounts(t *testing.T) {
	job := gateJob("")
	sched := newRelRecordingScheduler()
	disc := &relCountingDiscovery{}
	r := relStressReconciler(job, sched, disc, buildFakeK8sClient(t))

	const rounds = 50
	for i := 0; i < rounds; i++ {
		job.Spec.Suspend = new(true)
		reconcileOnce(t, r)
		if got := sched.activeCount(); got != 0 {
			t.Fatalf("round %d: suspended job has %d active schedule entries, want 0", i, got)
		}

		job.Spec.Suspend = nil
		reconcileOnce(t, r)
		if got := sched.activeCount(); got != 1 {
			t.Fatalf("round %d: resumed job has %d active schedule entries, want exactly 1", i, got)
		}

		if err := sched.Fire(job.Fullname()); err != nil {
			t.Fatalf("round %d: cron tick failed: %v", i, err)
		}
		if got := sched.fires.Load(); got != int64(i+1) {
			t.Fatalf("round %d: cumulative fires = %d, want %d", i, got, i+1)
		}
	}

	addReplace, remove, creations, maxActive, fires := sched.stats()
	if addReplace != rounds {
		t.Errorf("AddScheduleReplaceExisting calls = %d, want %d", addReplace, rounds)
	}
	if remove != rounds {
		t.Errorf("RemoveSchedule calls = %d, want %d", remove, rounds)
	}
	if creations != rounds {
		t.Errorf("new schedule entries created = %d, want %d (duplicate registration?)", creations, rounds)
	}
	if maxActive != 1 {
		t.Errorf("max concurrent active entries = %d, want 1", maxActive)
	}
	if fires != rounds {
		t.Errorf("cron executions = %d, want exactly %d", fires, rounds)
	}
	total, cron, annotation, blocked := disc.counts()
	if cron != rounds {
		t.Errorf("cron-driven discovery creations = %d, want %d", cron, rounds)
	}
	if annotation != 0 {
		t.Errorf("annotation-driven creations = %d, want 0 in this scenario", annotation)
	}
	if total != rounds || blocked != 0 {
		t.Errorf("discovery total=%d blocked=%d, want total=%d blocked=0", total, blocked, rounds)
	}
}

// A1+A2: the discovery one-shot annotation left in place while suspended is
// drained exactly once by the first resume reconcile; a later reconcile does
// not repeat it.
func TestSuspendHeldDiscoveryTrigger_ExecutesOnceAfterResume(t *testing.T) {
	job := gateJob("")
	job.Annotations = map[string]string{api.TriggerDiscoveryAnnotationKey: "true"}
	cl := buildFakeK8sClient(t, job)
	sched := newRelRecordingScheduler()
	disc := &relCountingDiscovery{}
	r := relStressReconciler(job, sched, disc, cl)

	job.Spec.Suspend = new(true)
	reconcileOnce(t, r)

	if total, _, _, blocked := disc.counts(); total != 0 || blocked != 1 {
		t.Fatalf("while suspended: creations=%d blocked=%d, want 0/1", total, blocked)
	}
	if got := job.Annotations[api.TriggerDiscoveryAnnotationKey]; got != "true" {
		t.Fatalf("held discovery annotation = %q, want %q", got, "true")
	}
	if sched.activeCount() != 0 {
		t.Fatal("suspended job must have no active schedule")
	}

	job.Spec.Suspend = nil
	reconcileOnce(t, r)

	if _, _, annotation, _ := disc.counts(); annotation != 1 {
		t.Fatalf("held trigger ran %d times on resume, want exactly 1", annotation)
	}
	if got := job.Annotations[api.TriggerDiscoveryAnnotationKey]; got != "" {
		t.Fatalf("discovery annotation still present after resume: %q", got)
	}
	if sched.activeCount() != 1 {
		t.Fatal("resumed job must have exactly one active schedule")
	}

	// A second periodic reconcile (same expression) must not re-run the one-shot.
	reconcileOnce(t, r)
	if _, _, annotation, _ := disc.counts(); annotation != 1 {
		t.Fatalf("held trigger ran %d times after a duplicate reconcile, want exactly 1", annotation)
	}
	if creations := sched.entryCreations; creations != 1 {
		t.Errorf("schedule entries created across two resume reconciles = %d, want 1", creations)
	}
}

// A7: many goroutines triggering the same non-suspended job at the same
// instant must result in at most one discovery Job creation. The per-job
// mutex plus the live existence check make the check-then-create critical
// section singleton.
func TestConcurrentDiscoveryTriggers_CreationCap(t *testing.T) {
	relInitConfig()
	scheme := relTestScheme(t)
	cl := &relCountingJobClient{Client: fake.NewClientBuilder().WithScheme(scheme).Build()}
	da := renovate.NewDiscoveryAgent(scheme, cl, logr.Discard(), nil, nil, policy.Policy{Disabled: true})

	job := &api.RenovateJob{
		ObjectMeta: metav1.ObjectMeta{Name: "cap-job", Namespace: "ns"},
		Spec: api.RenovateJobSpec{
			Schedule:    "*/5 * * * *",
			Image:       "renovate/renovate",
			Parallelism: 1,
			Provider:    &api.RenovateProvider{Name: "github"},
		},
	}

	const n = 64
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			_, err := da.CreateDiscoveryJob(context.Background(), *job, renovate.DiscoveryJobOptions{})
			errCh <- err
		}()
	}
	close(barrier)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent CreateDiscoveryJob returned error: %v", err)
		}
	}
	if got := cl.discoveryCreates.Load(); got != 1 {
		t.Fatalf("discovery Job creations under %d concurrent triggers = %d, want exactly 1 (cap=1)", n, got)
	}
}

// A1 under concurrency: every trigger against a suspended job is rejected with
// ErrRenovateJobSuspended and no Job is created, even when all arrive at once.
func TestSuspendedDiscoveryTriggers_ConcurrentBlocked(t *testing.T) {
	relInitConfig()
	scheme := relTestScheme(t)
	cl := &relCountingJobClient{Client: fake.NewClientBuilder().WithScheme(scheme).Build()}
	da := renovate.NewDiscoveryAgent(scheme, cl, logr.Discard(), nil, nil, policy.Policy{Disabled: true})

	suspended := new(true)
	job := &api.RenovateJob{
		ObjectMeta: metav1.ObjectMeta{Name: "suspended-cap", Namespace: "ns"},
		Spec: api.RenovateJobSpec{
			Schedule:    "*/5 * * * *",
			Image:       "renovate/renovate",
			Parallelism: 1,
			Provider:    &api.RenovateProvider{Name: "github"},
			Suspend:     suspended,
		},
	}

	const n = 32
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			_, err := da.CreateDiscoveryJob(context.Background(), *job, renovate.DiscoveryJobOptions{})
			errCh <- err
		}()
	}
	close(barrier)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if !errors.Is(err, renovate.ErrRenovateJobSuspended) {
			t.Fatalf("expected ErrRenovateJobSuspended, got %v", err)
		}
	}
	if got := cl.discoveryCreates.Load(); got != 0 {
		t.Fatalf("suspended job had %d discovery Job creations, want 0", got)
	}
}

// A5: the Job reconciler processes executor Jobs purely from Job labels and
// never consults the RenovateJob suspend axis, so a run already in progress
// when the job is suspended is still closed out and frees its slot on resume.
func TestSuspendedJobRunningExecutorJobStillReconciled(t *testing.T) {
	scheme := relTestScheme(t)
	finished := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-executor-org-a",
			Namespace: "default",
			Labels: map[string]string{
				api.LabelJobType:     string(crdManager.ExecutorJobType),
				api.LabelRenovateJob: "test",
			},
			Annotations: map[string]string{api.ProjectAnnotationKey: "org/a"},
		},
		Status: batchv1.JobStatus{Succeeded: 1},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(finished).Build()
	exec := &relFakeExecutor{}
	jr := &JobReconciler{Executor: exec, K8sClient: cl}

	req := ctrl.Request{NamespacedName: k8stypes.NamespacedName{Name: finished.Name, Namespace: finished.Namespace}}
	if _, err := jr.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("JobReconciler.Reconcile: %v", err)
	}
	exec.mu.Lock()
	defer exec.mu.Unlock()
	if len(exec.calls) != 1 {
		t.Fatalf("executor result calls = %d, want 1", len(exec.calls))
	}
	if exec.calls[0].project != "org/a" {
		t.Errorf("processed project = %q, want org/a", exec.calls[0].project)
	}
	if exec.calls[0].jobId.Name != "test" || exec.calls[0].jobId.Namespace != "default" {
		t.Errorf("jobId = %+v, want test/default", exec.calls[0].jobId)
	}
}

type relExecutorCall struct {
	job     *batchv1.Job
	project string
	jobId   crdManager.RenovateJobIdentifier
}

type relFakeExecutor struct {
	mu    sync.Mutex
	calls []relExecutorCall
}

func (e *relFakeExecutor) Start(context.Context) error { return nil }

func (e *relFakeExecutor) ProcessProjectJobResult(_ context.Context, job *batchv1.Job, project string, jobId crdManager.RenovateJobIdentifier) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, relExecutorCall{job: job, project: project, jobId: jobId})
	return nil
}

// Compile-time check that the doubles satisfy the production interfaces.
var (
	_ scheduler.Scheduler       = (*relRecordingScheduler)(nil)
	_ renovate.DiscoveryAgent   = (*relCountingDiscovery)(nil)
	_ renovate.RenovateExecutor = (*relFakeExecutor)(nil)
	_ crclient.Client           = (*relCountingJobClient)(nil)
)
