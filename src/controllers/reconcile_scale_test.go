package controllers

import (
	"context"
	"fmt"
	"math"
	"sort"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/health"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/types"
	"renovate-operator/scheduler"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Acceptance A6: a single RenovateJob coordination at 200 projects must have
// P95 latency at or below 200ms. Everything runs against an in-memory fake
// client and the real reconciler/orphan-predicate/scheduler registration path,
// so the measurement is repeatable and has no external dependencies.
const relScaleProjectCount = 200

// relScaleP95Budget is the acceptance threshold from the task.
const relScaleP95Budget = 200 * time.Millisecond

type relScaleHarness struct {
	r        *RenovateJobReconciler
	projects []crdManager.RenovateProjectStatus
	selected []string
}

func relScaleScheme(t testing.TB) *runtime.Scheme {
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
	return scheme
}

// newRelScaleHarness builds one RenovateJob with 200 Running projects. All but
// the last two have an executor Job present (the active set); the last two are
// old enough that the grace period no longer protects them and have no Job, so
// every coordination selects exactly those two as orphans.
func newRelScaleHarness(t testing.TB) *relScaleHarness {
	t.Helper()
	scheme := relScaleScheme(t)

	job := gateJob("")
	job.Name = "scale"
	job.Namespace = "default"
	job.Spec.Schedule = "*/5 * * * *"

	now := time.Now()
	projects := make([]crdManager.RenovateProjectStatus, relScaleProjectCount)
	objects := make([]crclient.Object, 0, relScaleProjectCount+1)
	for i := 0; i < relScaleProjectCount; i++ {
		name := fmt.Sprintf("org/p-%03d", i)
		projects[i] = crdManager.RenovateProjectStatus{
			Name: name,
			RenovateProjectState: api.RenovateProjectState{
				Status:         api.JobStatusRunning,
				LastTransition: metav1.NewTime(now.Add(-10 * time.Minute)),
			},
		}
		if i < relScaleProjectCount-2 {
			objects = append(objects, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("scale-exec-%03d", i),
					Namespace: "default",
					Labels: map[string]string{
						api.LabelJobType:     string(crdManager.ExecutorJobType),
						api.LabelRenovateJob: "scale",
					},
					Annotations: map[string]string{api.ProjectAnnotationKey: name},
				},
			})
		}
	}
	objects = append(objects, job)
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()

	h := &relScaleHarness{projects: projects}
	mgr := &fakeManager{}
	mgr.getFn = func(context.Context, string, string) (*api.RenovateJob, error) { return job, nil }
	mgr.getProjectsForRenovateJobFn = func(context.Context, crdManager.RenovateJobIdentifier) ([]crdManager.RenovateProjectStatus, error) {
		return projects, nil
	}
	mgr.getProjectsByStatusFn = func(_ context.Context, _ crdManager.RenovateJobIdentifier, status api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
		if status != api.JobStatusRunning {
			return nil, nil
		}
		return projects, nil
	}
	mgr.updateProjectStatusBatchedFn = func(_ context.Context, fn func(crdManager.RenovateProjectStatus) bool, _ crdManager.RenovateJobIdentifier, _ *types.RenovateStatusUpdate) error {
		for _, p := range projects {
			if fn(p) {
				h.selected = append(h.selected, p.Name)
			}
		}
		return nil
	}

	// Real scheduler registry, never Started: registration (the path the
	// reconcile exercises) is deterministic and no cron tick can fire.
	sched := scheduler.NewScheduler(logr.Discard(), health.NewHealthCheck())
	h.r = &RenovateJobReconciler{
		Manager:   mgr,
		Scheduler: sched,
		Discovery: &fakeDiscovery{},
		K8sClient: cl,
		GithubApp: &fakeGithubAppToken{},
		Policy:    policy.Policy{Disabled: true},
	}
	return h
}

func relScaleRequest() ctrl.Request {
	return ctrl.Request{Name: "scale", Namespace: "default"}
}

// relPercentile returns the q-quantile (nearest-rank) of the samples.
func relPercentile(samples []time.Duration, q float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(math.Ceil(q * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// BenchmarkReconcile_200Projects measures one full RenovateJob coordination at
// the 200-project scale and enforces the P95 <= 200ms acceptance budget. The
// custom p95_ms metric is printed in the benchmark result line so the budget is
// observable from `go test -bench` output even without -v.
func BenchmarkReconcile_200Projects(b *testing.B) {
	h := newRelScaleHarness(b)
	ctx := context.Background()
	req := relScaleRequest()

	// Warm up: the first reconcile performs the one-time schedule registration
	// and populates any lazy paths; exclude it from the measured samples.
	if _, err := h.r.Reconcile(ctx, req); err != nil {
		b.Fatalf("warmup reconcile: %v", err)
	}
	h.selected = nil

	samples := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if _, err := h.r.Reconcile(ctx, req); err != nil {
			b.Fatalf("reconcile %d: %v", i, err)
		}
		samples = append(samples, time.Since(start))
	}
	b.StopTimer()

	p95 := relPercentile(samples, 0.95)
	var max time.Duration
	for _, d := range samples {
		if d > max {
			max = d
		}
	}
	b.ReportMetric(float64(p95.Nanoseconds())/1e6, "p95_ms")
	b.Logf("single Reconcile at %d projects: iterations=%d p95=%s max=%s budget=%s",
		relScaleProjectCount, b.N, p95, max, relScaleP95Budget)
	if p95 > relScaleP95Budget {
		b.Fatalf("P95 coordination latency %s exceeds the %s budget", p95, relScaleP95Budget)
	}
}

// A4 correctness at scale: only the two projects whose executor Job is gone
// and whose Running age exceeds the grace period are selected for failure; the
// 198 projects with live Jobs are spared.
func TestOrphanSweep_200Projects_SelectsOnlyMissingJobs(t *testing.T) {
	h := newRelScaleHarness(t)
	res, err := h.r.Reconcile(context.Background(), relScaleRequest())
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != time.Minute {
		t.Errorf("expected the regular 1m requeue, got %v", res.RequeueAfter)
	}

	want := map[string]struct{}{"org/p-198": {}, "org/p-199": {}}
	got := make(map[string]struct{}, len(h.selected))
	for _, name := range h.selected {
		got[name] = struct{}{}
	}
	if len(got) != len(want) {
		t.Fatalf("selected orphans %v, want exactly %v", h.selected, keysOf(want))
	}
	for name := range want {
		if _, ok := got[name]; !ok {
			t.Errorf("expected orphan %q to be selected; selected=%v", name, h.selected)
		}
	}
}

// A6 as a repeatable test (runs under the Suspend|Orphan|Schedule probe):
// 101 measured coordinations after warmup, P95 must stay within 200ms.
func TestOrphanSweep_200Projects_P95Budget(t *testing.T) {
	h := newRelScaleHarness(t)
	ctx := context.Background()
	req := relScaleRequest()

	for i := 0; i < 10; i++ {
		if _, err := h.r.Reconcile(ctx, req); err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
	}

	const iterations = 101
	samples := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		start := time.Now()
		if _, err := h.r.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
		samples = append(samples, time.Since(start))
	}
	p95 := relPercentile(samples, 0.95)
	var max time.Duration
	for _, d := range samples {
		if d > max {
			max = d
		}
	}
	t.Logf("200-project coordination: n=%d p95=%s max=%s budget=%s", iterations, p95, max, relScaleP95Budget)
	if p95 > relScaleP95Budget {
		t.Fatalf("P95 coordination latency %s exceeds the %s budget (max=%s)", p95, relScaleP95Budget, max)
	}
}

func keysOf(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
