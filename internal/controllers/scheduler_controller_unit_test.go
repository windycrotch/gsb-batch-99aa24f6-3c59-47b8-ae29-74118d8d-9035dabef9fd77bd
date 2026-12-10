// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	"github.com/ironcore-dev/ironcore-net/internal/controllers/scheduler"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func newControllerTestNode(name string, labels map[string]string) *v1alpha1.Node {
	return &v1alpha1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
	}
}

func newControllerTestInstance(namespace, name string, labels map[string]string) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			UID:       types.UID(fmt.Sprintf("uid-%s", name)),
			Labels:    labels,
		},
		Spec: v1alpha1.InstanceSpec{
			Type:             v1alpha1.InstanceTypeLoadBalancer,
			LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
		},
	}
}

type testHarness struct {
	t      *testing.T
	client client.Client
	cache  *scheduler.Cache
	rec    *SchedulerReconciler
	ctx    context.Context
	cancel context.CancelFunc
}

func newTestHarness(t *testing.T, objs ...client.Object) *testHarness {
	t.Helper()
	scheme := fakeScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.Instance{}).
		Build()

	cache := scheduler.NewCacheWithTTL(logr.Discard(), scheduler.DefaultCacheStrategy, 2*time.Second, 100*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = cache.Start(ctx) }()

	rec := &SchedulerReconciler{
		Client:        c,
		EventRecorder: events.NewFakeRecorder(100),
		Cache:         cache,
		bindingBackoff: &wait.Backoff{
			Steps:    3,
			Duration: 5 * time.Millisecond,
			Factor:   1.5,
			Jitter:   0.1,
		},
	}

	return &testHarness{
		t:      t,
		client: c,
		cache:  cache,
		rec:    rec,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (h *testHarness) reconcile(name string) {
	h.t.Helper()
	_, err := h.rec.Reconcile(h.ctx, ctrl.Request{NamespacedName: types.NamespacedName{
		Namespace: "default",
		Name:      name,
	}})
	if err != nil {
		h.t.Fatalf("reconcile %s: %v", name, err)
	}
}

func (h *testHarness) getInstance(name string) *v1alpha1.Instance {
	h.t.Helper()
	inst := &v1alpha1.Instance{}
	if err := h.client.Get(h.ctx, types.NamespacedName{Namespace: "default", Name: name}, inst); err != nil {
		h.t.Fatalf("get instance %s: %v", name, err)
	}
	return inst
}

func waitFor(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

// failingClient wraps the fake client and makes Patch fail for selected
// instances until a counter is exhausted, simulating binding write failures.
type failingClient struct {
	client.Client
	mu           sync.Mutex
	failuresLeft map[types.NamespacedName]int
	patchCalls   map[types.NamespacedName]int
}

func newFailingClient(inner client.Client) *failingClient {
	return &failingClient{
		Client:       inner,
		failuresLeft: make(map[types.NamespacedName]int),
		patchCalls:   make(map[types.NamespacedName]int),
	}
}

func (f *failingClient) injectFailures(key types.NamespacedName, count int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failuresLeft[key] = count
}

func (f *failingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	key := client.ObjectKeyFromObject(obj)
	f.mu.Lock()
	f.patchCalls[key]++
	if f.failuresLeft[key] > 0 {
		f.failuresLeft[key]--
		f.mu.Unlock()
		return fmt.Errorf("simulated binding write failure")
	}
	f.mu.Unlock()
	return f.Client.Patch(ctx, obj, patch, opts...)
}

func (f *failingClient) patchCount(key types.NamespacedName) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.patchCalls[key]
}

func TestReconcileSchedulesOntoLeastUsedNode(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	nodeB := newControllerTestNode("node-b", nil)
	h := newTestHarness(t, nodeA, nodeB)
	h.cache.AddContainer(nodeA)
	h.cache.AddContainer(nodeB)
	// node-a already holds an instance; node-b is empty.
	existing := newControllerTestInstance("default", "existing", nil)
	existing.Spec.NodeRef = &corev1.LocalObjectReference{Name: "node-a"}
	if err := h.cache.AddInstance(existing); err != nil {
		t.Fatal(err)
	}

	inst := newControllerTestInstance("default", "pending", nil)
	if err := h.client.Create(h.ctx, inst); err != nil {
		t.Fatal(err)
	}

	h.reconcile("pending")

	waitFor(t, func() bool {
		return h.getInstance("pending").Spec.NodeRef != nil
	}, "instance to be bound")

	if got := h.getInstance("pending").Spec.NodeRef.Name; got != "node-b" {
		t.Fatalf("expected least-used node-b, got %q", got)
	}
}

func TestBindingFailureReleasesAssumptionAndReschedules(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	h := newTestHarness(t, nodeA)
	h.cache.AddContainer(nodeA)

	inner := h.rec.Client
	failing := newFailingClient(inner)
	h.rec.Client = failing

	inst := newControllerTestInstance("default", "flaky", nil)
	if err := inner.Create(h.ctx, inst); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(inst)
	// First two binding writes fail; subsequent attempts succeed.
	failing.injectFailures(key, 2)

	h.reconcile("flaky")

	waitFor(t, func() bool {
		return h.getInstance("flaky").Spec.NodeRef != nil
	}, "instance eventually bound after retries")

	if got := h.getInstance("flaky").Spec.NodeRef.Name; got != "node-a" {
		t.Fatalf("expected node-a, got %q", got)
	}

	// During the failures the temporary occupancy must have been released each
	// time; at the end exactly one cache entry exists.
	waitFor(t, func() bool {
		return h.cache.NumInstanceStates() == 1
	}, "single cache entry after convergence")
	if failing.patchCount(key) < 3 {
		t.Fatalf("expected at least 3 patch attempts, got %d", failing.patchCount(key))
	}
}

func TestNodeDeletionRebindsAffectedInstance(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	nodeB := newControllerTestNode("node-b", nil)
	h := newTestHarness(t, nodeA, nodeB)
	h.cache.AddContainer(nodeA)
	h.cache.AddContainer(nodeB)

	// An instance already bound to node-a, both in the API and the cache.
	inst := newControllerTestInstance("default", "bound-inst", nil)
	inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: "node-a"}
	if err := h.client.Create(h.ctx, inst); err != nil {
		t.Fatal(err)
	}
	if err := h.cache.AddInstance(inst.DeepCopy()); err != nil {
		t.Fatal(err)
	}

	// Simulate the node delete event: the cache must drop all node-a occupancy
	// and the handler must clear the stale binding and re-queue.
	h.rec.handleNode().Delete(
		context.Background(),
		eventForDelete(nodeA),
		newHandlerQueue(),
	)

	waitFor(t, func() bool {
		return h.getInstance("bound-inst").Spec.NodeRef == nil
	}, "stale node ref cleared after node deletion")

	// node-a occupancy must be zero and absent from snapshots.
	if h.cache.IsNodeAlive("node-a") {
		t.Fatal("node-a must be gone")
	}
	if h.cache.NumInstanceStates() != 0 {
		t.Fatalf("expected zero states on deleted node, got %d", h.cache.NumInstanceStates())
	}

	// The re-queued instance now schedules onto the surviving node.
	h.reconcile("bound-inst")
	waitFor(t, func() bool {
		return h.getInstance("bound-inst").Spec.NodeRef != nil
	}, "instance re-scheduled")
	if got := h.getInstance("bound-inst").Spec.NodeRef.Name; got != "node-b" {
		t.Fatalf("expected re-schedule onto node-b, got %q", got)
	}
}

func TestInstanceDeletedDuringBindingLeavesNoOccupancy(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	h := newTestHarness(t, nodeA)
	h.cache.AddContainer(nodeA)

	inst := newControllerTestInstance("default", "vanishing", nil)
	if err := h.client.Create(h.ctx, inst); err != nil {
		t.Fatal(err)
	}

	h.reconcile("vanishing")
	// The assumption is now in flight.
	waitFor(t, func() bool {
		assumed, _ := h.cache.IsAssumedInstance(inst)
		return assumed
	}, "instance assumed")

	// Delete the instance while binding is in progress.
	if err := h.client.Delete(h.ctx, inst); err != nil {
		t.Fatal(err)
	}
	// The assigned-instance/delete handler path releases occupancy.
	h.rec.handleAssignedInstances().Delete(
		context.Background(),
		eventForDelete(inst),
		newHandlerQueue(),
	)

	waitFor(t, func() bool {
		return h.cache.NumInstanceStates() == 0 && h.cache.NumAssumedInstances() == 0
	}, "no residual occupancy after mid-binding delete")
}

func TestRepeatedReconcileDoesNotDoubleCount(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	nodeB := newControllerTestNode("node-b", nil)
	h := newTestHarness(t, nodeA, nodeB)
	h.cache.AddContainer(nodeA)
	h.cache.AddContainer(nodeB)

	for i := 0; i < 10; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("inst-%d", i), nil)
		if err := h.client.Create(h.ctx, inst); err != nil {
			t.Fatal(err)
		}
		h.reconcile(inst.Name)
		// A duplicate reconcile request while the first is still in flight must
		// not create a second assumption.
		h.reconcile(inst.Name)
	}

	waitFor(t, func() bool {
		total := 0
		for _, n := range h.cache.Snapshot().ListNodes() {
			total += n.NumInstances()
		}
		return total == 10 && h.cache.NumInstanceStates() == 10
	}, "exactly one occupancy per instance")
}

func TestAntiAffinityStillEnforced(t *testing.T) {
	const zoneKey = "zone"
	nodeA := newControllerTestNode("node-a", map[string]string{zoneKey: "z1"})
	nodeB := newControllerTestNode("node-b", map[string]string{zoneKey: "z1"})
	h := newTestHarness(t, nodeA, nodeB)
	h.cache.AddContainer(nodeA)
	h.cache.AddContainer(nodeB)

	antiAffinity := &v1alpha1.Affinity{
		InstanceAntiAffinity: &v1alpha1.InstanceAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1alpha1.InstanceAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"spread": "true"},
					},
					TopologyKey: zoneKey,
				},
			},
		},
	}

	first := newControllerTestInstance("default", "first", map[string]string{"spread": "true"})
	first.Spec.Affinity = antiAffinity
	if err := h.client.Create(h.ctx, first); err != nil {
		t.Fatal(err)
	}
	h.reconcile("first")
	waitFor(t, func() bool { return first.Spec.NodeRef != nil || h.getInstance("first").Spec.NodeRef != nil }, "first scheduled")
	firstNode := h.getInstance("first").Spec.NodeRef.Name

	// Confirm the bound instance in the cache as the informer would.
	boundFirst := h.getInstance("first")
	if err := h.cache.AddInstance(boundFirst.DeepCopy()); err != nil {
		t.Fatal(err)
	}

	second := newControllerTestInstance("default", "second", map[string]string{"spread": "true"})
	second.Spec.Affinity = antiAffinity
	if err := h.client.Create(h.ctx, second); err != nil {
		t.Fatal(err)
	}
	h.reconcile("second")

	// Both nodes share the topology value, so the second must remain unscheduled.
	if got := h.getInstance("second").Spec.NodeRef; got != nil {
		t.Fatalf("anti-affinity violated: second scheduled onto %q (first on %q)", got.Name, firstNode)
	}
}

func TestNodeDeletionConcurrentWithBindingNeverBindsDeletedNode(t *testing.T) {
	nodeA := newControllerTestNode("node-a", nil)
	nodeB := newControllerTestNode("node-b", nil)
	h := newTestHarness(t, nodeA, nodeB)
	h.cache.AddContainer(nodeA)
	h.cache.AddContainer(nodeB)

	const instances = 200
	for i := 0; i < instances; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("race-%d", i), nil)
		if err := h.client.Create(h.ctx, inst); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	// Reconcilers schedule instances and start binding goroutines.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < instances; i++ {
			h.reconcile(fmt.Sprintf("race-%d", i))
		}
	}()

	// Concurrently delete node-a while bindings are in flight.
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(2 * time.Millisecond)
		h.rec.handleNode().Delete(
			context.Background(),
			eventForDelete(nodeA),
			newHandlerQueue(),
		)
	}()
	wg.Wait()

	// After convergence: no instance may reference the deleted node-a.
	waitFor(t, func() bool {
		for i := 0; i < instances; i++ {
			inst := &v1alpha1.Instance{}
			if err := h.client.Get(h.ctx, types.NamespacedName{Namespace: "default", Name: fmt.Sprintf("race-%d", i)}, inst); err != nil {
				continue
			}
			if inst.Spec.NodeRef != nil && inst.Spec.NodeRef.Name == "node-a" {
				return false
			}
		}
		return true
	}, "no instance bound to deleted node-a")

	// And the cache must not hold the deleted node or any occupancy on it.
	if h.cache.IsNodeAlive("node-a") {
		t.Fatal("deleted node must not be alive in the cache")
	}
	for _, n := range h.cache.Snapshot().ListNodes() {
		if n.Node().Name == "node-a" {
			t.Fatal("deleted node must not appear in snapshots")
		}
	}
}

func TestBatchNodeDeletionCountsZeroWithinBudget(t *testing.T) {
	h := newTestHarness(t)
	const nodes = 200
	const perNode = 10
	for nIdx := 0; nIdx < nodes; nIdx++ {
		nodeName := fmt.Sprintf("node-%d", nIdx)
		node := newControllerTestNode(nodeName, nil)
		h.cache.AddContainer(node)
		for i := 0; i < perNode; i++ {
			inst := newControllerTestInstance("default", fmt.Sprintf("%s-i-%d", nodeName, i), nil)
			inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: nodeName}
			if err := h.cache.AddInstance(inst); err != nil {
				t.Fatal(err)
			}
		}
	}

	if got := h.cache.NumInstanceStates(); got != nodes*perNode {
		t.Fatalf("expected %d states, got %d", nodes*perNode, got)
	}

	// Delete half of the nodes and measure the cache convergence time.
	start := time.Now()
	for nIdx := 0; nIdx < nodes/2; nIdx++ {
		nodeName := fmt.Sprintf("node-%d", nIdx)
		if _, err := h.cache.RemoveContainer(newControllerTestNode(nodeName, nil)); err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)

	// The cache-side occupancy release must be effectively instant and well
	// within the 5s operational budget (the rest is API round-trips).
	if elapsed > time.Second {
		t.Fatalf("cache removal of %d nodes took %s, budget is 5s", nodes/2, elapsed)
	}

	if h.cache.NumInstanceStates() != (nodes/2)*perNode {
		t.Fatalf("expected %d remaining states, got %d", (nodes/2)*perNode, h.cache.NumInstanceStates())
	}
	// Affected instances can be re-scheduled: surviving nodes are all snapshot-visible.
	if len(h.cache.Snapshot().ListNodes()) != nodes/2 {
		t.Fatalf("expected %d surviving nodes, got %d", nodes/2, len(h.cache.Snapshot().ListNodes()))
	}
}

// TestScaleTwoHundredInstancesSchedulingBudget mirrors the stated operational
// scale: 200 nodes, 2000 already-bound instances, then 200 pending instances
// that must all obtain bindings within the latency budget.
func TestScaleTwoHundredInstancesSchedulingBudget(t *testing.T) {
	const (
		nodeCount    = 200
		boundCount   = 2000
		pendingCount = 200
		p95Budget    = 3 * time.Second
		p99Budget    = 6 * time.Second
	)

	h := newTestHarness(t)
	for nIdx := 0; nIdx < nodeCount; nIdx++ {
		node := newControllerTestNode(fmt.Sprintf("node-%d", nIdx), map[string]string{"zone": fmt.Sprintf("z%d", nIdx%4)})
		h.cache.AddContainer(node)
	}
	for i := 0; i < boundCount; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("bound-%d", i), nil)
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: fmt.Sprintf("node-%d", i%nodeCount)}
		if err := h.cache.AddInstance(inst); err != nil {
			t.Fatal(err)
		}
	}

	// Create the pending instances in the API and cache state.
	for i := 0; i < pendingCount; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("pending-%d", i), nil)
		if err := h.client.Create(h.ctx, inst); err != nil {
			t.Fatal(err)
		}
	}

	// Drive all reconciles and measure per-instance completion latency, the same
	// way a single-worker controller would process its queue.
	latencies := make([]time.Duration, 0, pendingCount)
	for i := 0; i < pendingCount; i++ {
		name := fmt.Sprintf("pending-%d", i)
		start := time.Now()
		h.reconcile(name)
		waitFor(t, func() bool {
			return h.getInstance(name).Spec.NodeRef != nil
		}, fmt.Sprintf("pending instance %s bound", name))
		latencies = append(latencies, time.Since(start))

		// Simulate the informer watch event that production delivers immediately
		// after the binding patch: confirm the assumption into a bound entry.
		bound := h.getInstance(name)
		if err := h.cache.AddInstance(bound.DeepCopy()); err != nil {
			t.Fatalf("confirm bound instance %s: %v", name, err)
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(pendingCount)*0.95)]
	p99 := latencies[int(float64(pendingCount)*0.99)]
	t.Logf("scale test: P95=%s P99=%s max=%s", p95, p99, latencies[len(latencies)-1])
	if p95 > p95Budget {
		t.Fatalf("P95 %s exceeds budget %s", p95, p95Budget)
	}
	if p99 > p99Budget {
		t.Fatalf("P99 %s exceeds budget %s", p99, p99Budget)
	}

	// Every pending instance must be bound, each exactly once, and the cache
	// must hold at most one entry per instance (<= 1.2x total).
	waitFor(t, func() bool { return h.cache.NumInstanceStates() == boundCount+pendingCount }, "cache converges to one entry per instance")
	if h.cache.NumInstanceStates() > int(float64(boundCount+pendingCount)*1.2) {
		t.Fatalf("cache entries %d exceed 1.2x instance total", h.cache.NumInstanceStates())
	}

	// No node may hold an instance on two different nodes; verify occupancy
	// totals match the bound set.
	total := 0
	for _, n := range h.cache.Snapshot().ListNodes() {
		total += n.NumInstances()
	}
	if total != boundCount+pendingCount {
		t.Fatalf("total occupancy %d != expected %d (double counting)", total, boundCount+pendingCount)
	}
}

// TestCacheEntryBoundAfterRepeatedFailures verifies the <=1.2x cache-entry
// bound after 100 repeated binding failures at full scale.
func TestCacheEntryBoundAfterRepeatedFailures(t *testing.T) {
	const (
		nodes         = 200
		instanceTotal = 2200
		failures      = 100
	)
	cache := scheduler.NewCacheWithTTL(logr.Discard(), scheduler.DefaultCacheStrategy, 100*time.Millisecond, 20*time.Millisecond)
	for nIdx := 0; nIdx < nodes; nIdx++ {
		cache.AddContainer(newControllerTestNode(fmt.Sprintf("node-%d", nIdx), nil))
	}
	// Pre-populate steady-state bound instances.
	for i := 0; i < instanceTotal; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("inst-%d", i), nil)
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: fmt.Sprintf("node-%d", i%nodes)}
		if err := cache.AddInstance(inst); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = cache.Start(ctx) }()

	// Hammer a single instance with repeated failed assumptions.
	target := newControllerTestInstance("default", "flaky-target", nil)
	target.UID = "uid-flaky"
	target.Spec.NodeRef = &corev1.LocalObjectReference{Name: "node-1"}
	for f := 0; f < failures; f++ {
		gen, err := cache.AssumeInstance(target)
		if err != nil {
			t.Fatalf("assume on failure %d: %v", f, err)
		}
		if err := cache.ForgetInstance(target, gen); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, func() bool { return cache.NumAssumedInstances() == 0 }, "failed assumptions reclaimed")

	// Bound entries stay; the repeatedly failed one must not accumulate.
	limit := int(float64(instanceTotal) * 1.2)
	if got := cache.NumInstanceStates(); got > limit {
		t.Fatalf("cache entries %d exceed 1.2x bound (%d)", got, limit)
	}
}

// BenchmarkSelectNode measures the single-decision latency budget
// (snapshot -> selected node) at the stated scale.
func BenchmarkSelectNode(b *testing.B) {
	const nodes = 200
	const boundInstances = 2000
	h := newTestHarness(new(testing.T))
	for nIdx := 0; nIdx < nodes; nIdx++ {
		nodeName := fmt.Sprintf("node-%d", nIdx)
		node := newControllerTestNode(nodeName, map[string]string{"zone": fmt.Sprintf("z%d", nIdx%4)})
		h.cache.AddContainer(node)
	}
	for i := 0; i < boundInstances; i++ {
		nodeName := fmt.Sprintf("node-%d", i%nodes)
		inst := newControllerTestInstance("default", fmt.Sprintf("bound-%d", i), nil)
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: nodeName}
		if err := h.cache.AddInstance(inst); err != nil {
			b.Fatal(err)
		}
	}
	pending := newControllerTestInstance("default", "pending", nil)
	log := logr.Discard()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		node, err := h.rec.SelectNode(log, pending)
		if err != nil {
			b.Fatal(err)
		}
		if node == nil {
			b.Fatal("expected a selected node")
		}
	}
}

// BenchmarkSnapshotUpdate measures snapshot construction cost at scale.
func BenchmarkSnapshotUpdate(b *testing.B) {
	const nodes = 200
	const boundInstances = 2000
	cache := scheduler.NewCache(logr.Discard(), scheduler.DefaultCacheStrategy)
	for nIdx := 0; nIdx < nodes; nIdx++ {
		cache.AddContainer(newControllerTestNode(fmt.Sprintf("node-%d", nIdx), nil))
	}
	for i := 0; i < boundInstances; i++ {
		inst := newControllerTestInstance("default", fmt.Sprintf("bound-%d", i), nil)
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: fmt.Sprintf("node-%d", i%nodes)}
		if err := cache.AddInstance(inst); err != nil {
			b.Fatal(err)
		}
	}
	snap := cache.Snapshot()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap.Update()
	}
}

// --- small helpers to drive controller-runtime handlers in unit tests ---

func newHandlerQueue() workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return workqueue.NewTypedRateLimitingQueueWithConfig(
		workqueue.DefaultTypedControllerRateLimiter[reconcile.Request](),
		workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{Name: "test"},
	)
}

func fakeScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add apinet scheme: %v", err)
	}
	return scheme
}

func eventForDelete(obj client.Object) event.DeleteEvent {
	return event.DeleteEvent{Object: obj}
}
