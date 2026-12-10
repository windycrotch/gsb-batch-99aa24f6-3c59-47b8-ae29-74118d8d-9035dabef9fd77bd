// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func newTestInstance(name, uid, nodeName string) *v1alpha1.Instance {
	inst := &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			UID:       types.UID(uid),
		},
	}
	if nodeName != "" {
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: nodeName}
	}
	return inst
}

func newTestNode(name string) *v1alpha1.Node {
	return &v1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func newTestCache(t *testing.T, ttl, period time.Duration) *Cache {
	t.Helper()
	return NewCacheWithTTL(logr.Discard(), DefaultCacheStrategy, ttl, period)
}

func nodeCount(s *Snapshot, nodeName string) int {
	n, err := s.GetNode(nodeName)
	if err != nil {
		return -1
	}
	return n.NumInstances()
}

func contextWithCancel() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}

func uidFor(g, i int) string {
	return fmt.Sprintf("uid-%d-%d", g, i)
}

func requireEventually(t *testing.T, condition func() bool, waitFor, tick time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(tick)
	}
	t.Fatalf("condition not met within %s: %s", waitFor, msg)
}

func TestAssumeAndForget(t *testing.T) {
	cache := newTestCache(t, time.Second, 50*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	gen, err := cache.AssumeInstance(inst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gen == 0 {
		t.Fatal("expected non-zero generation")
	}

	assumed, err := cache.IsAssumedInstance(inst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !assumed {
		t.Fatal("expected instance to be assumed")
	}

	snap := cache.Snapshot()
	if got := nodeCount(snap, "node-a"); got != 1 {
		t.Fatalf("expected node-a count 1, got %d", got)
	}

	// A failed binding write must be releasable via ForgetInstance.
	if err := cache.ForgetInstance(inst, gen); err != nil {
		t.Fatalf("forget: %v", err)
	}

	assumed, err = cache.IsAssumedInstance(inst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if assumed {
		t.Fatal("expected instance to no longer be assumed")
	}

	snap = cache.Snapshot()
	if got := nodeCount(snap, "node-a"); got != 0 {
		t.Fatalf("expected node-a count 0 after forget, got %d", got)
	}
	if cache.NumInstanceStates() != 0 {
		t.Fatalf("expected 0 states, got %d", cache.NumInstanceStates())
	}
}

func TestForgetIsIdempotentAndGenerationAware(t *testing.T) {
	cache := newTestCache(t, time.Second, 50*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))
	cache.AddContainer(newTestNode("node-b"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	firstGen, err := cache.AssumeInstance(inst)
	if err != nil {
		t.Fatalf("assume: %v", err)
	}

	// Re-assume the same instance onto another node: this must move rather than
	// duplicate the occupancy.
	inst2 := newTestInstance("inst-1", "uid-1", "node-b")
	secondGen, err := cache.AssumeInstance(inst2)
	if err != nil {
		t.Fatalf("re-assume: %v", err)
	}
	if secondGen <= firstGen {
		t.Fatalf("expected newer generation, got %d <= %d", secondGen, firstGen)
	}

	snap := cache.Snapshot()
	if got := nodeCount(snap, "node-a"); got != 0 {
		t.Fatalf("old assumption must be released, got %d", got)
	}
	if got := nodeCount(snap, "node-b"); got != 1 {
		t.Fatalf("new assumption must hold, got %d", got)
	}
	if cache.NumInstanceStates() != 1 {
		t.Fatalf("instance must never be counted twice, got %d states", cache.NumInstanceStates())
	}

	// A stale forget (belonging to the first attempt) must be a no-op.
	if err := cache.ForgetInstance(inst, firstGen); err != nil {
		t.Fatalf("stale forget: %v", err)
	}
	if got := nodeCount(cache.Snapshot(), "node-b"); got != 1 {
		t.Fatalf("stale forget must not touch current assumption, got %d", got)
	}
	if cache.NumAssumedInstances() != 1 {
		t.Fatalf("expected 1 assumed, got %d", cache.NumAssumedInstances())
	}

	// Forgetting an already gone assumption is not an error.
	if err := cache.ForgetInstance(inst2, secondGen); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if err := cache.ForgetInstance(inst2, secondGen); err != nil {
		t.Fatalf("idempotent forget: %v", err)
	}
	if cache.NumInstanceStates() != 0 {
		t.Fatalf("expected 0 states, got %d", cache.NumInstanceStates())
	}
}

func TestAssumeThenBindConfirmsEntry(t *testing.T) {
	cache := newTestCache(t, time.Second, 20*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	gen, err := cache.AssumeInstance(inst)
	if err != nil {
		t.Fatalf("assume: %v", err)
	}

	if err := cache.FinishBinding(inst, gen); err != nil {
		t.Fatalf("finish binding: %v", err)
	}

	// The informer confirms the bound instance via AddInstance.
	bound := newTestInstance("inst-1", "uid-1", "node-a")
	if err := cache.AddInstance(bound); err != nil {
		t.Fatalf("add instance: %v", err)
	}
	if cache.NumAssumedInstances() != 0 {
		t.Fatalf("expected 0 assumed after confirm, got %d", cache.NumAssumedInstances())
	}
	if cache.NumInstanceStates() != 1 {
		t.Fatalf("expected 1 state, got %d", cache.NumInstanceStates())
	}
	if got := nodeCount(cache.Snapshot(), "node-a"); got != 1 {
		t.Fatalf("expected count 1, got %d", got)
	}
}

func TestAssumptionTTLForceRelease(t *testing.T) {
	// TTL of 80ms, sweep every 20ms.
	cache := newTestCache(t, 80*time.Millisecond, 20*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	if _, err := cache.AssumeInstance(inst); err != nil {
		t.Fatalf("assume: %v", err)
	}
	if cache.NumAssumedInstances() != 1 {
		t.Fatalf("expected 1 assumed, got %d", cache.NumAssumedInstances())
	}

	ctx, cancel := contextWithCancel()
	defer cancel()
	go func() { _ = cache.Start(ctx) }()

	select {
	case expired := <-cache.ExpiredInstances():
		if expired.Instance.GetUID() != types.UID("uid-1") {
			t.Fatalf("unexpected expired instance uid %q", expired.Instance.GetUID())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for assumption expiration")
	}

	requireEventually(t, func() bool {
		return cache.NumAssumedInstances() == 0 && cache.NumInstanceStates() == 0
	}, time.Second, 10*time.Millisecond, "TTL sweep must release the assumption")
	if got := nodeCount(cache.Snapshot(), "node-a"); got != 0 {
		t.Fatalf("expected count 0 after TTL release, got %d", got)
	}
}

func TestFinishedAssumptionIsSweptPromptly(t *testing.T) {
	cache := newTestCache(t, time.Hour, 20*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	gen, err := cache.AssumeInstance(inst)
	if err != nil {
		t.Fatalf("assume: %v", err)
	}
	if err := cache.FinishBinding(inst, gen); err != nil {
		t.Fatalf("finish binding: %v", err)
	}

	ctx, cancel := contextWithCancel()
	defer cancel()
	go func() { _ = cache.Start(ctx) }()

	requireEventually(t, func() bool {
		return cache.NumAssumedInstances() == 0 && cache.NumInstanceStates() == 0
	}, time.Second, 10*time.Millisecond, "finished assumption must be swept")
}

func TestRemoveNodeReleasesAllInstances(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	cache.AddContainer(newTestNode("node-a"))
	cache.AddContainer(newTestNode("node-b"))

	if err := cache.AddInstance(newTestInstance("i1", "u1", "node-a")); err != nil {
		t.Fatal(err)
	}
	if err := cache.AddInstance(newTestInstance("i2", "u2", "node-a")); err != nil {
		t.Fatal(err)
	}
	if err := cache.AddInstance(newTestInstance("i3", "u3", "node-b")); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.AssumeInstance(newTestInstance("i4", "u4", "node-a")); err != nil {
		t.Fatal(err)
	}

	affected, err := cache.RemoveContainer(newTestNode("node-a"))
	if err != nil {
		t.Fatalf("remove container: %v", err)
	}

	gotNames := map[string]bool{}
	for _, i := range affected {
		gotNames[i.Name] = true
	}
	for _, want := range []string{"i1", "i2", "i4"} {
		if !gotNames[want] {
			t.Fatalf("expected affected instance %q, got %v", want, gotNames)
		}
	}
	if gotNames["i3"] {
		t.Fatal("instance on another node must not be affected")
	}

	// The deleted node must disappear from snapshots entirely.
	snap := cache.Snapshot()
	if _, err := snap.GetNode("node-a"); err == nil {
		t.Fatal("expected node-a to be gone from snapshot")
	}
	if cache.IsNodeAlive("node-a") {
		t.Fatal("node-a must report not alive")
	}
	if !cache.IsNodeAlive("node-b") {
		t.Fatal("node-b must still be alive")
	}

	// Occupancy on the deleted node is zero; the other node keeps its instance.
	if cache.NumInstanceStates() != 1 {
		t.Fatalf("expected 1 remaining state, got %d", cache.NumInstanceStates())
	}
	if got := nodeCount(snap, "node-b"); got != 1 {
		t.Fatalf("expected node-b count 1, got %d", got)
	}

	// Removing an already-removed node is harmless.
	if _, err := cache.RemoveContainer(newTestNode("node-a")); err != nil {
		t.Fatalf("idempotent remove: %v", err)
	}
}

func TestRemoveInstanceNeverLeavesOccupancy(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	cache.AddContainer(newTestNode("node-a"))

	// Bound instance.
	if err := cache.AddInstance(newTestInstance("bound", "u1", "node-a")); err != nil {
		t.Fatal(err)
	}
	// Assumed (mid-binding) instance.
	assumed := newTestInstance("assumed", "u2", "node-a")
	gen, err := cache.AssumeInstance(assumed)
	if err != nil {
		t.Fatal(err)
	}

	if err := cache.RemoveInstance(assumed); err != nil {
		t.Fatalf("remove assumed: %v", err)
	}
	if err := cache.RemoveInstance(newTestInstance("bound", "u1", "node-a")); err != nil {
		t.Fatalf("remove bound: %v", err)
	}

	if cache.NumInstanceStates() != 0 {
		t.Fatalf("expected 0 states, got %d", cache.NumInstanceStates())
	}
	if cache.NumAssumedInstances() != 0 {
		t.Fatalf("expected 0 assumed, got %d", cache.NumAssumedInstances())
	}
	if got := nodeCount(cache.Snapshot(), "node-a"); got != 0 {
		t.Fatalf("expected count 0, got %d", got)
	}

	// Deleting twice is idempotent and does not panic on container mismatch.
	if err := cache.RemoveInstance(assumed); err != nil {
		t.Fatalf("idempotent remove: %v", err)
	}
	_ = gen
}

func TestNodeDeletedDuringAssumptionCannotBeRebound(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	cache.AddContainer(newTestNode("node-a"))

	inst := newTestInstance("inst-1", "uid-1", "node-a")
	gen, err := cache.AssumeInstance(inst)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cache.RemoveContainer(newTestNode("node-a")); err != nil {
		t.Fatal(err)
	}

	// The binding goroutine checks liveness before writing; the node is gone.
	if cache.IsNodeAlive("node-a") {
		t.Fatal("deleted node must not be alive")
	}

	// FinishBinding / Forget on an assumption already swept by node deletion are
	// safe no-ops.
	if err := cache.FinishBinding(inst, gen); err != nil {
		t.Fatalf("finish binding after node delete: %v", err)
	}
	if err := cache.ForgetInstance(inst, gen); err != nil {
		t.Fatalf("forget after node delete: %v", err)
	}
	if cache.NumInstanceStates() != 0 {
		t.Fatalf("expected 0 states, got %d", cache.NumInstanceStates())
	}
}

func TestSnapshotExcludesRemovedNodes(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	cache.AddContainer(newTestNode("node-a"))
	cache.AddContainer(newTestNode("node-b"))
	if err := cache.AddInstance(newTestInstance("i1", "u1", "node-a")); err != nil {
		t.Fatal(err)
	}

	if _, err := cache.RemoveContainer(newTestNode("node-a")); err != nil {
		t.Fatal(err)
	}

	snap := cache.Snapshot()
	if len(snap.ListNodes()) != 1 {
		t.Fatalf("expected 1 node in snapshot, got %d", len(snap.ListNodes()))
	}
	if _, err := snap.GetNode("node-a"); err == nil {
		t.Fatal("node-a must be absent")
	}
	if _, err := snap.GetNode("node-b"); err != nil {
		t.Fatalf("node-b must be present: %v", err)
	}
}

func TestConcurrentAssumptionsNoDoubleCounting(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	for _, n := range []string{"n1", "n2", "n3", "n4"} {
		cache.AddContainer(newTestNode(n))
	}

	const goroutines = 50
	const iterations = 40
	var wg sync.WaitGroup
	var failMu sync.Mutex
	var failures []string
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				uid := types.UID(uidFor(g, i))
				node := []string{"n1", "n2", "n3", "n4"}[(g+i)%4]
				inst := newTestInstance("inst", string(uid), node)
				gen, err := cache.AssumeInstance(inst)
				if err != nil {
					failMu.Lock()
					failures = append(failures, fmt.Sprintf("assume: %v", err))
					failMu.Unlock()
					return
				}
				if i%2 == 0 {
					_ = cache.ForgetInstance(inst, gen)
				} else {
					_ = cache.FinishBinding(inst, gen)
				}
			}
		}(g)
	}
	wg.Wait()
	if len(failures) != 0 {
		t.Fatalf("unexpected failures: %v", failures[:min(5, len(failures))])
	}

	// Every instance is either forgotten (gone) or finished-but-still-assumed
	// until a sweep; cross-check total occupancy equals the state map size.
	total := 0
	for _, n := range cache.Snapshot().ListNodes() {
		total += n.NumInstances()
	}
	if total != cache.NumInstanceStates() {
		t.Fatalf("occupancy total %d != state map size %d (double counting)", total, cache.NumInstanceStates())
	}
}

func TestReAddNodeAfterDeletion(t *testing.T) {
	cache := newTestCache(t, time.Hour, time.Hour)
	cache.AddContainer(newTestNode("node-a"))
	if _, err := cache.RemoveContainer(newTestNode("node-a")); err != nil {
		t.Fatal(err)
	}
	if cache.IsNodeAlive("node-a") {
		t.Fatal("node should be deleted")
	}

	// A node with the same name re-joining the cluster is a fresh, usable node.
	cache.AddContainer(newTestNode("node-a"))
	if !cache.IsNodeAlive("node-a") {
		t.Fatal("re-added node must be alive")
	}
	if len(cache.Snapshot().ListNodes()) != 1 {
		t.Fatal("expected 1 node after re-add")
	}
}

func TestRepeatedFailuresDoNotLeakEntries(t *testing.T) {
	// Short TTL so even assumptions that are not forgotten are reclaimed.
	cache := newTestCache(t, 40*time.Millisecond, 10*time.Millisecond)
	cache.AddContainer(newTestNode("node-a"))

	const instances = 50
	const failures = 100

	ctx, cancel := contextWithCancel()
	defer cancel()
	go func() { _ = cache.Start(ctx) }()

	for f := 0; f < failures; f++ {
		for i := 0; i < instances; i++ {
			uid := types.UID(uidFor(0, i))
			inst := newTestInstance("inst", string(uid), "node-a")
			gen, err := cache.AssumeInstance(inst)
			if err != nil {
				t.Fatalf("assume on failure %d: %v", f, err)
			}
			// Simulate a failed binding: forget immediately.
			if err := cache.ForgetInstance(inst, gen); err != nil {
				t.Fatalf("forget: %v", err)
			}
		}
	}

	requireEventually(t, func() bool {
		return cache.NumInstanceStates() == 0
	}, 2*time.Second, 20*time.Millisecond, "no entries may leak after repeated failures")

	if cache.NumInstanceStates() > instances {
		t.Fatalf("cache entries %d exceed live instance count %d", cache.NumInstanceStates(), instances)
	}
}
