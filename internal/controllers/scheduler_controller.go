// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	"github.com/ironcore-dev/ironcore-net/internal/controllers/scheduler"
	"github.com/ironcore-dev/ironcore-net/internal/nodeaffinity"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	outOfCapacity = "OutOfCapacity"

	// bindingRetryBackoff bounds retries of a single binding write attempt.
	bindingRetryBackoff = 200 * time.Millisecond
	bindingRetrySteps   = 5

	// requeueAfterFailedBinding is how long an instance waits before another
	// scheduling attempt after a failed binding write. The work queue
	// de-duplicates the key.
	requeueAfterFailedBinding = 1 * time.Second
)

type SchedulerReconciler struct {
	client.Client
	events.EventRecorder
	Cache *scheduler.Cache

	snapshot *scheduler.Snapshot

	// bindingBackoff optionally overrides the binding write retry parameters.
	// Tests use a short backoff; production uses the default.
	bindingBackoff *wait.Backoff

	// queue is the controller's own rate-limiting work queue. It is captured when
	// the controller is built so asynchronous events (binding failures, TTL
	// expirations) can re-queue instance keys. The queue de-duplicates keys, so
	// repeated notifications can never create duplicate scheduling work.
	queue workqueue.TypedRateLimitingInterface[reconcile.Request]
}

//+kubebuilder:rbac:groups=core.apinet.ironcore.dev,resources=instances,verbs=get;list;watch;update;patch
//+kubebuilder:rbac:groups=core.apinet.ironcore.dev,resources=nodes,verbs=get;list;watch

func (r *SchedulerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	instance := &v1alpha1.Instance{}
	if err := r.Get(ctx, req.NamespacedName, instance); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if r.skipSchedule(log, instance) {
		log.V(1).Info("Skipping scheduling for instance")
		return ctrl.Result{}, nil
	}

	return r.reconcileExists(ctx, log, instance)
}

func (r *SchedulerReconciler) skipSchedule(log logr.Logger, instance *v1alpha1.Instance) bool {
	if !instance.DeletionTimestamp.IsZero() {
		return true
	}

	isAssumed, err := r.Cache.IsAssumedInstance(instance)
	if err != nil {
		log.Error(err, "Error checking whether instance has been assumed")
		return false
	}
	return isAssumed
}

func (r *SchedulerReconciler) updateSnapshot() {
	if r.snapshot == nil {
		r.snapshot = r.Cache.Snapshot()
	} else {
		r.snapshot.Update()
	}
}

// parsedAffinity holds the parsed constraints of a single scheduling decision
// so selectors are built once instead of once per candidate node.
type parsedAffinity struct {
	nodeAffinity nodeaffinity.RequiredNodeAffinity

	// incoming terms are the anti-affinity terms of the instance being scheduled.
	incomingAntiAffinityTerms []parsedAntiAffinityTerm
	// existingTerms are the distinct anti-affinity terms declared by instances
	// already placed on candidate nodes.
	existingAntiAffinityTerms []parsedAntiAffinityTerm

	topologyConstraints []topologySpreadConstraint
}

type parsedAntiAffinityTerm struct {
	selector    labels.Selector
	topologyKey string
}

func parseAntiAffinityTerms(terms []v1alpha1.InstanceAffinityTerm) ([]parsedAntiAffinityTerm, error) {
	parsed := make([]parsedAntiAffinityTerm, 0, len(terms))
	for i := range terms {
		term := &terms[i]
		sel, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
		if err != nil {
			return nil, err
		}
		parsed = append(parsed, parsedAntiAffinityTerm{
			selector:    sel,
			topologyKey: term.TopologyKey,
		})
	}
	return parsed, nil
}

func (r *SchedulerReconciler) buildParsedAffinity(inst *v1alpha1.Instance, nodes []*scheduler.ContainerInfo) (parsedAffinity, error) {
	pa := parsedAffinity{
		nodeAffinity: nodeaffinity.GetRequiredNodeAffinity(inst),
	}

	if inst.Spec.Affinity != nil && inst.Spec.Affinity.InstanceAntiAffinity != nil {
		terms, err := parseAntiAffinityTerms(inst.Spec.Affinity.InstanceAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
		if err != nil {
			return pa, err
		}
		pa.incomingAntiAffinityTerms = terms
	}

	// Collect the distinct anti-affinity terms of already placed instances in
	// the instance's namespace once, instead of re-parsing them per node.
	seenTerms := make(map[string]struct{})
	for _, n := range nodes {
		for _, i := range n.Instances() {
			existingInst := i.Instance()
			if existingInst.Namespace != inst.Namespace {
				continue
			}
			if existingInst.Spec.Affinity == nil || existingInst.Spec.Affinity.InstanceAntiAffinity == nil {
				continue
			}
			terms, err := parseAntiAffinityTerms(existingInst.Spec.Affinity.InstanceAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
			if err != nil {
				return pa, err
			}
			for _, t := range terms {
				key := t.topologyKey + "\x00" + t.selector.String()
				if _, ok := seenTerms[key]; ok {
					continue
				}
				seenTerms[key] = struct{}{}
				pa.existingAntiAffinityTerms = append(pa.existingAntiAffinityTerms, t)
			}
		}
	}

	if len(inst.Spec.TopologySpreadConstraints) > 0 {
		constraints, err := buildTopologySpreadConstraints(inst.Spec.TopologySpreadConstraints)
		if err != nil {
			return pa, err
		}
		pa.topologyConstraints = constraints
	}

	return pa, nil
}

func (r *SchedulerReconciler) nodeMatchesAffinity(
	log logr.Logger,
	inst *v1alpha1.Instance,
	nodeInfo *scheduler.ContainerInfo,
	pa *parsedAffinity,
) bool {
	if inst.Spec.Affinity != nil && inst.Spec.Affinity.NodeAffinity != nil {
		ok, err := pa.nodeAffinity.Match(nodeInfo.Node())
		if err != nil {
			log.Info("Node affinity match error", "Error", err)
			return false
		}
		if !ok {
			return false
		}
	}

	// Incoming anti-affinity: an existing instance on this node matches one of
	// the new instance's terms.
	for _, term := range pa.incomingAntiAffinityTerms {
		if _, ok := nodeInfo.Node().Labels[term.topologyKey]; !ok {
			continue
		}
		for _, i := range nodeInfo.Instances() {
			existingInst := i.Instance()
			if existingInst.Namespace != inst.Namespace {
				continue
			}
			if term.selector.Matches(labels.Set(existingInst.Labels)) {
				return false
			}
		}
	}

	// Existing anti-affinity: an instance already on the node has a term that
	// selects the instance being scheduled.
	for _, term := range pa.existingAntiAffinityTerms {
		if _, ok := nodeInfo.Node().Labels[term.topologyKey]; !ok {
			continue
		}
		if term.selector.Matches(labels.Set(inst.Labels)) {
			return false
		}
	}

	return true
}

// topologyPair is a topology key/value bucket used for spread calculations.
type topologyPair struct {
	key   string
	value string
}

type criticalPath struct {
	value string
	count int
}

func (r *SchedulerReconciler) nodeMatchesTopology(
	inst *v1alpha1.Instance,
	nodeInfo *scheduler.ContainerInfo,
	constraints []topologySpreadConstraint,
	tpCounts map[topologyPair]int,
	minCounts map[string]int,
) bool {
	if len(constraints) == 0 {
		return true
	}

	node := nodeInfo.Node()
	if !nodeLabelsMatchSpreadConstraints(node.Labels, constraints) {
		return false
	}

	for _, c := range constraints {
		tpVal := node.Labels[c.TopologyKey]
		selfCount := 0
		if c.Selector.Matches(labels.Set(inst.Labels)) {
			selfCount = 1
		}

		matchCount := tpCounts[topologyPair{key: c.TopologyKey, value: tpVal}]
		skew := matchCount + selfCount - minCounts[c.TopologyKey]
		if skew > int(c.MaxSkew) {
			return false
		}
	}
	return true
}

// topologySpreadConstraint is an internal version for v1.TopologySpreadConstraint
// and where the selector is parsed.
type topologySpreadConstraint struct {
	MaxSkew     int32
	TopologyKey string
	Selector    labels.Selector
	MinDomains  int32
}

// nodeLabelsMatchSpreadConstraints checks if ALL topology keys in spread Constraints are present in node labels.
func nodeLabelsMatchSpreadConstraints(nodeLabels map[string]string, constraints []topologySpreadConstraint) bool {
	for _, c := range constraints {
		if _, ok := nodeLabels[c.TopologyKey]; !ok {
			return false
		}
	}
	return true
}

func buildTopologySpreadConstraint(constraint *v1alpha1.TopologySpreadConstraint) (*topologySpreadConstraint, error) {
	sel, err := metav1.LabelSelectorAsSelector(constraint.LabelSelector)
	if err != nil {
		return nil, err
	}

	return &topologySpreadConstraint{
		MaxSkew:     constraint.MaxSkew,
		TopologyKey: constraint.TopologyKey,
		Selector:    sel,
		MinDomains:  1,
	}, nil
}

func buildTopologySpreadConstraints(constraints []v1alpha1.TopologySpreadConstraint) ([]topologySpreadConstraint, error) {
	var res []topologySpreadConstraint
	for i := range constraints {
		constraint := &constraints[i]
		c, err := buildTopologySpreadConstraint(constraint)
		if err != nil {
			return nil, err
		}

		res = append(res, *c)
	}
	return res, nil
}

func countInstancesMatchSelector(instInfos []*scheduler.InstanceInfo, selector labels.Selector, namespace string) int {
	if selector.Empty() {
		return 0
	}
	count := 0
	for _, i := range instInfos {
		if !i.Instance().DeletionTimestamp.IsZero() || i.Instance().Namespace != namespace {
			continue
		}
		if selector.Matches(labels.Set(i.Instance().Labels)) {
			count++
		}
	}
	return count
}

// SelectNode runs the filter chain over a fresh snapshot and returns the
// eligible node with the fewest instances. All affinity, anti-affinity and
// topology constraints are honored; among the surviving nodes the least-used
// node wins. It returns nil when no node fits.
func (r *SchedulerReconciler) SelectNode(
	log logr.Logger,
	inst *v1alpha1.Instance,
) (*v1alpha1.Node, error) {
	r.updateSnapshot()
	nodes := r.snapshot.ListNodes()
	if len(nodes) == 0 {
		return nil, nil
	}

	pa, err := r.buildParsedAffinity(inst, nodes)
	if err != nil {
		return nil, err
	}

	// Pre-compute topology spread counts once per decision.
	tpCounts := make(map[topologyPair]int)
	minCounts := make(map[string]int)
	if len(pa.topologyConstraints) > 0 {
		criticalPaths := make(map[string]criticalPath)
		for _, n := range nodes {
			node := n.Node()
			if !nodeLabelsMatchSpreadConstraints(node.Labels, pa.topologyConstraints) {
				continue
			}
			for _, c := range pa.topologyConstraints {
				pair := topologyPair{key: c.TopologyKey, value: node.Labels[c.TopologyKey]}
				tpCounts[pair] += countInstancesMatchSelector(n.Instances(), c.Selector, inst.Namespace)
			}
		}
		for pair, count := range tpCounts {
			cur, ok := criticalPaths[pair.key]
			if ok && cur.count < count {
				continue
			}
			criticalPaths[pair.key] = criticalPath{value: pair.value, count: count}
		}
		for k, cp := range criticalPaths {
			minCounts[k] = cp.count
		}
	}

	var minUsedNode *scheduler.ContainerInfo
	for _, nodeInfo := range nodes {
		if !r.nodeMatchesAffinity(log, inst, nodeInfo, &pa) {
			continue
		}
		if !r.nodeMatchesTopology(inst, nodeInfo, pa.topologyConstraints, tpCounts, minCounts) {
			continue
		}
		if minUsedNode == nil || nodeInfo.NumInstances() < minUsedNode.NumInstances() {
			minUsedNode = nodeInfo
		}
	}

	if minUsedNode == nil {
		return nil, nil
	}
	return minUsedNode.Node(), nil
}

func (r *SchedulerReconciler) reconcileExists(
	ctx context.Context,
	log logr.Logger,
	inst *v1alpha1.Instance,
) (ctrl.Result, error) {
	selectedNode, err := r.SelectNode(log, inst)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting nodes for instance: %w", err)
	}
	if selectedNode == nil {
		r.Eventf(inst, nil, corev1.EventTypeNormal, outOfCapacity, "Scheduling", "No nodes available to schedule %s/%s on", inst.Namespace, inst.Name)
		return ctrl.Result{}, nil
	}

	log.Info("Determined node to schedule on",
		"NodeName", selectedNode.Name,
	)

	log.V(1).Info("Assuming instance to be on node")
	assumed := inst.DeepCopy()
	generation, err := r.assume(assumed, selectedNode.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	log.V(1).Info("Running binding asynchronously")
	go r.bindingCycle(log, assumed, generation)
	return ctrl.Result{}, nil
}

func (r *SchedulerReconciler) assume(assumed *v1alpha1.Instance, nodeName string) (int64, error) {
	assumed.Spec.NodeRef = &corev1.LocalObjectReference{Name: nodeName}
	return r.Cache.AssumeInstance(assumed.DeepCopy())
}

// bindingCycle performs the binding write and converges the cache regardless
// of the outcome:
//   - success: the informer's add/update event turns the assumption into a
//     bound entry;
//   - failure: the temporary occupancy is forgotten immediately so the
//     instance can be scheduled again;
//   - the target node disappeared: the occupancy is forgotten and no write
//     against a deleted node is attempted;
//   - the TTL sweep or an instance delete already released the entry: all
//     cache calls are generation-aware no-ops, so nothing is resurrected.
func (r *SchedulerReconciler) bindingCycle(log logr.Logger, assumedInstance *v1alpha1.Instance, generation int64) {
	if err := r.bind(log, assumedInstance, generation); err != nil {
		log.Error(err, "Error binding instance, releasing temporary occupancy")
		if err := r.Cache.ForgetInstance(assumedInstance, generation); err != nil {
			log.Error(err, "Error forgetting instance")
		}
		r.enqueue(assumedInstance)
	}
}

func (r *SchedulerReconciler) bind(
	log logr.Logger,
	assumed *v1alpha1.Instance,
	generation int64,
) error {
	defer func() {
		if err := r.Cache.FinishBinding(assumed, generation); err != nil {
			log.Error(err, "Error finishing cache binding")
		}
	}()

	nodeName := assumed.Spec.NodeRef.Name
	ctx := context.Background()

	backoff := wait.Backoff{
		Steps:    bindingRetrySteps,
		Duration: bindingRetryBackoff,
		Factor:   2.0,
		Jitter:   0.1,
	}
	if r.bindingBackoff != nil {
		backoff = *r.bindingBackoff
	}

	// Hold the node's binding lock across every liveness check and write attempt
	// so node deletion cannot interleave: RemoveContainer takes the same lock,
	// guaranteeing the node either still exists for the whole write or is gone
	// before this cycle starts.
	nodeLock := r.Cache.AcquireNodeLock(nodeName)
	defer nodeLock.Unlock()

	return retry.OnError(backoff, func(err error) bool {
		// Retry transient API/server errors only while the target node still
		// exists. A deleted node or a superseded assumption stops retries at once.
		return r.Cache.IsNodeAlive(nodeName)
	}, func() error {
		// Re-check under the freshest state right before every write: a node
		// deletion concurrent with this binding must make the write impossible.
		if !r.Cache.IsNodeAlive(nodeName) {
			return fmt.Errorf("node %q was deleted before instance %s could be bound", nodeName, klog.KObj(assumed))
		}

		latest := &v1alpha1.Instance{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(assumed), latest); err != nil {
			if client.IgnoreNotFound(err) == nil {
				// Instance was deleted while binding: nothing to bind, and the
				// delete handler already (or will) release the occupancy.
				return fmt.Errorf("instance %s was deleted before binding", klog.KObj(assumed))
			}
			return err
		}
		if !latest.DeletionTimestamp.IsZero() || latest.Spec.NodeRef != nil {
			// Deleting or already bound elsewhere; do not fight another writer.
			return fmt.Errorf("instance %s is deleting or already bound", klog.KObj(assumed))
		}

		base := latest.DeepCopy()
		target := latest.DeepCopy()
		target.Spec.NodeRef = &corev1.LocalObjectReference{Name: nodeName}
		if err := r.Patch(ctx, target, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("error patching instance: %w", err)
		}
		return nil
	})
}

// enqueue re-queues an instance key. The controller-runtime work queue
// de-duplicates keys, so repeated notifications for the same instance can never
// produce duplicate scheduling work.
func (r *SchedulerReconciler) enqueue(instance *v1alpha1.Instance) {
	if r.queue == nil {
		return
	}
	r.queue.AddAfter(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(instance)}, requeueAfterFailedBinding)
}

func (r *SchedulerReconciler) instanceNotAssignedPredicate() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		instance := obj.(*v1alpha1.Instance)
		return instance.Spec.NodeRef == nil
	})
}

func (r *SchedulerReconciler) handleNode() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			node := evt.Object.(*v1alpha1.Node)
			log := ctrl.LoggerFrom(ctx)

			r.Cache.AddContainer(node)

			// A new node may unblock pending instances; list the unscheduled
			// ones and enqueue them.
			instanceList := &v1alpha1.InstanceList{}
			if err := r.List(ctx, instanceList); err != nil {
				log.Error(err, "Error listing instances")
				return
			}

			for i := range instanceList.Items {
				instance := &instanceList.Items[i]
				if !instance.DeletionTimestamp.IsZero() {
					continue
				}
				if instance.Spec.NodeRef != nil {
					continue
				}

				queue.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(instance)})
			}
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldNode := evt.ObjectOld.(*v1alpha1.Node)
			newNode := evt.ObjectNew.(*v1alpha1.Node)
			r.Cache.UpdateContainer(oldNode, newNode)
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			node := evt.Object.(*v1alpha1.Node)
			log := ctrl.LoggerFrom(ctx)

			// Atomically remove the node and every instance occupancy it held.
			// The cache call returns the affected instances so their bindings can
			// be cleared and they can re-enter scheduling.
			affected, err := r.Cache.RemoveContainer(node)
			if err != nil {
				log.Error(err, "Error removing container from cache")
			}

			for i := range affected {
				instance := affected[i]

				// Clear the stale node binding on the API object so the instance
				// becomes an unassigned, schedulable object again.
				latest := &v1alpha1.Instance{}
				if err := r.Get(ctx, client.ObjectKeyFromObject(instance), latest); err != nil {
					if client.IgnoreNotFound(err) == nil {
						continue
					}
					log.Error(err, "Error getting instance after node deletion", "Instance", klog.KObj(instance))
					queue.AddAfter(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(instance)}, requeueAfterFailedBinding)
					continue
				}
				if !latest.DeletionTimestamp.IsZero() || latest.Spec.NodeRef == nil {
					continue
				}
				if latest.Spec.NodeRef.Name != node.Name {
					// Already moved to another node; leave it alone.
					continue
				}

				base := latest.DeepCopy()
				latest.Spec.NodeRef = nil
				if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
					log.Error(err, "Error clearing node ref of instance after node deletion",
						"Instance", klog.KObj(instance))
				}
				// Re-queue; the unassigned watch will also fire, but the queue
				// de-duplicates the key.
				queue.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(instance)})
			}
		},
	}
}

func (r *SchedulerReconciler) isInstanceAssigned() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		instance := obj.(*v1alpha1.Instance)
		return instance.Spec.NodeRef != nil
	})
}

func (r *SchedulerReconciler) handleAssignedInstances() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			if err := r.Cache.AddInstance(instance); err != nil {
				log.Error(err, "Error adding instance to cache")
			}
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldInstance := evt.ObjectOld.(*v1alpha1.Instance)
			newInstance := evt.ObjectNew.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			// Only add or update are possible - node updates are not allowed by admission.
			oldInstanceAssigned := oldInstance.Spec.NodeRef != nil
			newInstanceAssigned := newInstance.Spec.NodeRef != nil

			switch {
			case oldInstanceAssigned && newInstanceAssigned:
				if err := r.Cache.UpdateInstance(oldInstance, newInstance); err != nil {
					log.Error(err, "Error updating instance in cache")
				}
			case !oldInstanceAssigned && newInstanceAssigned:
				if err := r.Cache.AddInstance(newInstance); err != nil {
					log.Error(err, "Error adding instance to cache")
				}
			}
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			// Deleting an instance - including one mid-binding - must never leave
			// occupancy behind.
			if err := r.Cache.RemoveInstance(instance); err != nil {
				log.Error(err, "Error removing instance from cache")
			}
		},
	}
}

func (r *SchedulerReconciler) handleUnassignedInstance() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			queue.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(instance)})
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldInstance := evt.ObjectOld.(*v1alpha1.Instance)
			newInstance := evt.ObjectNew.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			if oldInstance.ResourceVersion == newInstance.ResourceVersion {
				return
			}

			isAssumed, err := r.Cache.IsAssumedInstance(newInstance)
			if err != nil {
				log.Error(err, "Error checking whether instance is assumed", "Instance", klog.KObj(newInstance))
			}
			if isAssumed {
				return
			}

			queue.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(newInstance)})
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			// An unassigned instance can still be mid-binding (assumed). Its
			// deletion must release the temporary occupancy.
			if err := r.Cache.RemoveInstance(instance); err != nil {
				log.Error(err, "Error removing unassigned instance from cache")
			}
		},
	}
}

// drainExpiredAssumptions re-queues instances whose assumptions the cache had
// to force-release after the binding TTL, guaranteeing every temporarily
// occupied instance is eventually scheduled again.
func (r *SchedulerReconciler) drainExpiredAssumptions(ctx context.Context) {
	log := ctrl.LoggerFrom(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case expired := <-r.Cache.ExpiredInstances():
			log.V(1).Info("Re-queueing instance whose binding assumption expired",
				"Instance", klog.KObj(expired.Instance))
			r.enqueue(expired.Instance)
		}
	}
}

// expirationRunnable wires the cache expiration channel into the controller.
type expirationRunnable struct{ r *SchedulerReconciler }

func (e expirationRunnable) Start(ctx context.Context) error {
	e.r.drainExpiredAssumptions(ctx)
	return nil
}

func (r *SchedulerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.Add(expirationRunnable{r}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{
			// Only a single concurrent reconcile since it is serialized on the scheduling algorithm's node fitting.
			MaxConcurrentReconciles: 1,
			// Capture the controller's own work queue so asynchronous events
			// (binding failures, TTL expirations) can re-queue instance keys
			// through the same de-duplicating queue the watch handlers use.
			NewQueue: func(controllerName string, rateLimiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
				q := workqueue.NewTypedRateLimitingQueueWithConfig(rateLimiter, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{
					Name: controllerName,
				})
				r.queue = q
				return q
			},
		}).
		Named("instance-scheduler").
		Watches(
			&v1alpha1.Instance{},
			r.handleUnassignedInstance(),
			builder.WithPredicates(
				r.instanceNotAssignedPredicate(),
			),
		).
		Watches(
			&v1alpha1.Instance{},
			r.handleAssignedInstances(),
			builder.WithPredicates(
				r.isInstanceAssigned(),
			),
		).
		Watches(
			&v1alpha1.Node{},
			r.handleNode(),
		).
		Complete(r)
}
