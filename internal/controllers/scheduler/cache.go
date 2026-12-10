// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
)

type CacheStrategy interface {
	Key(instance *v1alpha1.Instance) (types.UID, error)
	ContainerKey(instance *v1alpha1.Instance) string
}

type defaultCacheStrategy struct{}

var DefaultCacheStrategy CacheStrategy = defaultCacheStrategy{}

func (defaultCacheStrategy) Key(instance *v1alpha1.Instance) (types.UID, error) {
	uid := instance.GetUID()
	if uid == "" {
		return "", fmt.Errorf("instance has no UID")
	}
	return uid, nil
}

func (defaultCacheStrategy) ContainerKey(instance *v1alpha1.Instance) string {
	return instance.Spec.NodeRef.Name
}

type InstanceInfo struct {
	instance *v1alpha1.Instance
}

func (i *InstanceInfo) Instance() *v1alpha1.Instance {
	return i.instance
}

type ContainerInfo struct {
	node      *v1alpha1.Node
	instances map[types.UID]*InstanceInfo
}

func newNodeInfo() *ContainerInfo {
	return &ContainerInfo{
		instances: make(map[types.UID]*InstanceInfo),
	}
}

func (n *ContainerInfo) Node() *v1alpha1.Node {
	return n.node
}

func (n *ContainerInfo) NumInstances() int {
	return len(n.instances)
}

func (n *ContainerInfo) Instances() []*InstanceInfo {
	return slices.Collect(maps.Values(n.instances))
}

func (n *ContainerInfo) shallowCopy() *ContainerInfo {
	return &ContainerInfo{
		node:      n.node,
		instances: maps.Clone(n.instances),
	}
}

type instanceState struct {
	instance *v1alpha1.Instance
	// assumeGeneration is incremented on every AssumeInstance call. The binding
	// cycle carries the generation it observed so that a binding belonging to a
	// stale scheduling attempt can never confirm a newer assumption.
	assumeGeneration int64
	// assumedAt records when the current assumption was made. An assumption whose
	// binding does not complete within the configured TTL is force-released, so a
	// stuck or failed binding write can never hold the temporary occupancy forever.
	assumedAt time.Time
	// bindingFinished marks whether the binding write has reported back.
	bindingFinished bool
}

const (
	// defaultAssumeTTL bounds how long a temporary (assumed) occupancy may remain
	// in the cache without a completed binding write.
	defaultAssumeTTL = 30 * time.Second
	// defaultCleanupPeriod is how often the cache sweeps expired assumptions.
	defaultCleanupPeriod = 1 * time.Second
)

// ExpiredInstance is an assumption that had to be force-released because the
// binding write did not complete in time. The scheduler must re-queue the
// instance so it gets scheduled again.
type ExpiredInstance struct {
	Instance   *v1alpha1.Instance
	Generation int64
}

func NewCache(log logr.Logger, strategy CacheStrategy) *Cache {
	return NewCacheWithTTL(log, strategy, defaultAssumeTTL, defaultCleanupPeriod)
}

func NewCacheWithTTL(log logr.Logger, strategy CacheStrategy, assumeTTL, cleanupPeriod time.Duration) *Cache {
	if assumeTTL <= 0 {
		assumeTTL = defaultAssumeTTL
	}
	if cleanupPeriod <= 0 {
		cleanupPeriod = defaultCleanupPeriod
	}
	return &Cache{
		log:              log,
		assumedInstances: sets.New[types.UID](),
		instanceStates:   make(map[types.UID]*instanceState),
		nodes:            make(map[string]*ContainerInfo),
		nodeLocks:        make(map[string]*sync.Mutex),
		strategy:         strategy,
		assumeTTL:        assumeTTL,
		cleanupPeriod:    cleanupPeriod,
		expirationCh:     make(chan ExpiredInstance, 1024),
	}
}

type Cache struct {
	mu sync.RWMutex

	log logr.Logger

	assumedInstances sets.Set[types.UID]
	instanceStates   map[types.UID]*instanceState
	nodes            map[string]*ContainerInfo

	strategy CacheStrategy

	assumeTTL     time.Duration
	cleanupPeriod time.Duration

	// generation is monotonically increased for every AssumeInstance call.
	generation int64

	// nodeLocks serializes binding writes against deletion of the same node.
	// Each lock is held across the liveness check and the binding patch, so a
	// node deletion either fully precedes or fully follows any binding write;
	// bindings to different nodes remain fully concurrent.
	nodeLocks map[string]*sync.Mutex

	// expirationCh receives assumptions that had to be released after the TTL.
	expirationCh chan ExpiredInstance
}

type Snapshot struct {
	cache *Cache

	nodes     map[string]*ContainerInfo
	nodesList []*ContainerInfo
}

func (s *Snapshot) Update() {
	s.cache.mu.RLock()
	defer s.cache.mu.RUnlock()

	s.nodes = make(map[string]*ContainerInfo, len(s.cache.nodes))
	s.nodesList = make([]*ContainerInfo, 0, len(s.cache.nodes))
	for key, node := range s.cache.nodes {
		if node.node == nil {
			// A node that has been removed from the cluster must never be offered
			// to scheduling decisions.
			continue
		}

		node := node.shallowCopy()
		s.nodes[key] = node
		s.nodesList = append(s.nodesList, node)
	}
}

func (s *Snapshot) NumNodes() int {
	return len(s.nodesList)
}

func (s *Snapshot) ListNodes() []*ContainerInfo {
	return s.nodesList
}

func (s *Snapshot) GetNode(name string) (*ContainerInfo, error) {
	node, ok := s.nodes[name]
	if !ok {
		return nil, fmt.Errorf("node %q not found", name)
	}
	return node, nil
}

func (c *Cache) Snapshot() *Snapshot {
	snapshot := &Snapshot{cache: c}
	snapshot.Update()
	return snapshot
}

// ExpiredInstances returns the channel on which force-released assumptions are
// reported. Consumers should re-queue the reported instances for scheduling.
func (c *Cache) ExpiredInstances() <-chan ExpiredInstance {
	return c.expirationCh
}

func (c *Cache) IsAssumedInstance(instance *v1alpha1.Instance) (bool, error) {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return false, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.assumedInstances.Has(key), nil
}

// AssumeInstance reserves temporary occupancy for an instance on the node its
// NodeRef points at. It is idempotent with respect to in-flight assumptions:
// re-assuming the same instance moves a single occupancy entry to the new node
// instead of counting the instance twice, and a fresh generation invalidates
// any binding attempt still running for the previous assumption.
func (c *Cache) AssumeInstance(instance *v1alpha1.Instance) (int64, error) {
	log := c.log.WithValues("Instance", klog.KObj(instance))
	key, err := c.strategy.Key(instance)
	if err != nil {
		return 0, err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	if currState, ok := c.instanceStates[key]; ok && !c.assumedInstances.Has(key) {
		return 0, fmt.Errorf("instance %s(%v) is already bound in the cache, so can't be assumed", key, klog.KObj(instance))
	} else if ok {
		// Re-assumption of an instance that is still in flight: release the old
		// temporary occupancy first so the instance is never counted on two nodes.
		log.V(5).Info("Replacing existing in-flight assumption")
		c.removeInstanceLocked(log, key, currState.instance)
	}

	generation := c.assumeInstanceLocked(key, instance)
	return generation, nil
}

// ForgetInstance releases the temporary occupancy of an in-flight assumption
// after a failed binding write. It never returns an error for an instance that
// is no longer assumed (e.g. the TTL sweep or an instance delete already
// released it), so callers can always invoke it on a failed binding path.
func (c *Cache) ForgetInstance(instance *v1alpha1.Instance, generation int64) error {
	log := c.log.WithValues("Instance", klog.KObj(instance))
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	currState, ok := c.instanceStates[key]
	if !ok || !c.assumedInstances.Has(key) {
		// Already released (TTL sweep, instance deletion, node deletion, or a
		// newer re-assumption): nothing to do, and this must not be an error.
		log.V(5).Info("Instance assumption already released, nothing to forget")
		return nil
	}

	if currState.assumeGeneration != generation {
		// A newer scheduling attempt owns this instance now; leave its occupancy
		// untouched.
		log.V(5).Info("Ignoring forget for stale assumption generation",
			"StaleGeneration", generation, "CurrentGeneration", currState.assumeGeneration)
		return nil
	}

	c.removeInstanceLocked(log, key, currState.instance)
	return nil
}

// FinishBinding marks the binding write of an assumption as finished. Only the
// owner of the current assumption generation may mark it. The periodic sweep
// removes finished assumptions once the informer confirms the bound instance.
func (c *Cache) FinishBinding(instance *v1alpha1.Instance, generation int64) error {
	log := c.log.WithValues("Instance", klog.KObj(instance))
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	log.V(5).Info("Finished binding for instance, can be expired")
	currState, ok := c.instanceStates[key]
	if ok && c.assumedInstances.Has(key) && currState.assumeGeneration == generation {
		currState.bindingFinished = true
	}
	return nil
}

func (c *Cache) AddContainer(node *v1alpha1.Node) {
	c.mu.Lock()
	defer c.mu.Unlock()

	n, ok := c.nodes[node.Name]
	if !ok {
		n = newNodeInfo()
		c.nodes[node.Name] = n
	}
	n.node = node
}

func (c *Cache) UpdateContainer(_, newNode *v1alpha1.Node) {
	c.mu.Lock()
	defer c.mu.Unlock()

	n, ok := c.nodes[newNode.Name]
	if !ok {
		n = newNodeInfo()
		c.nodes[newNode.Name] = n
	}
	n.node = newNode
}

// RemoveContainer removes a node from scheduling. All instances still carried
// by the node are released from the cache and returned so the scheduler can
// clear their node bindings and re-queue them. The node itself is removed
// immediately, so no scheduling decision can ever select it afterwards and no
// in-flight binding can confirm against it.
func (c *Cache) RemoveContainer(node *v1alpha1.Node) ([]*v1alpha1.Instance, error) {
	log := c.log.WithValues("Node", klog.KObj(node))

	// Acquire the node's binding lock before touching the cache so that no
	// binding write for this node can be in flight concurrently. Any binding
	// that completes beforehand is fully visible here; any binding that runs
	// afterwards observes the node as gone and refuses to write.
	nodeLock := c.AcquireNodeLock(node.Name)
	defer nodeLock.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()

	n, ok := c.nodes[node.Name]
	if !ok {
		// Nothing tracked for this node; nothing to converge. The lock entry is
		// still dropped so re-created nodes get a fresh lock.
		delete(c.nodeLocks, node.Name)
		return nil, nil
	}

	affected := make([]*v1alpha1.Instance, 0, len(n.instances))
	for key := range n.instances {
		state, ok := c.instanceStates[key]
		if !ok {
			log.Info("Instance tracked on node but missing state, dropping entry", "InstanceKey", key)
			delete(n.instances, key)
			continue
		}
		affected = append(affected, state.instance.DeepCopy())
		c.removeInstanceLocked(log, key, state.instance)
	}

	// Remove the container itself. Any racing binding still holding the node
	// name will fail the alive check in the binding cycle.
	delete(c.nodes, node.Name)
	// Drop the per-node lock as well so repeatedly created and deleted nodes
	// cannot accumulate stale locks. We still hold the lock here; goroutines that
	// already acquired it before this delete keep using the orphaned pointer,
	// while later callers create a fresh lock for a potentially re-added node.
	delete(c.nodeLocks, node.Name)
	return affected, nil
}

func (c *Cache) AddInstance(instance *v1alpha1.Instance) error {
	log := c.log.WithValues("Instance", klog.KObj(instance))
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	currState, ok := c.instanceStates[key]
	switch {
	case ok && c.assumedInstances.Has(key):
		// The instance was previously assumed, but now we have actual knowledge
		// from the informer. Stale watch events (e.g. a binding write that
		// completed after the node it targeted was deleted) are handled by the
		// container comparison below.
		oldContainerKey := c.strategy.ContainerKey(currState.instance)
		newContainerKey := c.strategy.ContainerKey(instance)
		if oldContainerKey != newContainerKey {
			log.Info("Instance was added to a different container than assumed",
				"AssumedContainer", oldContainerKey,
				"ActualContainer", newContainerKey,
			)
			c.removeInstanceLocked(log, key, currState.instance)
			c.addInstanceLocked(key, instance, false)
			return nil
		}
		c.updateInstanceLocked(log, key, currState.instance, instance)
		return nil
	case !ok:
		// Instance was expired, add it back to the cache.
		c.addInstanceLocked(key, instance, false)
		return nil
	default:
		return fmt.Errorf("instance %s(%s) was already in added state", key, klog.KObj(instance))
	}
}

func (c *Cache) UpdateInstance(oldInstance, newInstance *v1alpha1.Instance) error {
	log := c.log.WithValues("Instance", klog.KObj(oldInstance))
	key, err := c.strategy.Key(oldInstance)
	if err != nil {
		return err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	currState, ok := c.instanceStates[key]
	if !ok {
		return fmt.Errorf("instance %s is not present in the cache and thus cannot be updated", key)
	}

	if c.assumedInstances.Has(key) {
		// An assumed instance won't have an Update / Remove event. It needs to have an Add event
		// before an Update event, in which case the state would change from assumed to added.
		return fmt.Errorf("assumed instance %s should not be updated", key)
	}

	oldContainerKey := c.strategy.ContainerKey(currState.instance)
	newContainerKey := c.strategy.ContainerKey(newInstance)
	if oldContainerKey != newContainerKey {
		// In this case, the scheduler cache is corrupted, and we cannot handle this correctly in any way - panic to
		// signal abnormal exit.
		err := fmt.Errorf("instance %s updated on container %s which is different than the container %s it was previously added to",
			key, oldContainerKey, newContainerKey)
		panic(err)
	}
	c.updateInstanceLocked(log, key, oldInstance, newInstance)
	return nil
}

// RemoveInstance drops every trace of an instance from the cache. It is safe to
// call for an instance that is assumed, bound, or already gone, and never
// panics on container mismatches; deleting an instance must never leave
// occupancy behind on any node.
func (c *Cache) RemoveInstance(instance *v1alpha1.Instance) error {
	log := c.log.WithValues("Instance", klog.KObj(instance))
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	log = log.WithValues("InstanceKey", key)

	c.mu.Lock()
	defer c.mu.Unlock()

	currState, ok := c.instanceStates[key]
	if !ok {
		// Already removed (e.g. by a node deletion sweep); deletion is idempotent.
		log.V(5).Info("Instance already absent from cache on remove")
		return nil
	}

	c.removeInstanceLocked(log, key, currState.instance)
	return nil
}

// IsNodeAlive reports whether the node is currently present in the cache. The
// binding cycle uses it to refuse binding to a node that was deleted after the
// scheduling decision was made.
func (c *Cache) IsNodeAlive(nodeName string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	n, ok := c.nodes[nodeName]
	return ok && n.node != nil
}

// AcquireNodeLock returns the held mutex guarding binding writes to a node,
// creating it on first use. Callers must unlock the returned mutex.
//
// Lock-ordering contract: the node mutex is always acquired WITHOUT holding the
// cache mutex c.mu. Binding cycles and RemoveContainer then take c.mu (if they
// need it) only after the node mutex is held. Blocking on the node mutex while
// holding c.mu would create an AB-BA deadlock against a goroutine holding the
// node lock and waiting for c.mu, so this method releases c.mu first.
func (c *Cache) AcquireNodeLock(nodeName string) *sync.Mutex {
	c.mu.RLock()
	lock, ok := c.nodeLocks[nodeName]
	c.mu.RUnlock()
	if !ok {
		c.mu.Lock()
		lock, ok = c.nodeLocks[nodeName]
		if !ok {
			lock = &sync.Mutex{}
			c.nodeLocks[nodeName] = lock
		}
		c.mu.Unlock()
	}

	lock.Lock()
	return lock
}

// NumInstanceStates reports the current number of cache entries (one per
// tracked instance, assumed or bound). It is mainly useful for tests and
// diagnostics.
func (c *Cache) NumInstanceStates() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.instanceStates)
}

// NumAssumedInstances reports the current number of in-flight assumptions.
func (c *Cache) NumAssumedInstances() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.assumedInstances)
}

func (c *Cache) updateInstanceLocked(log logr.Logger, key types.UID, oldInstance, newInstance *v1alpha1.Instance) {
	c.removeInstanceLocked(log, key, oldInstance)
	c.addInstanceLocked(key, newInstance, false)
}

func (c *Cache) addInstanceLocked(key types.UID, instance *v1alpha1.Instance, assume bool) int64 {
	containerKey := c.strategy.ContainerKey(instance)
	n, ok := c.nodes[containerKey]
	if !ok {
		n = newNodeInfo()
		c.nodes[containerKey] = n
	}
	n.instances[key] = &InstanceInfo{instance: instance}
	c.generation++
	is := &instanceState{
		instance:         instance,
		assumeGeneration: c.generation,
	}
	c.instanceStates[key] = is
	if assume {
		is.assumedAt = time.Now()
		c.assumedInstances.Insert(key)
	}
	return c.generation
}

// assumeInstanceLocked assumes an instance and returns its generation.
func (c *Cache) assumeInstanceLocked(key types.UID, instance *v1alpha1.Instance) int64 {
	return c.addInstanceLocked(key, instance, true)
}

func (c *Cache) removeInstanceLocked(log logr.Logger, key types.UID, instance *v1alpha1.Instance) {
	containerKey := c.strategy.ContainerKey(instance)
	n, ok := c.nodes[containerKey]
	if !ok {
		err := fmt.Errorf("container %s not found when trying to remove instance %s", containerKey, key)
		log.Error(err, "Container not found")
	} else {
		delete(n.instances, key)
		if len(n.instances) == 0 && n.node == nil {
			// Garbage collect container if it's not used anymore.
			delete(c.nodes, containerKey)
		}
	}

	c.assumedInstances.Delete(key)
	delete(c.instanceStates, key)
}

// cleanupAssumedInstances enforces the assumption TTL. Assumptions whose
// binding finished are released promptly so the informer state becomes the
// source of truth; assumptions whose binding never finishes are force-released
// after the TTL and reported for re-queueing, guaranteeing no permanent
// placeholder occupancy.
func (c *Cache) cleanupAssumedInstances() {
	log := c.log
	now := time.Now()

	c.mu.Lock()
	var expired []ExpiredInstance
	for key := range c.assumedInstances {
		log := log.WithValues("InstanceKey", key)
		is, ok := c.instanceStates[key]
		if !ok {
			err := fmt.Errorf("instance key %s is assumed but no state recorded, potential logical error", key)
			panic(err)
		}

		switch {
		case is.bindingFinished:
			log.V(5).Info("Removing assumption confirmed by binding")
			c.removeInstanceLocked(log, key, is.instance)
		case now.Sub(is.assumedAt) >= c.assumeTTL:
			log.Info("Force-releasing assumption whose binding did not finish in time",
				"Node", c.strategy.ContainerKey(is.instance))
			expired = append(expired, ExpiredInstance{
				Instance:   is.instance.DeepCopy(),
				Generation: is.assumeGeneration,
			})
			c.removeInstanceLocked(log, key, is.instance)
		default:
			log.V(5).Info("Won't expire cache for an instance where binding is still in progress")
		}
	}
	c.mu.Unlock()

	for _, e := range expired {
		// Deliver without blocking the sweep; if the channel is full the instance
		// is already unassumed and will be picked up by the next reconcile/watch.
		select {
		case c.expirationCh <- e:
		default:
			log.Info("Expiration channel full, dropping notification; instance will be reconciled via watch",
				"Instance", klog.KObj(e.Instance))
		}
	}
}

func (c *Cache) Start(ctx context.Context) error {
	wait.UntilWithContext(ctx, func(ctx context.Context) {
		c.cleanupAssumedInstances()
	}, c.cleanupPeriod)
	return nil
}
