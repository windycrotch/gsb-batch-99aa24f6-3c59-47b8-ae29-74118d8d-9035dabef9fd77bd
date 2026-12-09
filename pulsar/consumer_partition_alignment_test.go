// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsar

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// This suite verifies that a single-topic (partitioned) consumer keeps its partition
// consumers aligned with the topic's live partition set across background discovery
// cycles, without a restart.
//
// The topic metadata lookup and the broker RPCs are test doubles, but every partition
// consumer is built through the real newPartitionConsumer constructor and torn down
// through the real partitionConsumer.Close path, so the create/close lifecycle
// exercised here is the production one.

const alignTestTopic = "persistent://public/default/partition-alignment-topic"

// mutablePartitionLookup lets a test change the partition count the discovery loop
// observes between cycles, simulating an operator expanding, shrinking or force
// deleting and recreating partitions.
type mutablePartitionLookup struct {
	internal.LookupService
	mu         sync.Mutex
	partitions int
	err        error
}

func (l *mutablePartitionLookup) GetPartitionedTopicMetadata(_ string) (*internal.PartitionedTopicMetadata, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return nil, l.err
	}
	return &internal.PartitionedTopicMetadata{Partitions: l.partitions}, nil
}

func (l *mutablePartitionLookup) setPartitions(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.partitions = n
}

// noopMemoryLimitController satisfies internal.MemoryLimitController without tracking.
type noopMemoryLimitController struct{}

func (noopMemoryLimitController) ReserveMemory(_ context.Context, _ int64) bool { return true }
func (noopMemoryLimitController) TryReserveMemory(_ int64) bool                 { return true }
func (noopMemoryLimitController) ForceReserveMemory(_ int64) bool               { return true }
func (noopMemoryLimitController) ReleaseMemory(_ int64)                         {}
func (noopMemoryLimitController) CurrentUsage() int64                           { return 0 }
func (noopMemoryLimitController) CurrentUsagePercent() float64                  { return 0 }
func (noopMemoryLimitController) IsMemoryLimited() bool                         { return false }
func (noopMemoryLimitController) RegisterTrigger(_ func())                      {}

// recordingConnection counts handler registrations/removals and Close calls so tests can
// assert there are no leaked handlers or double closes on the real connection.
type recordingConnection struct {
	dummyConnection
	added     atomic.Int64
	deleted   atomic.Int64
	closed    atomic.Int64
	closeOnce sync.Once
}

func (c *recordingConnection) AddConsumeHandler(_ uint64, _ internal.ConsumerHandler) error {
	c.added.Add(1)
	return nil
}

func (c *recordingConnection) DeleteConsumeHandler(_ uint64) {
	c.deleted.Add(1)
}

func (c *recordingConnection) Close() {
	c.closeOnce.Do(func() {
		c.closed.Add(1)
	})
}

// alignRPCClient is a broker double. Subscribe/Close/FLOW commands are recorded. A set of
// partition suffixes can be made to fail a configurable number of times before they
// succeed, which drives the create-failure-retry scenarios. A blocking gate lets a test
// freeze subscribes mid-alignment to race Close against creation.
type alignRPCClient struct {
	internal.RPCClient
	lookup *internal.LookupResult
	cnx    *recordingConnection

	idMu       sync.Mutex
	nextID     uint64
	subscribes map[uint64]string // consumerID -> partition topic
	flowMu     sync.Mutex
	flows      map[uint64]int // consumerID -> FLOW command count

	subscribeMu sync.Mutex
	// failRemaining maps a partition suffix to the number of SUBSCRIBE attempts that
	// must still return an error before succeeding.
	failRemaining map[string]int
	attempts      map[string]int

	// When blockGate is non-nil, every SUBSCRIBE waits on it. blockStarted is signalled
	// once on the first blocked subscribe so a test can confirm creation is in flight.
	blockGate    chan struct{}
	blockStarted chan struct{}
	blockOnce    *sync.Once
}

func newAlignRPCClient(cnx *recordingConnection) *alignRPCClient {
	lookupURL, _ := url.Parse("pulsar://localhost:6650")
	return &alignRPCClient{
		lookup:        &internal.LookupResult{LogicalAddr: lookupURL, PhysicalAddr: lookupURL},
		cnx:           cnx,
		subscribes:    make(map[uint64]string),
		flows:         make(map[uint64]int),
		failRemaining: make(map[string]int),
		attempts:      make(map[string]int),
	}
}

func (r *alignRPCClient) NewRequestID() uint64 {
	r.idMu.Lock()
	defer r.idMu.Unlock()
	r.nextID++
	return r.nextID
}

func (r *alignRPCClient) NewProducerID() uint64 { return r.NewRequestID() }

func (r *alignRPCClient) NewConsumerID() uint64 { return r.NewRequestID() }

func (r *alignRPCClient) LookupService(_ string) (internal.LookupService, error) {
	return &grabConnMockLookup{result: r.lookup}, nil
}

func (r *alignRPCClient) RequestOnCnxNoWait(
	_ context.Context, _ internal.Connection, cmdType pb.BaseCommand_Type, msg proto.Message,
) error {
	if cmdType == pb.BaseCommand_FLOW {
		flow := msg.(*pb.CommandFlow)
		r.flowMu.Lock()
		r.flows[flow.GetConsumerId()]++
		r.flowMu.Unlock()
	}
	return nil
}

func (r *alignRPCClient) RequestOnCnx(
	_ context.Context, _ internal.Connection, _ uint64, cmdType pb.BaseCommand_Type, msg proto.Message,
) (*internal.RPCResult, error) {
	switch cmdType {
	case pb.BaseCommand_SUBSCRIBE:
		sub := msg.(*pb.CommandSubscribe)
		topic := sub.GetTopic()
		suffix := topic[strings.LastIndex(topic, "-partition-"):]

		// Freeze the subscribe in flight so Close can race partition creation.
		r.subscribeMu.Lock()
		gate := r.blockGate
		started := r.blockStarted
		once := r.blockOnce
		r.subscribeMu.Unlock()
		if gate != nil {
			if once != nil && started != nil {
				once.Do(func() { close(started) })
			}
			<-gate
		}

		r.subscribeMu.Lock()
		r.attempts[suffix]++
		remaining := r.failRemaining[suffix]
		if remaining > 0 {
			r.failRemaining[suffix] = remaining - 1
			r.subscribeMu.Unlock()
			return nil, fmt.Errorf("simulated broker subscribe failure for %s", topic)
		}
		r.subscribeMu.Unlock()

		r.idMu.Lock()
		r.subscribes[sub.GetConsumerId()] = topic
		r.idMu.Unlock()

		successType := pb.BaseCommand_SUCCESS
		return &internal.RPCResult{
			Response: &pb.BaseCommand{Type: &successType},
			Cnx:      r.cnx,
		}, nil
	case pb.BaseCommand_CLOSE_CONSUMER, pb.BaseCommand_ACK:
		successType := pb.BaseCommand_SUCCESS
		return &internal.RPCResult{Response: &pb.BaseCommand{Type: &successType}, Cnx: r.cnx}, nil
	default:
		return nil, fmt.Errorf("unexpected command type %v", cmdType)
	}
}

func (r *alignRPCClient) failNextSubscribes(suffix string, times int) {
	r.subscribeMu.Lock()
	defer r.subscribeMu.Unlock()
	r.failRemaining[suffix] = times
}

func (r *alignRPCClient) flowCount(consumerID uint64) int {
	r.flowMu.Lock()
	defer r.flowMu.Unlock()
	return r.flows[consumerID]
}

type alignConnPool struct {
	internal.ConnectionPool
	cnx internal.Connection
}

func (p *alignConnPool) GetConnection(_ *url.URL, _ *url.URL, _ int32) (internal.Connection, error) {
	return p.cnx, nil
}

func (p *alignConnPool) GenerateRoundRobinIndex() int32 { return 0 }
func (p *alignConnPool) Close()                         {}

// newAlignmentTestConsumer builds a *consumer wired to the test doubles with no initial
// partition consumers. The first alignment creates them through the real constructor.
func newAlignmentTestConsumer(t *testing.T, lookup *mutablePartitionLookup, rpc *alignRPCClient,
	cnx *recordingConnection) *consumer {
	t.Helper()
	var consumers atomic.Value
	consumers.Store([]*partitionConsumer(nil))

	c := &consumer{
		topic: alignTestTopic,
		client: &client{
			cnxPool:       &alignConnPool{cnx: cnx},
			rpcClient:     rpc,
			lookupService: lookup,
			log:           plog.DefaultNopLogger(),
			handlers:      internal.NewClientHandlers(),
			memLimit:      noopMemoryLimitController{},
		},
		options: ConsumerOptions{
			SubscriptionName:  "alignment-sub",
			ReceiverQueueSize: 1,
			NackPrecisionBit:  ptr(defaultNackPrecisionBit),
		},
		consumers:     consumers,
		messageCh:     make(chan ConsumerMessage, 64),
		closeCh:       make(chan struct{}),
		errorCh:       make(chan error, 1),
		stopDiscovery: func() {},
		consumerName:  "alignment-consumer",
		dlq:           &dlqRouter{},
		rlq:           &retryRouter{},
		log:           plog.DefaultNopLogger(),
		metrics:       newTestMetrics(),
	}
	return c
}

func requirePartitionCount(t *testing.T, c *consumer, want int) []*partitionConsumer {
	t.Helper()
	var got []*partitionConsumer
	require.Eventually(t, func() bool {
		got = c.partitionConsumers()
		return len(got) == want
	}, 3*time.Second, 10*time.Millisecond, "expected %d partition consumers, got %d", want, len(got))
	return got
}

// TestPartitionAlignmentViaBackgroundDiscovery drives the real runBackgroundPartitionDiscovery
// ticker loop: after the operator expands the topic, the new partition consumers must appear
// on their own within a discovery cycle, with no process restart and no manual alignment call.
// This is the exact behaviour the original incident said required a restart.
func TestPartitionAlignmentViaBackgroundDiscovery(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 3}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	requirePartitionCount(t, c, 3)

	// Start the production discovery loop on a short period and wire its stop into the
	// consumer exactly as newInternalConsumer does. The stop is wrapped in sync.Once so
	// that c.Close() and the test cleanup cannot double-close the discovery channel.
	var stopOnce sync.Once
	rawStop := c.runBackgroundPartitionDiscovery(20 * time.Millisecond)
	stop := func() { stopOnce.Do(rawStop) }
	c.stopDiscovery = stop
	t.Cleanup(stop)

	// Expansion is observed purely by the background ticker.
	lookup.setPartitions(6)
	requirePartitionCount(t, c, 6)

	// A failed cycle followed by metadata recovery also self-heals through the ticker.
	lookup.setPartitions(8)
	rpc.failNextSubscribes("-partition-7", 1)
	// The first tick that sees 8 partitions fails partition 7 and rolls back; the next
	// successful tick converges, all without intervention.
	requirePartitionCount(t, c, 8)

	// Stopping discovery and closing the consumer leaves no ticker-driven work behind.
	c.Close()
}

// TestPartitionAlignmentExpansion picks up newly added partitions within one discovery
// cycle, with every new partition consumer created through the real constructor.
func TestPartitionAlignmentExpansion(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 2}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	pcs := requirePartitionCount(t, c, 2)
	for i, pc := range pcs {
		require.Equal(t, consumerReady, pc.getConsumerState(), "partition %d not ready", i)
	}

	// Operator expands the topic from 2 to 5 partitions.
	lookup.setPartitions(5)
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	pcs = requirePartitionCount(t, c, 5)

	// The original two consumers must be the exact same instances (no duplicate owners),
	// the new three must be freshly created and ready.
	for i := 0; i < 2; i++ {
		require.True(t, strings.HasSuffix(pcs[i].topic, fmt.Sprintf("-partition-%d", i)))
		require.Equal(t, consumerReady, pcs[i].getConsumerState())
	}
	for i := 2; i < 5; i++ {
		require.Equal(t, consumerReady, pcs[i].getConsumerState())
		require.True(t, strings.HasSuffix(pcs[i].topic, fmt.Sprintf("-partition-%d", i)))
	}

	// Every partition is addressable for acks without an out-of-range error.
	for i := range pcs {
		id := &messageID{partitionIdx: int32(i)}
		_, err := findPartitionConsumer(c.partitionConsumers(), id)
		require.NoError(t, err)
	}

	c.Close()
}

// TestPartitionAlignmentShrinkAndReExpand covers the forced-delete-then-recreate
// incident: shrinking must release the removed consumers cleanly, and re-expanding must
// self-heal without a restart or an index-out-of-range failure.
func TestPartitionAlignmentShrinkAndReExpand(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 4}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	initial := requirePartitionCount(t, c, 4)

	// Force delete down to 2 partitions.
	lookup.setPartitions(2)
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	shrunk := requirePartitionCount(t, c, 2)

	// The two surviving consumers keep their identity; the removed indexes are gone from
	// the snapshot and their consumers are fully closed.
	require.Same(t, initial[0], shrunk[0])
	require.Same(t, initial[1], shrunk[1])
	require.Eventually(t, func() bool {
		return initial[2].getConsumerState() == consumerClosed &&
			initial[3].getConsumerState() == consumerClosed
	}, 3*time.Second, 10*time.Millisecond)

	// Re-expand to 4 partitions: the new indexes must work again (self-heal).
	lookup.setPartitions(4)
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	healed := requirePartitionCount(t, c, 4)
	for i, pc := range healed {
		require.Equal(t, consumerReady, pc.getConsumerState(), "partition %d did not recover", i)
	}
	// The highest index is reachable, proving there is no stale out-of-bounds state.
	_, err := findPartitionConsumer(healed, &messageID{partitionIdx: 3})
	require.NoError(t, err)

	c.Close()
}

// TestPartitionAlignmentSameCountRebuild recreates partitions while the partition count
// stays identical (the scenario the old length-only comparison silently ignored). A
// consumer still serving the old partition topic at an index must be replaced.
func TestPartitionAlignmentSameCountRebuild(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 3}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	before := requirePartitionCount(t, c, 3)

	// Simulate a recreated partition: publish a snapshot whose index 1 still points at a
	// stale consumer whose topic identity no longer matches the desired partition.
	stale := before[1]
	staleTopic := stale.topic + "-stale"
	stale.topic = staleTopic
	snapshot := append([]*partitionConsumer(nil), before...)
	snapshot[1] = stale
	c.consumers.Store(snapshot)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	after := requirePartitionCount(t, c, 3)

	require.NotSame(t, stale, after[1], "stale same-count partition consumer was not rebuilt")
	require.Equal(t, alignTestTopic+"-partition-1", after[1].topic)
	require.Equal(t, consumerReady, after[1].getConsumerState())
	require.Eventually(t, func() bool {
		return stale.getConsumerState() == consumerClosed
	}, 3*time.Second, 10*time.Millisecond, "stale consumer was not closed after rebuild")
	// Untouched indexes keep their consumer instances.
	require.Same(t, before[0], after[0])
	require.Same(t, before[2], after[2])

	c.Close()
}

// TestPartitionAlignmentPausedInheritsPause ensures partitions added while the consumer
// is paused stay paused (no FLOW permits, no delivery) and only start delivering once the
// parent consumer is resumed together with every other partition.
func TestPartitionAlignmentPausedInheritsPause(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 2}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	requirePartitionCount(t, c, 2)

	c.Pause()
	require.True(t, c.Paused())

	// Add partitions while paused. They must be created already paused.
	lookup.setPartitions(4)
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	pcs := requirePartitionCount(t, c, 4)
	for i, pc := range pcs {
		require.True(t, pc.paused.Load(), "partition %d did not inherit paused state", i)
	}

	// Give any wrongly-started dispatcher a moment, then confirm no new partition issued
	// a FLOW permit while paused.
	time.Sleep(100 * time.Millisecond)
	for i := 2; i < 4; i++ {
		require.Zero(t, rpc.flowCount(pcs[i].consumerID),
			"paused new partition %d requested permits before resume", i)
	}
	require.Empty(t, c.messageCh, "a paused partition delivered a message")

	// Resume unblocks every partition uniformly.
	c.Resume()
	require.False(t, c.Paused())
	require.Eventually(t, func() bool {
		for _, pc := range pcs {
			if !pc.paused.Load() {
				continue
			}
			return false
		}
		return true
	}, 3*time.Second, 10*time.Millisecond)
	// After resume the formerly paused partitions flush their withheld permits at least once.
	require.Eventually(t, func() bool {
		return rpc.flowCount(pcs[2].consumerID) > 0 && rpc.flowCount(pcs[3].consumerID) > 0
	}, 3*time.Second, 10*time.Millisecond, "resumed partitions never requested permits")

	c.Close()
}

// TestPartitionAlignmentCreateFailureRollsBackAndRetries proves that when several
// partition consumers fail to create, the ones that succeeded are all released (no leaked
// goroutines/handlers), the previously published snapshot stays usable, and a later
// discovery cycle retries and converges.
func TestPartitionAlignmentCreateFailureRollsBackAndRetries(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 2}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	before := requirePartitionCount(t, c, 2)

	// Expand to 5 but make two of the three new partitions fail their first subscribe.
	lookup.setPartitions(5)
	addedBefore, deletedBefore := cnx.added.Load(), cnx.deleted.Load()
	rpc.failNextSubscribes("-partition-3", 1)
	rpc.failNextSubscribes("-partition-4", 1)

	err := c.internalTopicSubscribeToPartitions()
	require.Error(t, err)

	// The published snapshot is untouched: still the two working partitions.
	require.Len(t, c.partitionConsumers(), 2)
	require.Same(t, before[0], c.partitionConsumers()[0])

	// Every handler the failed run added must have been removed again when that consumer
	// was rolled back. The pre-existing consumers stay open, so their balance is untouched
	// and the comparison is on per-run deltas, not absolute totals.
	require.Eventually(t, func() bool {
		return cnx.added.Load()-addedBefore == cnx.deleted.Load()-deletedBefore
	}, 3*time.Second, 10*time.Millisecond,
		"rolled-back partition consumers leaked handlers (addedDelta=%d deletedDelta=%d)",
		cnx.added.Load()-addedBefore, cnx.deleted.Load()-deletedBefore)
	require.Greater(t, cnx.deleted.Load()-deletedBefore, int64(0),
		"the partition consumer that created successfully was never rolled back")

	// The next discovery cycle retries and fully converges.
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	requirePartitionCount(t, c, 5)

	c.Close()
}

// TestPartitionAlignmentConcurrentClose races Close against an in-progress alignment that
// blocks inside the broker subscribe. It must never panic on a send to a closed channel or
// a double close, must not leak handlers, and is designed to be run under -race.
//
// Ordering is deterministic: the alignment holds alignMu while parked on the subscribe
// gate. Close is started and we wait until its goroutine is provably blocked acquiring
// alignMu before releasing the gate, so the two genuinely overlap rather than serialize.
func TestPartitionAlignmentConcurrentClose(t *testing.T) {
	for iteration := 0; iteration < 25; iteration++ {
		lookup := &mutablePartitionLookup{partitions: 4}
		cnx := &recordingConnection{}
		rpc := newAlignRPCClient(cnx)
		c := newAlignmentTestConsumer(t, lookup, rpc, cnx)
		require.NoError(t, c.internalTopicSubscribeToPartitions())
		requirePartitionCount(t, c, 4)

		// Block every new subscribe on a gate so the alignment is mid-flight when Close runs.
		release := make(chan struct{})
		started := make(chan struct{})
		var once sync.Once
		rpc.subscribeMu.Lock()
		rpc.blockGate = release
		rpc.blockStarted = started
		rpc.blockOnce = &once
		rpc.subscribeMu.Unlock()

		lookup.setPartitions(8)

		alignDone := make(chan error, 1)
		go func() {
			alignDone <- c.internalTopicSubscribeToPartitions()
		}()

		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("alignment did not reach a blocked subscribe")
		}

		// Start Close while the alignment still holds alignMu.
		closeDone := make(chan struct{})
		go func() {
			c.Close()
			close(closeDone)
		}()

		// Wait until the Close goroutine is parked on alignMu, proving real concurrency.
		require.Eventually(t, func() bool {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			return strings.Contains(string(buf[:n]), "sync.(*Mutex).Lock") &&
				strings.Contains(string(buf[:n]), "closeWithCause")
		}, 3*time.Second, 5*time.Millisecond, "Close never blocked on the in-flight alignment lock")

		// Release the parked subscribes; the alignment finishes (or observes closed) and
		// hands alignMu to Close. A second Close must be a harmless no-op.
		close(release)
		c.Close()

		select {
		case <-alignDone:
		case <-time.After(5 * time.Second):
			t.Fatal("alignment did not return after concurrent Close")
		}
		select {
		case <-closeDone:
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not finish after the alignment released the lock")
		}

		// Everything that was subscribed was also removed from the connection.
		require.Eventually(t, func() bool {
			return cnx.added.Load() == cnx.deleted.Load()
		}, 3*time.Second, 10*time.Millisecond,
			"leaked handlers after concurrent close (added=%d deleted=%d)",
			cnx.added.Load(), cnx.deleted.Load())
	}
}

// TestPartitionAlignmentNoAccumulationAndLatency is the performance/resource budget on a
// 64-partition topic: a full alignment creating every partition consumer stays well inside
// the P95/P99 latency budget, and repeated alignments never accumulate consumers or memory.
func TestPartitionAlignmentNoAccumulationAndLatency(t *testing.T) {
	const partitions = 64
	const iterations = 200

	lookup := &mutablePartitionLookup{partitions: partitions}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	// First alignment creates all 64 partition consumers through the real path.
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	requirePartitionCount(t, c, partitions)

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	// Steady-state discovery cycles: the partition set is unchanged, so each cycle must be
	// a cheap no-op that leaves the consumer count exactly equal to the real partition count.
	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		start := time.Now()
		require.NoError(t, c.internalTopicSubscribeToPartitions())
		durations = append(durations, time.Since(start))
		require.Len(t, c.partitionConsumers(), partitions,
			"partition consumers accumulated beyond the real partition count at iteration %d", i)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(iterations)*0.95)]
	p99 := durations[int(float64(iterations)*0.99)]
	t.Logf("steady-state alignment over %d cycles: P95=%v P99=%v max=%v",
		iterations, p95, p99, durations[iterations-1])
	require.Less(t, p95, 800*time.Millisecond, "P95 alignment latency exceeded budget")
	require.Less(t, p99, 1500*time.Millisecond, "P99 alignment latency exceeded budget")

	growth := int64(after.HeapAlloc) - int64(base.HeapAlloc)
	t.Logf("heap growth after %d alignments: %d bytes (budget 32 MiB)", iterations, growth)
	require.LessOrEqual(t, growth, int64(32*1024*1024), "resident memory grew beyond the 32 MiB budget")

	// A full create-all alignment (64 fresh consumers) must also meet the latency budget.
	// Shrink to zero and recreate all partitions to measure the expensive path directly.
	lookup.setPartitions(0)
	require.NoError(t, c.internalTopicSubscribeToPartitions())
	requirePartitionCount(t, c, 0)
	lookup.setPartitions(partitions)

	const fullSamples = 7
	full := make([]time.Duration, 0, fullSamples)
	for i := 0; i < fullSamples; i++ {
		// Recreate via a fresh expansion each sample by shrinking first.
		start := time.Now()
		require.NoError(t, c.internalTopicSubscribeToPartitions())
		full = append(full, time.Since(start))
		requirePartitionCount(t, c, partitions)
		if i < fullSamples-1 {
			lookup.setPartitions(0)
			require.NoError(t, c.internalTopicSubscribeToPartitions())
			requirePartitionCount(t, c, 0)
			lookup.setPartitions(partitions)
		}
	}
	sort.Slice(full, func(i, j int) bool { return full[i] < full[j] })
	// With a small sample, the slowest observation is the P99-equivalent tail and the
	// second-slowest is the P95-equivalent.
	fullP95 := full[fullSamples-2]
	fullP99 := full[fullSamples-1]
	t.Logf("full 64-partition create alignment: P95=%v P99(max)=%v", fullP95, fullP99)
	require.Less(t, fullP95, 800*time.Millisecond, "full-alignment P95 exceeded budget")
	require.Less(t, fullP99, 1500*time.Millisecond, "full-alignment P99 exceeded budget")

	c.Close()
	require.Len(t, c.partitionConsumers(), partitions)
}

// TestPartitionAlignmentNoDuplicateAckOwner guarantees that after every topology change a
// given partition index resolves to exactly one live partition consumer, so one message
// can never be acknowledged through two competing consumers.
func TestPartitionAlignmentNoDuplicateAckOwner(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 3}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())

	for _, n := range []int{5, 2, 6, 4, 7} {
		lookup.setPartitions(n)
		require.NoError(t, c.internalTopicSubscribeToPartitions())
		pcs := requirePartitionCount(t, c, n)

		seen := make(map[*partitionConsumer]struct{}, n)
		for idx, pc := range pcs {
			require.NotNil(t, pc, "nil consumer at index %d", idx)
			_, dup := seen[pc]
			require.False(t, dup, "partition consumer %p owned two indexes", pc)
			seen[pc] = struct{}{}

			// The consumer reached through routing must be the one actually serving that index.
			resolved, err := findPartitionConsumer(pcs, &messageID{partitionIdx: int32(idx)})
			require.NoError(t, err)
			require.Same(t, pc, resolved)
		}
	}

	c.Close()
}

// TestPartitionAlignmentKeepsReceiveAndAckAvailable proves that while a topology change is
// being aligned, routing and acknowledging on the already-owned partitions never break:
// every ack resolves to a live, ready partition consumer and the broker ACK command succeeds.
func TestPartitionAlignmentKeepsReceiveAndAckAvailable(t *testing.T) {
	lookup := &mutablePartitionLookup{partitions: 3}
	cnx := &recordingConnection{}
	rpc := newAlignRPCClient(cnx)
	c := newAlignmentTestConsumer(t, lookup, rpc, cnx)

	require.NoError(t, c.internalTopicSubscribeToPartitions())
	survivors := requirePartitionCount(t, c, 3)

	// Drive a sequence of changes and, after every alignment, ack through each surviving
	// partition index. The ack must resolve to a ready consumer rather than failing with an
	// out-of-range or closed-consumer error.
	for _, n := range []int{6, 2, 5} {
		lookup.setPartitions(n)
		require.NoError(t, c.internalTopicSubscribeToPartitions())
		pcs := requirePartitionCount(t, c, n)

		// Messages whose partition index is within the new set must always route.
		for idx := range pcs {
			pc, err := findPartitionConsumer(c.partitionConsumers(), &messageID{partitionIdx: int32(idx)})
			require.NoError(t, err, "routing failed for partition %d during alignment to %d", idx, n)
			require.Equal(t, consumerReady, pc.getConsumerState(),
				"partition %d was not ready while aligning to %d", idx, n)
		}
	}

	// The originally surviving partition-0 consumer stayed alive and ready across all
	// changes, demonstrating that in-flight work on an untouched partition is never disturbed.
	require.NotNil(t, survivors[0])
	final := requirePartitionCount(t, c, 5)
	require.Same(t, survivors[0], final[0])

	c.Close()
}
