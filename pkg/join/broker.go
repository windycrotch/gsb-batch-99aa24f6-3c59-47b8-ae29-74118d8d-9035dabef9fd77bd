package join

import (
	"context"
	"hash/fnv"
	"sync"
	"time"
)

// Message is one stored broker record.
type Message struct {
	Topic     string
	Partition int
	Offset    int64
	Key       string
	Value     map[string]any
	Time      time.Time
}

// Topic is an ordered set of partitions.
type Topic struct {
	Name       string
	Partitions []*Partition
}

// Partition is an ordered append-only log plus a committed-offset marker.
type Partition struct {
	mu        sync.Mutex
	Messages  []Message
	committed int64 // next offset committed by a consumer group
}

// Broker is a tiny in-process Kafka stand-in for offline acceptance tests and
// the local verification command. It supports key-based partitioning, ordered
// reads and explicit offset commits. It is NOT a Kafka client; it exists so
// the consistency protocol can be verified without an external cluster.
type Broker struct {
	mu     sync.RWMutex
	topics map[string]*Topic
}

// NewBroker creates an empty broker.
func NewBroker() *Broker {
	return &Broker{topics: make(map[string]*Topic)}
}

// CreateTopic creates a topic with n partitions (idempotent).
func (b *Broker) CreateTopic(name string, partitions int) *Topic {
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.topics[name]; ok {
		return t
	}
	if partitions < 1 {
		partitions = 1
	}
	t := &Topic{Name: name, Partitions: make([]*Partition, partitions)}
	for i := range t.Partitions {
		t.Partitions[i] = &Partition{}
	}
	b.topics[name] = t
	return t
}

// PartitionFor returns the partition a key maps to (FNV-1a mod n), matching
// the common Kafka contract that equal keys land in the same partition.
func (b *Broker) PartitionFor(topic, key string) int {
	b.mu.RLock()
	t := b.topics[topic]
	n := len(t.Partitions)
	b.mu.RUnlock()
	if n <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}

// Produce appends a message, assigning the next offset in the key's partition.
// The value map is copied so later mutation by the producer cannot affect the
// broker.
func (b *Broker) Produce(topic, key string, value map[string]any, ts time.Time) Message {
	part := b.PartitionFor(topic, key)
	return b.ProducePartition(topic, part, key, value, ts)
}

// ProducePartition appends to an explicit partition.
func (b *Broker) ProducePartition(topic string, partition int, key string, value map[string]any, ts time.Time) Message {
	b.mu.RLock()
	t := b.topics[topic]
	b.mu.RUnlock()
	if t == nil {
		t = b.CreateTopic(topic, 1)
	}
	if partition < 0 || partition >= len(t.Partitions) {
		partition = 0
	}
	p := t.Partitions[partition]
	p.mu.Lock()
	defer p.mu.Unlock()
	if ts.IsZero() {
		ts = time.Now()
	}
	msg := Message{
		Topic:     topic,
		Partition: partition,
		Offset:    int64(len(p.Messages)),
		Key:       key,
		Value:     cloneData(value),
		Time:      ts,
	}
	p.Messages = append(p.Messages, msg)
	return msg
}

// Read returns up to max messages with offset >= from in the partition.
func (b *Broker) Read(topic string, partition int, from int64, max int) []Message {
	b.mu.RLock()
	t := b.topics[topic]
	b.mu.RUnlock()
	if t == nil || partition < 0 || partition >= len(t.Partitions) {
		return nil
	}
	p := t.Partitions[partition]
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []Message
	for _, m := range p.Messages {
		if m.Offset < from {
			continue
		}
		out = append(out, m)
		if max > 0 && len(out) >= max {
			break
		}
	}
	return out
}

// Len returns the number of messages in a partition.
func (b *Broker) Len(topic string, partition int) int {
	b.mu.RLock()
	t := b.topics[topic]
	b.mu.RUnlock()
	if t == nil || partition >= len(t.Partitions) {
		return 0
	}
	p := t.Partitions[partition]
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.Messages)
}

// Commit stores the next offset (offset+1 semantics) for a partition.
func (b *Broker) Commit(topic string, partition int, nextOffset int64) {
	b.mu.RLock()
	t := b.topics[topic]
	b.mu.RUnlock()
	if t == nil || partition >= len(t.Partitions) {
		return
	}
	p := t.Partitions[partition]
	p.mu.Lock()
	if nextOffset > p.committed {
		p.committed = nextOffset
	}
	p.mu.Unlock()
}

// Committed returns the committed next offset.
func (b *Broker) Committed(topic string, partition int) int64 {
	b.mu.RLock()
	t := b.topics[topic]
	b.mu.RUnlock()
	if t == nil || partition >= len(t.Partitions) {
		return 0
	}
	p := t.Partitions[partition]
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.committed
}

// BrokerSource adapts one broker topic-partition to the Source interface. Its
// start offset is resolved at construction from the Runtime checkpoint (the
// authoritative durable position), mirroring the Kafka rebalance offset
// override in the production consumer.
type BrokerSource struct {
	broker    *Broker
	topic     string
	partition int
	next      int64 // next offset to read
}

// NewBrokerSource creates a source reading topic/partition starting at
// startOffset (the first offset to read).
func NewBrokerSource(b *Broker, topic string, partition int, startOffset int64) *BrokerSource {
	return &BrokerSource{broker: b, topic: topic, partition: partition, next: startOffset}
}

// ReadBatch implements Source. It polls the broker briefly so Run's shutdown
// latency is bounded by the poll interval.
func (s *BrokerSource) ReadBatch(ctx context.Context, max int, wait time.Duration) ([]Event, error) {
	if max <= 0 {
		max = 100
	}
	deadline := time.Now().Add(wait + 50*time.Millisecond)
	for {
		msgs := s.broker.Read(s.topic, s.partition, s.next, max)
		if len(msgs) > 0 {
			evs := make([]Event, 0, len(msgs))
			for _, m := range msgs {
				evs = append(evs, Event{
					Topic:     m.Topic,
					Partition: m.Partition,
					Offset:    m.Offset,
					Key:       m.Key,
					Time:      m.Time,
					Data:      m.Value,
				})
			}
			s.next = msgs[len(msgs)-1].Offset + 1
			return evs, nil
		}
		if !time.Now().Before(deadline) {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Commit implements Source by advancing the broker committed marker.
func (s *BrokerSource) Commit(_ context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	last := events[len(events)-1]
	s.broker.Commit(s.topic, s.partition, last.Offset+1)
	return nil
}

// Close is a no-op for the in-memory broker.
func (s *BrokerSource) Close() error { return nil }

// DuplicatingSource wraps a Source and replays each returned batch one extra
// time (same coordinates) to simulate Kafka duplicate delivery. The Joiner's
// coordinate dedup must absorb the duplicates.
type DuplicatingSource struct {
	inner Source
}

// NewDuplicatingSource wraps src so every batch is delivered twice.
func NewDuplicatingSource(src Source) *DuplicatingSource { return &DuplicatingSource{inner: src} }

// ReadBatch returns the inner batch twice across successive calls is not
// straightforward with the Runner's loop; instead it duplicates the events
// WITHIN the returned batch (same coordinates repeated), which exercises the
// same dedup path for in-batch redelivery.
func (d *DuplicatingSource) ReadBatch(ctx context.Context, max int, wait time.Duration) ([]Event, error) {
	evs, err := d.inner.ReadBatch(ctx, max, wait)
	if err != nil || len(evs) == 0 {
		return evs, err
	}
	out := make([]Event, 0, len(evs)*2)
	out = append(out, evs...)
	out = append(out, evs...)
	return out, nil
}

func (d *DuplicatingSource) Commit(ctx context.Context, events []Event) error {
	// Commit only the unique coordinates (the duplicated slice carries the
	// same offsets); the highest offset is unchanged.
	return d.inner.Commit(ctx, events)
}

func (d *DuplicatingSource) Close() error { return d.inner.Close() }
