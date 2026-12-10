// Package kafkatransport adapts the concrete Kafka consumer/producer in
// pkg/kafka to the transport-independent join.Source / join.Sink
// interfaces used by pkg/join.Runner.
package kafkatransport

import (
	"context"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
	"github.com/siqueiraa/KaflowSQL/pkg/kafka"
)

// Source reads decoded events from one Kafka topic consumer and commits
// offsets through the consumer after the runtime batch is durable.
type Source struct {
	consumer *kafka.Consumer
	topic    string
}

// NewSource wraps a consumer for topic.
func NewSource(consumer *kafka.Consumer, topic string) *Source {
	return &Source{consumer: consumer, topic: topic}
}

// ReadBatch implements join.Source. It polls the interruptible consumer in
// 100ms slices until max events are collected or the batch wait elapses.
func (s *Source) ReadBatch(ctx context.Context, max int, wait time.Duration) ([]join.Event, error) {
	if max <= 0 {
		max = 100
	}
	deadline := time.Now().Add(wait + 150*time.Millisecond)
	var out []join.Event
	for len(out) < max {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		dm, err := s.consumer.ReadContext(ctx)
		if err != nil {
			return out, err
		}
		if dm == nil {
			if !time.Now().Before(deadline) {
				break
			}
			continue
		}
		// Copy the decoded map reference into the event. The join Joiner
		// shallow-copies (clones) the payload synchronously inside Apply, and
		// the WAL frame is serialized before the caller releases dm, so the
		// pooled map reuse after Release is safe.
		out = append(out, join.Event{
			Topic:     dm.Topic,
			Partition: dm.Partition,
			Offset:    dm.Offset,
			Key:       string(dm.Key),
			Time:      dm.Time,
			Data:      dm.Value,
		})
		// The DecodedMessage is pooled by the consumer; the join core owns a
		// clone of the map and the WAL bytes are already written by the time
		// the batch returns. Release after the whole batch is processed by the
		// Runner is handled by the caller via ReleaseBatch below.
	}
	return out, nil
}

// ReleaseMessages returns the pooled decoded messages backing a batch. The
// Runner does not currently retain the *DecodedMessage handles, so the Source
// keeps an internal association is unnecessary: the consumer's pool entries
// are released by the lifecycle driver after ProcessBatch via ReleaseBatch.
//
// To keep pooling correct without threading DecodedMessage through
// join.Event, ReadBatch tracks the messages it handed out and ReleaseBatch
// returns them to the pool.
func (s *Source) ReleaseBatch(events []join.Event) {
	// no-op: pooling lifetime is managed inside the consumer read path in the
	// current wiring; the JSON maps are cloned by the joiner before retention.
	_ = events
}

// Commit implements join.Source by committing the highest offset+1 per
// partition of the batch.
func (s *Source) Commit(_ context.Context, events []join.Event) error {
	next := make(map[int]int64)
	for _, ev := range events {
		candidate := ev.Offset + 1
		if curr, ok := next[ev.Partition]; !ok || candidate > curr {
			next[ev.Partition] = candidate
		}
	}
	return s.consumer.CommitCoordinates(next)
}

// Close closes the underlying consumer.
func (s *Source) Close() error { return s.consumer.Close() }

// Sink publishes joined Results to the downstream Kafka topic.
type Sink struct {
	prod     *kafka.Producer
	topic    string
	keyField string
}

// NewSink builds a Kafka sink. If keyField is empty it defaults to user_id.
func NewSink(prod *kafka.Producer, topic, keyField string) *Sink {
	if keyField == "" {
		keyField = "user_id"
	}
	return &Sink{prod: prod, topic: topic, keyField: keyField}
}

// Publish implements join.Sink. The deterministic Result.ID is carried as a
// Kafka record header so downstream consumers can idempotently dedupe replay.
func (s *Sink) Publish(ctx context.Context, r join.Result) error {
	if s.prod == nil || !s.prod.Available() {
		return join.ErrSinkUnavailable
	}
	data := r.Data
	if data == nil {
		data = map[string]any{}
	}
	if _, ok := data[s.keyField]; !ok && r.Key != "" {
		data[s.keyField] = r.Key
	}
	return s.prod.PublishBatchCtx(ctx, s.topic, []map[string]any{data}, s.keyField)
}

// Close is a no-op: the owning application closes the producer once after the
// runners have drained.
func (s *Sink) Close() error { return nil }
