package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
)

// sinkAttemptTimeout bounds a single produce attempt. It keeps a wedged
// broker from stalling the sequential worker beyond the retry budget.
const sinkAttemptTimeout = 15 * time.Second

// CDCKafkaSink is the downstream producer for one pipeline. All Write calls
// for a pipeline are serialized by the pipeline's single processor goroutine,
// so retries never reorder events.
type CDCKafkaSink struct {
	conf   *config.KafkaSink
	writer *kafka.Writer
	policy RetryPolicy
}

func NewCDCKafkaSink(conf *config.KafkaSink) *CDCKafkaSink {
	addrs := conf.GetAddrList() // e.g. ["localhost:29092", "localhost:39092", "localhost:49092"]

	w := &kafka.Writer{
		Addr:                   kafka.TCP(addrs...),
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		BatchTimeout:           time.Millisecond * 5,
		WriteBackoffMin:        time.Millisecond * 5,
		WriteBackoffMax:        time.Millisecond * 100,
		BatchBytes:             10240,
	}

	return &CDCKafkaSink{
		conf:   conf,
		writer: w,
		policy: defaultRetryPolicy(),
	}
}

// Close releases the underlying Kafka writer. It is safe to call once during
// pipeline shutdown.
func (k *CDCKafkaSink) Close() error {
	if k == nil || k.writer == nil {
		return nil
	}
	if err := k.writer.Close(); err != nil {
		log.Warnf("kafka sink close returned error: %v", err)
		return err
	}
	return nil
}

// Write delivers the given events and blocks until they are acknowledged or
// the finite retry budget is exhausted. A non-nil error means the batch was
// not confirmed by the downstream; the caller must not advance the checkpoint.
//
// The events in a batch are produced as one kafka-go batch; callers currently
// pass a single event so per-pipeline ordering is strictly the order in which
// Write is invoked.
func (k *CDCKafkaSink) Write(msgs []cdc_event.CDCEvent, ctx context.Context) error {
	if len(msgs) == 0 {
		return nil
	}

	kmsgs := make([]kafka.Message, 0, len(msgs))
	for i := range msgs {
		msg := &msgs[i]
		payload, err := msg.ToJson()
		if err != nil {
			return fmt.Errorf("encode event %s.%s: %w", msg.Schema, msg.Table, err)
		}
		kmsgs = append(kmsgs, kafka.Message{
			Topic: msg.Kafka.Topic,
			Key:   []byte(msg.Kafka.Key),
			Value: []byte(payload),
		})
	}

	what := fmt.Sprintf("kafka sink write topic=%s events=%d", kmsgs[0].Topic, len(kmsgs))
	start := time.Now()

	err := retry(ctx, k.policy, what, func(attempt int) error {
		attemptCtx, cancel := context.WithTimeout(ctx, sinkAttemptTimeout)
		defer cancel()
		return k.writer.WriteMessages(attemptCtx, kmsgs...)
	})
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}

	log.Debugf("kafka write confirmed: topic=%s events=%d cost=%s", kmsgs[0].Topic, len(kmsgs), time.Since(start))
	return nil
}
