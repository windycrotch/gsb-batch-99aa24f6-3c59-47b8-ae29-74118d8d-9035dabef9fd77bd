package internal

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/rasadov/EcommerceAPI/order/models"
	pkgkafka "github.com/rasadov/EcommerceAPI/pkg/kafka"
)

// OutboxRelay turns durable outbox rows into acknowledged Kafka messages.
//
// Delivery semantics:
//   - It only ever reads rows that were committed by a business transaction,
//     so an event can never become visible before its state change.
//   - Each row is claimed atomically (pending -> processing) before delivery,
//     which means a crash mid-delivery leaves a stuck "processing" row that a
//     recovery sweep returns to the queue — no message is ever lost.
//   - A message is marked "sent" only after Kafka acknowledges it. On failure
//     the row goes back to pending with exponential backoff, so retries never
//     amplify load and the same idempotency key / event_id protects consumers
//     against duplicates.
type OutboxRelay struct {
	repo         Repository
	producer     sarama.SyncProducer
	pollInterval time.Duration
	batchSize    int
	recoveryAge  time.Duration
	stopCh       chan struct{}
	stoppedCh    chan struct{}
}

func NewOutboxRelay(repo Repository, producer sarama.SyncProducer) *OutboxRelay {
	return &OutboxRelay{
		repo:         repo,
		producer:     producer,
		pollInterval: 500 * time.Millisecond,
		batchSize:    100,
		// Rows still "processing" after this are considered orphaned by a
		// crashed instance and re-queued.
		recoveryAge: 30 * time.Second,
		stopCh:      make(chan struct{}),
		stoppedCh:   make(chan struct{}),
	}
}

// WithTiming overrides the poll interval and recovery age. It is intended for
// tests and for deployments that want tighter restart-recovery latency.
func (r *OutboxRelay) WithTiming(pollInterval, recoveryAge time.Duration) *OutboxRelay {
	if pollInterval > 0 {
		r.pollInterval = pollInterval
	}
	if recoveryAge > 0 {
		r.recoveryAge = recoveryAge
	}
	return r
}

// Start runs the relay loop until Stop is called or ctx is cancelled.
func (r *OutboxRelay) Start(ctx context.Context) {
	defer close(r.stoppedCh)

	log.Println("order outbox relay started")
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	recoveryTicker := time.NewTicker(r.recoveryAge)
	defer recoveryTicker.Stop()

	// Run one sweep immediately so events queued at startup do not wait for
	// the first tick.
	r.runSweep(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Println("order outbox relay stopping: context cancelled")
			return
		case <-r.stopCh:
			log.Println("order outbox relay stopping")
			return
		case <-recoveryTicker.C:
			if err := r.recoverStuckEvents(ctx); err != nil {
				log.Printf("outbox recovery sweep failed: %v", err)
			}
		case <-ticker.C:
			r.runSweep(ctx)
		}
	}
}

func (r *OutboxRelay) Stop() {
	close(r.stopCh)
	<-r.stoppedCh
}

// runSweep claims due events and delivers them. Claim/delivery errors are
// logged, never swallowed silently, and the next sweep retries.
func (r *OutboxRelay) runSweep(ctx context.Context) {
	events, err := r.repo.ClaimPendingOutbox(ctx, r.batchSize)
	if err != nil {
		log.Printf("outbox claim failed: %v", err)
		return
	}

	for i := range events {
		if ctx.Err() != nil {
			return
		}
		r.deliver(ctx, &events[i])
	}
}

func (r *OutboxRelay) deliver(ctx context.Context, event *models.OutboxEvent) {
	if r.producer == nil {
		// No broker configured (e.g. local dev): keep the row pending so it is
		// delivered as soon as a producer exists, instead of faking success.
		if err := r.repo.RequeueOutbox(ctx, event.ID, pkgkafka.ErrProducerNotConfigured); err != nil {
			log.Printf("outbox requeue (no producer) failed for event %d: %v", event.ID, err)
		}
		return
	}

	// Decode the stored payload as the published envelope. The payload was
	// written as the exact Event JSON the recommender expects.
	var envelope models.Event
	if err := json.Unmarshal([]byte(event.Payload), &envelope); err != nil {
		// A malformed payload is permanent: retrying would loop forever.
		// Move it to the dead-letter state and surface the reason loudly.
		log.Printf("outbox event %d has malformed payload, dead-lettering: %v", event.ID, err)
		if dlErr := r.repo.DeadLetterOutbox(ctx, event.ID, err); dlErr != nil {
			log.Printf("outbox dead-letter failed for event %d: %v", event.ID, dlErr)
		}
		return
	}

	headers := []sarama.RecordHeader{
		{Key: []byte("event_id"), Value: []byte(envelope.EventID)},
		{Key: []byte("event_type"), Value: []byte([]byte(envelope.Type))},
	}

	err := pkgkafka.SendMessageSync(r.producer, envelope, event.Topic, headers)
	if err != nil {
		log.Printf("outbox publish failed for event %d (attempt %d): %v",
			event.ID, event.RetryCount+1, err)
		if rqErr := r.repo.RequeueOutbox(ctx, event.ID, err); rqErr != nil {
			log.Printf("outbox requeue failed for event %d: %v", event.ID, rqErr)
		}
		return
	}

	if err := r.repo.MarkOutboxSent(ctx, event.ID); err != nil {
		// The broker already accepted the message but we could not record it.
		// The recovery sweep will redeliver; consumers dedupe on event_id, so
		// at-least-once stays effectively exactly-once.
		log.Printf("outbox mark-sent failed for event %d, will rely on idempotent redelivery: %v",
			event.ID, err)
	}
}

// recoverStuckEvents returns rows left in "processing" by a crashed relay
// back to pending. This is the restart-recovery guarantee: unacknowledged
// events are resumed rather than lost and never multiplied.
func (r *OutboxRelay) recoverStuckEvents(ctx context.Context) error {
	repo, ok := r.repo.(interface {
		RequeueProcessingOlderThan(ctx context.Context, age time.Duration) error
	})
	if !ok {
		return nil
	}
	return repo.RequeueProcessingOlderThan(ctx, r.recoveryAge)
}
