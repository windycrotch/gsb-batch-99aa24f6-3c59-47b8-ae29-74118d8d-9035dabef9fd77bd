package tests

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/rasadov/EcommerceAPI/order/internal"
	"github.com/rasadov/EcommerceAPI/order/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSyncProducer records delivered messages and can be configured to fail
// the first n attempts to exercise retry/backoff behaviour.
type fakeSyncProducer struct {
	mu          sync.Mutex
	delivered   []*sarama.ProducerMessage
	failNext    int
	closed      bool
	deadlineHit bool
}

func (f *fakeSyncProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext > 0 {
		f.failNext--
		return 0, 0, errors.New("simulated broker failure")
	}
	f.delivered = append(f.delivered, msg)
	return 0, int64(len(f.delivered)), nil
}

func (f *fakeSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	for _, m := range msgs {
		if _, _, err := f.SendMessage(m); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeSyncProducer) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeSyncProducer) TxnStatus() sarama.ProducerTxnStatusFlag { return 0 }
func (f *fakeSyncProducer) IsTransactional() bool                   { return false }
func (f *fakeSyncProducer) BeginTxn() error                         { return nil }
func (f *fakeSyncProducer) CommitTxn() error                        { return nil }
func (f *fakeSyncProducer) AbortTxn() error                         { return nil }
func (f *fakeSyncProducer) AddOffsetsToTxn(map[string][]*sarama.PartitionOffsetMetadata, string) error {
	return nil
}
func (f *fakeSyncProducer) AddMessageToTxn(*sarama.ConsumerMessage, string, *string) error {
	return nil
}

func (f *fakeSyncProducer) snapshot() []*sarama.ProducerMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*sarama.ProducerMessage, len(f.delivered))
	copy(out, f.delivered)
	return out
}

func newTestOutboxEvent(idempotencyKey string, productID string) *models.OutboxEvent {
	now := time.Now().UTC()
	return &models.OutboxEvent{
		IdempotencyKey: idempotencyKey,
		Topic:          "interaction_events",
		EventType:      "purchase",
		Payload: `{"event_id":"` + idempotencyKey + `","type":"purchase","data":` +
			`{"user_id":1,"product_id":"` + productID + `"}}`,
		Status:      models.OutboxStatusPending,
		AvailableAt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func TestOutboxRelay_DeliversPendingEventsAndMarksSent(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	require.NoError(t, repo.EnqueueOutbox(ctx, newTestOutboxEvent("purchase:1:p1", "p1")))
	require.NoError(t, repo.EnqueueOutbox(ctx, newTestOutboxEvent("purchase:1:p2", "p2")))

	producer := &fakeSyncProducer{}
	relay := internal.NewOutboxRelay(repo, producer).WithTiming(50*time.Millisecond, 200*time.Millisecond)

	go relay.Start(ctx)
	defer relay.Stop()

	require.Eventually(t, func() bool {
		return len(producer.snapshot()) == 2
	}, 3*time.Second, 25*time.Millisecond)

	delivered := producer.snapshot()
	assert.Len(t, delivered, 2)

	var sent int64
	db.Model(&models.OutboxEvent{}).Where("status = ?", models.OutboxStatusSent).Count(&sent)
	assert.Equal(t, int64(2), sent)
}

func TestOutboxRelay_RetriesAfterTransientFailureWithoutAmplification(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	require.NoError(t, repo.EnqueueOutbox(ctx, newTestOutboxEvent("purchase:2:p1", "p1")))

	producer := &fakeSyncProducer{failNext: 2}
	relay := internal.NewOutboxRelay(repo, producer).WithTiming(50*time.Millisecond, 200*time.Millisecond)

	go relay.Start(ctx)
	defer relay.Stop()

	// Exactly one message must be delivered in the end despite two failed
	// attempts — retries must not multiply the business event.
	require.Eventually(t, func() bool {
		return len(producer.snapshot()) == 1
	}, 5*time.Second, 25*time.Millisecond)

	time.Sleep(100 * time.Millisecond)
	assert.Len(t, producer.snapshot(), 1, "event must be delivered exactly once")

	var stored models.OutboxEvent
	require.NoError(t, db.First(&stored).Error)
	assert.Equal(t, models.OutboxStatusSent, stored.Status)
	assert.GreaterOrEqual(t, stored.RetryCount, 1)
}

func TestOutboxRelay_RecoversStuckProcessingEventsAfterRestart(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()

	// Simulate a relay that claimed an event then crashed: row is stuck in
	// processing with an old updated_at.
	stuck := newTestOutboxEvent("purchase:3:p1", "p1")
	stuck.Status = models.OutboxStatusProcessing
	stuck.UpdatedAt = time.Now().UTC().Add(-2 * time.Minute)
	require.NoError(t, db.Create(stuck).Error)

	producer := &fakeSyncProducer{}
	relay := internal.NewOutboxRelay(repo, producer).
		WithTiming(50*time.Millisecond, 200*time.Millisecond)

	go relay.Start(ctx)
	defer relay.Stop()

	require.Eventually(t, func() bool {
		return len(producer.snapshot()) == 1
	}, 5*time.Second, 50*time.Millisecond)

	var stored models.OutboxEvent
	require.NoError(t, db.First(&stored, stuck.ID).Error)
	assert.Equal(t, models.OutboxStatusSent, stored.Status)
}

// TestConcurrentPaymentCallbacks_ConvergeOnce is the central correctness
// guarantee: many concurrent duplicate callbacks for one order must converge
// to a single paid state and produce exactly one purchase event per line.
func TestConcurrentPaymentCallbacks_ConvergeOnce(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	order := createSampleOrder(99)
	require.NoError(t, repo.PutOrder(ctx, order))

	const callbacks = 50
	var wg sync.WaitGroup
	errs := make(chan error, callbacks)
	wg.Add(callbacks)
	for i := 0; i < callbacks; i++ {
		go func() {
			defer wg.Done()
			_, cbErr := repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), models.PaymentStatusPaid)
			if cbErr != nil {
				errs <- cbErr
			}
		}()
	}
	wg.Wait()
	close(errs)
	for cbErr := range errs {
		t.Errorf("unexpected callback error: %v", cbErr)
	}

	var saved models.Order
	require.NoError(t, db.First(&saved, order.ID).Error)
	assert.Equal(t, models.PaymentStatusPaid, saved.PaymentStatus)

	var events []models.OutboxEvent
	require.NoError(t, db.Where("event_type = ?", "purchase").Find(&events).Error)
	// Two lines on the sample order => exactly two events, never 50*2.
	assert.Len(t, events, 2)

	keys := map[string]bool{}
	for _, e := range events {
		assert.False(t, keys[e.IdempotencyKey], "duplicate idempotency key: %s", e.IdempotencyKey)
		keys[e.IdempotencyKey] = true
	}
}

// TestConcurrentClaimsReturnDisjointEvents is the multi-instance safety
// guarantee: two relays claiming at the same time must never receive the same
// event, so at-least-once delivery cannot become duplicate delivery from
// competing relays.
func TestConcurrentClaimsReturnDisjointEvents(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	const total = 50
	for i := 0; i < total; i++ {
		require.NoError(t, repo.EnqueueOutbox(ctx,
			newTestOutboxEvent(fmt.Sprintf("purchase:cc:%d", i), fmt.Sprintf("p%d", i))))
	}

	var mu sync.Mutex
	seen := map[uint64]int{}
	var wg sync.WaitGroup
	const relays = 4
	wg.Add(relays)
	for r := 0; r < relays; r++ {
		go func() {
			defer wg.Done()
			// Each relay keeps claiming until there is nothing left.
			for {
				events, claimErr := repo.ClaimPendingOutbox(ctx, 10)
				if claimErr != nil {
					t.Errorf("claim error: %v", claimErr)
					return
				}
				if len(events) == 0 {
					return
				}
				mu.Lock()
				for _, e := range events {
					seen[e.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	assert.Len(t, seen, total, "every event must be claimed exactly once")
	for id, count := range seen {
		assert.Equal(t, 1, count, "event %d claimed by more than one relay", id)
	}

	// Nothing left in pending; all rows are processing with distinct tokens.
	var pendingCount int64
	db.Model(&models.OutboxEvent{}).Where("status = ?", models.OutboxStatusPending).Count(&pendingCount)
	assert.Equal(t, int64(0), pendingCount)

	var distinctTokens int64
	db.Model(&models.OutboxEvent{}).Where("claim_token IS NOT NULL").
		Distinct("claim_token").Count(&distinctTokens)
	assert.GreaterOrEqual(t, distinctTokens, int64(1))
}

// TestOutboxRelay_NoProducerKeepsEventsPending verifies that without a broker
// the outbox does not fake success: events stay recoverable instead of being
// dropped.
func TestOutboxRelay_NoProducerKeepsEventsPending(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	require.NoError(t, repo.EnqueueOutbox(ctx, newTestOutboxEvent("purchase:4:p1", "p1")))

	relay := internal.NewOutboxRelay(repo, nil).WithTiming(50*time.Millisecond, 200*time.Millisecond)
	go relay.Start(ctx)
	defer relay.Stop()

	// Give the relay a couple of sweeps to attempt (and requeue) the event.
	time.Sleep(300 * time.Millisecond)

	var count int64
	db.Model(&models.OutboxEvent{}).
		Where("status <> ?", models.OutboxStatusSent).
		Count(&count)
	assert.Equal(t, int64(1), count, "event must remain recoverable when no producer is configured")
}

// TestOutboxRelay_MalformedPayloadGoesToDeadLetter ensures an unparseable
// payload is parked permanently rather than retried in an infinite loop.
func TestOutboxRelay_MalformedPayloadGoesToDeadLetter(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	bad := newTestOutboxEvent("purchase:5:p1", "p1")
	bad.Payload = "{not valid json"
	require.NoError(t, repo.EnqueueOutbox(ctx, bad))

	producer := &fakeSyncProducer{}
	relay := internal.NewOutboxRelay(repo, producer).WithTiming(50*time.Millisecond, 200*time.Millisecond)
	go relay.Start(ctx)
	defer relay.Stop()

	require.Eventually(t, func() bool {
		var stored models.OutboxEvent
		if err := db.First(&stored, bad.ID).Error; err != nil {
			return false
		}
		return stored.Status == models.OutboxStatusDeadLetter
	}, 3*time.Second, 25*time.Millisecond)

	assert.Empty(t, producer.snapshot(), "a malformed event must never be published")

	var stored models.OutboxEvent
	require.NoError(t, db.First(&stored, bad.ID).Error)
	assert.NotEmpty(t, stored.LastError)
}
