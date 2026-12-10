package tests

import (
	"context"
	"errors"
	"fmt"
	"log"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/rasadov/EcommerceAPI/order/internal"
	"github.com/rasadov/EcommerceAPI/order/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func setupBenchmarkDB(b *testing.B) *gorm.DB {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(b, err)

	// A shared in-memory SQLite database is scoped to one connection; pin the
	// pool so every goroutine sees the migrated schema. Production uses
	// PostgreSQL where row locks provide real concurrent serialization.
	sqlDB, err := db.DB()
	require.NoError(b, err)
	sqlDB.SetMaxOpenConns(1)

	err = db.AutoMigrate(&models.Order{}, &models.ProductsInfo{}, &models.OutboxEvent{})
	require.NoError(b, err)

	return db
}

func setupBenchmarkRepository(b *testing.B) internal.Repository {
	db := setupBenchmarkDB(b)
	r, err := internal.NewPostgresRepository(db)
	if err != nil {
		b.Fatal(err)
	}
	return r
}

func setupTestDB(t *testing.T) *gorm.DB {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)

	err = db.AutoMigrate(&models.Order{}, &models.ProductsInfo{}, &models.OutboxEvent{})
	require.NoError(t, err)

	return db
}

func setupTestRepository(t *testing.T) internal.Repository {
	db := setupTestDB(t)
	r, err := internal.NewPostgresRepository(db)
	if err != nil {
		log.Println(err)
	}
	return r
}

func createSampleOrder(accountID uint64) *models.Order {
	return &models.Order{
		AccountID:  accountID,
		TotalPrice: 99.99,
		CreatedAt:  time.Now().UTC(),
		Products: []*models.OrderedProduct{
			{
				ID:       "product-1",
				Name:     "Product One",
				Price:    49.99,
				Quantity: 1,
			},
			{
				ID:       "product-2",
				Name:     "Product Two",
				Price:    50.00,
				Quantity: 2,
			},
		},
	}
}

func TestRepository_PutOrder(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	order := createSampleOrder(1)

	t.Run("successful order creation", func(t *testing.T) {
		err := repo.PutOrder(ctx, order)

		assert.NoError(t, err)
		assert.NotZero(t, order.ID)

		var savedOrder models.Order
		err = db.First(&savedOrder, order.ID).Error
		assert.NoError(t, err)
		assert.Equal(t, uint64(1), savedOrder.AccountID)
		assert.InDelta(t, 99.99, savedOrder.TotalPrice, 0.001)

		var productInfos []models.ProductsInfo
		err = db.Where("order_id = ?", order.ID).Find(&productInfos).Error
		assert.NoError(t, err)
		assert.Len(t, productInfos, 2)
		assert.Equal(t, "product-1", productInfos[0].ProductID)
		assert.Equal(t, 1, productInfos[0].Quantity)
		assert.Equal(t, "product-2", productInfos[1].ProductID)
		assert.Equal(t, 2, productInfos[1].Quantity)
	})

	t.Run("order with no products", func(t *testing.T) {
		emptyOrder := &models.Order{
			AccountID:  2,
			TotalPrice: 10.00,
			CreatedAt:  time.Now().UTC(),
		}

		err := repo.PutOrder(ctx, emptyOrder)

		assert.NoError(t, err)
		assert.NotZero(t, emptyOrder.ID)

		var productInfos []models.ProductsInfo
		err = db.Where("order_id = ?", emptyOrder.ID).Find(&productInfos).Error
		assert.NoError(t, err)
		assert.Len(t, productInfos, 0)
	})

	t.Run("context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		newOrder := createSampleOrder(3)

		err := repo.PutOrder(ctx, newOrder)
		if err != nil {
			t.Logf("Expected behavior: context cancellation handled: %v", err)
		}
	})
}

func TestRepository_GetOrdersForAccount(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()

	order := createSampleOrder(55)
	require.NoError(t, repo.PutOrder(ctx, order))
	_, err = repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), models.PaymentStatusPaid)
	require.NoError(t, err)

	// An order belonging to another account must never leak into the result.
	other := createSampleOrder(56)
	require.NoError(t, repo.PutOrder(ctx, other))

	orders, err := repo.GetOrdersForAccount(ctx, 55)
	require.NoError(t, err)
	require.Len(t, orders, 1)

	got := orders[0]
	assert.Equal(t, uint(order.ID), got.ID)
	assert.Equal(t, models.PaymentStatusPaid, got.PaymentStatus,
		"order detail must reflect the converged payment status")
	require.Len(t, got.Products, 2)

	lineIDs := map[string]uint32{}
	for _, p := range got.Products {
		lineIDs[p.ID] = p.Quantity
	}
	assert.Equal(t, uint32(1), lineIDs["product-1"])
	assert.Equal(t, uint32(2), lineIDs["product-2"])

	// Unknown account returns an empty slice without error.
	empty, err := repo.GetOrdersForAccount(ctx, 999999)
	require.NoError(t, err)
	assert.Empty(t, empty)
}

func TestRepository_UpdateOrderPaymentStatus(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	order := createSampleOrder(1)

	err = repo.PutOrder(ctx, order)
	require.NoError(t, err)

	t.Run("successful payment status update enquees purchase outbox events", func(t *testing.T) {
		alreadyApplied, err := repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), "paid")

		assert.NoError(t, err)
		assert.False(t, alreadyApplied)

		var savedOrder models.Order
		err = db.First(&savedOrder, order.ID).Error
		assert.NoError(t, err)
		assert.Equal(t, "paid", savedOrder.PaymentStatus)

		// One purchase event per order line, written transactionally.
		var events []models.OutboxEvent
		err = db.Where("event_type = ?", "purchase").Find(&events).Error
		require.NoError(t, err)
		assert.Len(t, events, 2)
		for _, e := range events {
			assert.Equal(t, models.OutboxStatusPending, e.Status)
			assert.NotEmpty(t, e.IdempotencyKey)
			assert.Contains(t, e.Payload, "purchase")
		}
	})

	t.Run("duplicate paid callback is a side-effect-free no-op", func(t *testing.T) {
		alreadyApplied, err := repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), "paid")

		assert.NoError(t, err)
		assert.True(t, alreadyApplied)

		// No additional outbox rows: still exactly the two from first update.
		var count int64
		db.Model(&models.OutboxEvent{}).Where("event_type = ?", "purchase").Count(&count)
		assert.Equal(t, int64(2), count)

		var savedOrder models.Order
		err = db.First(&savedOrder, order.ID).Error
		assert.NoError(t, err)
		assert.Equal(t, "paid", savedOrder.PaymentStatus)
	})

	t.Run("illegal transition is rejected", func(t *testing.T) {
		// paid -> pending is not an allowed edge.
		_, err := repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), "pending")
		assert.Error(t, err)
		assert.ErrorIs(t, err, internal.ErrPaymentStatusConflict)

		// Status must be unchanged.
		var savedOrder models.Order
		err = db.First(&savedOrder, order.ID).Error
		assert.NoError(t, err)
		assert.Equal(t, "paid", savedOrder.PaymentStatus)
	})

	t.Run("invalid status value is rejected", func(t *testing.T) {
		_, err := repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), "not-a-real-status")
		assert.Error(t, err)
		assert.ErrorIs(t, err, internal.ErrInvalidPaymentStatus)
	})

	t.Run("update non-existent order returns not found", func(t *testing.T) {
		_, err := repo.UpdateOrderPaymentStatus(ctx, 99999, "paid")

		assert.Error(t, err)
		assert.ErrorIs(t, err, internal.ErrOrderNotFound)
	})

	t.Run("context cancellation", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := repo.UpdateOrderPaymentStatus(cancelledCtx, uint64(order.ID), "failed")
		if err != nil {
			t.Logf("Context cancellation handled: %v", err)
		}
	})
}

func TestRepository_PaymentStateMachine(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()

	// pending -> failed -> paid is a legal recovery path, and only the final
	// paid transition emits purchase events.
	order := createSampleOrder(7)
	require.NoError(t, repo.PutOrder(ctx, order))

	_, err = repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), models.PaymentStatusFailed)
	require.NoError(t, err)

	var saved models.Order
	require.NoError(t, db.First(&saved, order.ID).Error)
	assert.Equal(t, models.PaymentStatusFailed, saved.PaymentStatus)

	var eventCount int64
	db.Model(&models.OutboxEvent{}).Count(&eventCount)
	assert.Equal(t, int64(0), eventCount, "failed payment must not emit purchase events")

	_, err = repo.UpdateOrderPaymentStatus(ctx, uint64(order.ID), models.PaymentStatusPaid)
	require.NoError(t, err)

	require.NoError(t, db.First(&saved, order.ID).Error)
	assert.Equal(t, models.PaymentStatusPaid, saved.PaymentStatus)

	db.Model(&models.OutboxEvent{}).Count(&eventCount)
	assert.Equal(t, int64(2), eventCount, "paid transition emits one event per line")
}

func TestRepository_OutboxLifecycle(t *testing.T) {
	db := setupTestDB(t)
	repo, err := internal.NewPostgresRepository(db)
	require.NoError(t, err)
	defer repo.Close()

	ctx := context.Background()
	now := time.Now().UTC()
	event := &models.OutboxEvent{
		IdempotencyKey: "purchase:100:product-x",
		Topic:          "interaction_events",
		EventType:      "purchase",
		Payload:        `{"event_id":"purchase:100:product-x","type":"purchase","data":{"user_id":1,"product_id":"product-x"}}`,
		Status:         models.OutboxStatusPending,
		AvailableAt:    now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	require.NoError(t, repo.EnqueueOutbox(ctx, event))

	t.Run("duplicate idempotency key is rejected distinctly", func(t *testing.T) {
		dup := *event
		err := repo.EnqueueOutbox(ctx, &dup)
		assert.ErrorIs(t, err, internal.ErrEventAlreadyEnqueued)
	})

	t.Run("claim moves pending rows to processing once", func(t *testing.T) {
		claimed, err := repo.ClaimPendingOutbox(ctx, 10)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		assert.Equal(t, models.OutboxStatusProcessing, claimed[0].Status)

		// A second claim must not return the already processing row.
		again, err := repo.ClaimPendingOutbox(ctx, 10)
		require.NoError(t, err)
		assert.Empty(t, again)
	})

	t.Run("mark sent completes the lifecycle", func(t *testing.T) {
		require.NoError(t, repo.MarkOutboxSent(ctx, event.ID))
		var stored models.OutboxEvent
		require.NoError(t, db.First(&stored, event.ID).Error)
		assert.Equal(t, models.OutboxStatusSent, stored.Status)
		assert.NotNil(t, stored.ProcessedAt)
	})

	t.Run("requeue with backoff returns event to pending", func(t *testing.T) {
		require.NoError(t, repo.RequeueOutbox(ctx, event.ID, errors.New("broker down")))
		var stored models.OutboxEvent
		require.NoError(t, db.First(&stored, event.ID).Error)
		assert.Equal(t, models.OutboxStatusPending, stored.Status)
		assert.Equal(t, 1, stored.RetryCount)
		assert.Equal(t, "broker down", stored.LastError)
		assert.True(t, stored.AvailableAt.After(now))
	})

	t.Run("restart recovery re-queues stuck processing rows", func(t *testing.T) {
		stuck := &models.OutboxEvent{
			IdempotencyKey: "purchase:101:product-y",
			Topic:          "interaction_events",
			EventType:      "purchase",
			Payload:        `{}`,
			Status:         models.OutboxStatusProcessing,
			AvailableAt:    now,
			CreatedAt:      now.Add(-time.Hour),
			UpdatedAt:      now.Add(-time.Hour),
		}
		require.NoError(t, db.Create(stuck).Error)

		require.NoError(t, repo.RequeueProcessingOlderThan(ctx, time.Minute))

		var stored models.OutboxEvent
		require.NoError(t, db.First(&stored, stuck.ID).Error)
		assert.Equal(t, models.OutboxStatusPending, stored.Status)
	})

	t.Run("dead letter parks an event out of the retry loop", func(t *testing.T) {
		dl := &models.OutboxEvent{
			IdempotencyKey: "purchase:102:product-z",
			Topic:          "interaction_events",
			EventType:      "purchase",
			Payload:        `{bad`,
			Status:         models.OutboxStatusProcessing,
			AvailableAt:    now,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		require.NoError(t, db.Create(dl).Error)

		require.NoError(t, repo.DeadLetterOutbox(ctx, dl.ID, errors.New("invalid character")))

		var stored models.OutboxEvent
		require.NoError(t, db.First(&stored, dl.ID).Error)
		assert.Equal(t, models.OutboxStatusDeadLetter, stored.Status)
		assert.Equal(t, "invalid character", stored.LastError)

		// The relay's pending claim must never pick up a dead-lettered row.
		claimed, claimErr := repo.ClaimPendingOutbox(ctx, 100)
		require.NoError(t, claimErr)
		for _, c := range claimed {
			assert.NotEqual(t, dl.ID, c.ID)
		}
	})
}

func TestRepository_Close(t *testing.T) {
	repo := setupTestRepository(t)

	assert.NotPanics(t, func() {
		repo.Close()
	})

	ctx := context.Background()
	order := createSampleOrder(1)

	err := repo.PutOrder(ctx, order)
	assert.Error(t, err)
}

func BenchmarkPostgresRepository_PutOrder(b *testing.B) {
	repo := setupBenchmarkRepository(b)
	defer repo.Close()

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		order := &models.Order{
			AccountID:  uint64(i + 1),
			TotalPrice: float64(i) * 10.5,
			CreatedAt:  time.Now().UTC(),
			Products: []*models.OrderedProduct{
				{
					ID:       fmt.Sprintf("product-%d", i),
					Quantity: 1,
				},
			},
		}

		err := repo.PutOrder(ctx, order)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestWithTimeout(t *testing.T) {
	repo := setupTestRepository(t)
	defer repo.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	order := createSampleOrder(1)

	err := repo.PutOrder(ctx, order)
	if err != nil {
		t.Logf("Operation timed out as expected: %v", err)
	}
}
