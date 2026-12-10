package internal

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/rasadov/EcommerceAPI/order/models"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Repository interface {
	Close()
	// PutOrder persists an order together with its order lines in one
	// transaction. No events are written here — purchase events are only
	// created once payment is confirmed.
	PutOrder(ctx context.Context, order *models.Order) error
	GetOrdersForAccount(ctx context.Context, accountId uint64) ([]*models.Order, error)
	// UpdateOrderPaymentStatus applies the payment state machine to an order.
	// When the transition is pending -> paid it additionally writes one
	// purchase outbox event per order line, all inside a single transaction,
	// guaranteeing the event exists if and only if the status update commits.
	UpdateOrderPaymentStatus(ctx context.Context, orderId uint64, status string) (alreadyApplied bool, err error)
	// EnqueueOutbox writes a single outbox row. A duplicate idempotency key
	// returns ErrEventAlreadyEnqueued so callers can treat it as success.
	EnqueueOutbox(ctx context.Context, event *models.OutboxEvent) error
	// ClaimPendingOutbox atomically marks up to batchSize due events as
	// processing and returns them for delivery.
	ClaimPendingOutbox(ctx context.Context, batchSize int) ([]models.OutboxEvent, error)
	// MarkOutboxSent marks an event as delivered.
	MarkOutboxSent(ctx context.Context, eventID uint64) error
	// RequeueOutbox returns an event to pending with exponential backoff so it
	// can be picked up again after a transient publish failure.
	RequeueOutbox(ctx context.Context, eventID uint64, cause error) error
	// RequeueProcessingOlderThan recovers events stuck in processing because
	// the relay instance that claimed them died before acknowledging them.
	RequeueProcessingOlderThan(ctx context.Context, age time.Duration) error
	// DeadLetterOutbox parks an event that can never be delivered successfully
	// (e.g. unparseable payload) so it does not consume retry budget forever.
	DeadLetterOutbox(ctx context.Context, eventID uint64, cause error) error
}

type postgresRepository struct {
	db *gorm.DB
}

func NewPostgresRepository(db *gorm.DB) (Repository, error) {
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}

	err = sqlDB.Ping()
	if err != nil {
		return nil, err
	}

	err = db.AutoMigrate(&models.Order{}, &models.ProductsInfo{}, &models.OutboxEvent{})
	if err != nil {
		return nil, err
	}

	return &postgresRepository{db}, nil
}

func (repository *postgresRepository) Close() {
	sqlDB, err := repository.db.DB()
	if err == nil {
		err = sqlDB.Close()
		if err != nil {
			log.Println("Error closing postgres repository")
			log.Println(err)
		}
	}
}

func (repository *postgresRepository) PutOrder(ctx context.Context, order *models.Order) error {
	if order.PaymentStatus == "" {
		order.PaymentStatus = models.PaymentStatusPending
	}

	err := repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(order).Error; err != nil {
			return err
		}

		for _, product := range order.Products {
			orderedProduct := models.ProductsInfo{
				OrderID:   order.ID,
				ProductID: product.ID,
				Quantity:  int(product.Quantity),
			}
			if err := tx.Create(&orderedProduct).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("persist order: %w", err)
	}

	return nil
}

// GetOrdersForAccount returns every order of the account including its lines
// and current payment status. It uses separate indexed queries instead of a
// JOIN so that (a) it works identically on PostgreSQL and SQLite, and (b) the
// hot read path stays cheap under concurrent write load.
func (repository *postgresRepository) GetOrdersForAccount(ctx context.Context, accountId uint64) ([]*models.Order, error) {
	var orders []*models.Order
	err := repository.db.WithContext(ctx).
		Table("orders").
		Select("id, created_at, account_id, total_price, status, payment_status").
		Where("account_id = ?", accountId).
		Order("id DESC").
		Find(&orders).Error
	if err != nil {
		return nil, fmt.Errorf("query orders: %w", err)
	}
	if len(orders) == 0 {
		return orders, nil
	}

	orderIDs := make([]uint, 0, len(orders))
	for _, o := range orders {
		orderIDs = append(orderIDs, o.ID)
	}

	var lines []models.ProductsInfo
	err = repository.db.WithContext(ctx).
		Where("order_id IN ?", orderIDs).
		Order("id ASC").
		Find(&lines).Error
	if err != nil {
		return nil, fmt.Errorf("query order lines: %w", err)
	}

	linesByOrder := make(map[uint][]models.ProductsInfo, len(orders))
	for i := range lines {
		linesByOrder[lines[i].OrderID] = append(linesByOrder[lines[i].OrderID], lines[i])
	}

	for _, o := range orders {
		for _, line := range linesByOrder[o.ID] {
			o.Products = append(o.Products, &models.OrderedProduct{
				ID:       line.ProductID,
				Quantity: uint32(line.Quantity),
			})
		}
	}

	return orders, nil
}

// allowedPaymentTransitions defines the only legal payment state machine edges.
var allowedPaymentTransitions = map[string]map[string]bool{
	models.PaymentStatusPending: {
		models.PaymentStatusPaid:      true,
		models.PaymentStatusFailed:    true,
		models.PaymentStatusCancelled: true,
	},
	models.PaymentStatusFailed: {
		models.PaymentStatusPaid:      true,
		models.PaymentStatusCancelled: true,
	},
	// A paid order stays paid; repeated success callbacks converge here.
	models.PaymentStatusPaid: {
		models.PaymentStatusPaid: true,
	},
	// A cancelled order is terminal.
	models.PaymentStatusCancelled: {
		models.PaymentStatusCancelled: true,
	},
}

func isValidPaymentStatus(status string) bool {
	switch status {
	case models.PaymentStatusPending,
		models.PaymentStatusPaid,
		models.PaymentStatusFailed,
		models.PaymentStatusCancelled:
		return true
	}
	return false
}

// UpdateOrderPaymentStatus is the idempotent, event-safe heart of the payment
// pipeline.
//
// Returns alreadyApplied=true when an identical callback for an already paid
// order arrives: the order keeps its deterministic state and no new event is
// produced.
func (repository *postgresRepository) UpdateOrderPaymentStatus(ctx context.Context, orderId uint64, status string) (bool, error) {
	if !isValidPaymentStatus(status) {
		return false, fmt.Errorf("%w: %q", ErrInvalidPaymentStatus, status)
	}

	alreadyApplied := false

	err := repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var order models.Order

		// Row lock serializes concurrent callbacks targeting the same order.
		// FOR UPDATE falls back to a plain row scan on SQLite (tests), where
		// writes are serialized by the database anyway.
		query := tx.Clauses(clause.Locking{Strength: "UPDATE"})
		if err := query.First(&order, orderId).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return fmt.Errorf("%w: id=%d", ErrOrderNotFound, orderId)
			}
			return fmt.Errorf("load order for status update: %w", err)
		}

		if order.PaymentStatus == status {
			// Duplicate identical callback — converge without side effects.
			alreadyApplied = true
			return nil
		}

		edges, known := allowedPaymentTransitions[order.PaymentStatus]
		if !known || !edges[status] {
			return fmt.Errorf("%w: %s -> %s for order %d",
				ErrPaymentStatusConflict, order.PaymentStatus, status, orderId)
		}

		if err := tx.Model(&models.Order{}).
			Where("id = ? AND payment_status = ?", orderId, order.PaymentStatus).
			Update("payment_status", status).Error; err != nil {
			return fmt.Errorf("persist payment status: %w", err)
		}

		// Purchase events become visible only when an order reaches paid.
		// They are written in this same transaction, so a rollback leaves no
		// enqueued event behind.
		if status == models.PaymentStatusPaid {
			var lines []models.ProductsInfo
			if err := tx.Where("order_id = ?", orderId).Find(&lines).Error; err != nil {
				return fmt.Errorf("load order lines for outbox: %w", err)
			}

			now := time.Now().UTC()
			for _, line := range lines {
				// One deterministic event per (order, product line). The
				// unique idempotency key makes duplicate enqueue impossible
				// even if this path is ever re-entered.
				key := fmt.Sprintf("purchase:%d:%s", orderId, line.ProductID)
				envelope := models.Event{
					EventID: key,
					Type:    "purchase",
					EventData: models.EventData{
						AccountId: int(order.AccountID),
						ProductId: line.ProductID,
					},
				}
				rawPayload, err := json.Marshal(envelope)
				if err != nil {
					return fmt.Errorf("marshal purchase event: %w", err)
				}
				event := models.OutboxEvent{
					IdempotencyKey: key,
					Topic:          "interaction_events",
					EventType:      "purchase",
					Payload:        string(rawPayload),
					Status:         models.OutboxStatusPending,
					AvailableAt:    now,
					CreatedAt:      now,
					UpdatedAt:      now,
				}
				if err := tx.Create(&event).Error; err != nil {
					if isUniqueViolation(err) {
						// Event already durably recorded — treat as success.
						continue
					}
					return fmt.Errorf("enqueue purchase event: %w", err)
				}
			}
		}

		return nil
	})
	if err != nil {
		return false, err
	}

	return alreadyApplied, nil
}

func (repository *postgresRepository) EnqueueOutbox(ctx context.Context, event *models.OutboxEvent) error {
	if event.Status == "" {
		event.Status = models.OutboxStatusPending
	}
	now := time.Now().UTC()
	if event.CreatedAt.IsZero() {
		event.CreatedAt = now
	}
	event.UpdatedAt = now

	err := repository.db.WithContext(ctx).Create(event).Error
	if err != nil {
		if isUniqueViolation(err) {
			return ErrEventAlreadyEnqueued
		}
		return fmt.Errorf("enqueue outbox event: %w", err)
	}
	return nil
}

// newClaimToken returns a per-transaction unique token. crypto/rand makes it
// unique across relay instances and restarts without needing coordination.
func newClaimToken() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

// ClaimPendingOutbox atomically marks due events as processing under a unique
// claim token, then returns only the rows this call actually claimed. The
// token is what makes concurrent relay instances safe: even if two
// transactions select the same due ids, each only reads back the rows it
// stamped with its own token, so no event is delivered by two relays.
func (repository *postgresRepository) ClaimPendingOutbox(ctx context.Context, batchSize int) ([]models.OutboxEvent, error) {
	var claimed []models.OutboxEvent

	token, err := newClaimToken()
	if err != nil {
		return nil, fmt.Errorf("generate outbox claim token: %w", err)
	}

	err = repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now().UTC()

		var due []models.OutboxEvent
		if err := tx.
			Where("status = ? AND available_at <= ?", models.OutboxStatusPending, now).
			Order("available_at ASC, id ASC").
			Limit(batchSize).
			Find(&due).Error; err != nil {
			return fmt.Errorf("scan pending outbox: %w", err)
		}

		if len(due) == 0 {
			return nil
		}

		ids := make([]uint64, 0, len(due))
		for i := range due {
			ids = append(ids, due[i].ID)
		}

		// The status guard means rows another relay already moved to
		// processing are not re-stamped; RowsAffected reflects the real count
		// this call won.
		res := tx.Model(&models.OutboxEvent{}).
			Where("id IN ? AND status = ?", ids, models.OutboxStatusPending).
			Updates(map[string]any{
				"status":      models.OutboxStatusProcessing,
				"claim_token": token,
				"updated_at":  now,
			})
		if res.Error != nil {
			return fmt.Errorf("claim outbox events: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return nil
		}

		// Read back exclusively this call's claims.
		if err := tx.
			Where("claim_token = ? AND status = ?", token, models.OutboxStatusProcessing).
			Order("id ASC").
			Find(&claimed).Error; err != nil {
			return fmt.Errorf("read claimed outbox events: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return claimed, nil
}

func (repository *postgresRepository) MarkOutboxSent(ctx context.Context, eventID uint64) error {
	now := time.Now().UTC()
	err := repository.db.WithContext(ctx).
		Model(&models.OutboxEvent{}).
		Where("id = ?", eventID).
		Updates(map[string]any{
			"status":       models.OutboxStatusSent,
			"claim_token":  nil,
			"processed_at": now,
			"updated_at":   now,
			"last_error":   "",
		}).Error
	if err != nil {
		return fmt.Errorf("mark outbox event sent: %w", err)
	}
	return nil
}

func (repository *postgresRepository) RequeueOutbox(ctx context.Context, eventID uint64, cause error) error {
	var event models.OutboxEvent
	if err := repository.db.WithContext(ctx).First(&event, eventID).Error; err != nil {
		return fmt.Errorf("load outbox event for requeue: %w", err)
	}

	// Exponential backoff capped at 1 minute so a poison message does not
	// busy-loop while transient failures still recover quickly.
	backoff := time.Duration(1<<min(event.RetryCount, 6)) * time.Second
	next := time.Now().UTC().Add(backoff)
	message := ""
	if cause != nil {
		message = cause.Error()
	}

	err := repository.db.WithContext(ctx).
		Model(&models.OutboxEvent{}).
		Where("id = ?", eventID).
		Updates(map[string]any{
			"status":       models.OutboxStatusPending,
			"claim_token":  nil,
			"retry_count":  event.RetryCount + 1,
			"available_at": next,
			"last_error":   message,
			"updated_at":   time.Now().UTC(),
		}).Error
	if err != nil {
		return fmt.Errorf("requeue outbox event: %w", err)
	}
	return nil
}

// RequeueProcessingOlderThan implements restart recovery. Rows that have been
// in "processing" longer than age are returned to pending with an immediate
// availability time. Because delivery is idempotent (stable event_id), a
// message that actually reached Kafka before the crash is simply redelivered
// and deduplicated by consumers rather than amplified.
func (repository *postgresRepository) RequeueProcessingOlderThan(ctx context.Context, age time.Duration) error {
	threshold := time.Now().UTC().Add(-age)
	err := repository.db.WithContext(ctx).
		Model(&models.OutboxEvent{}).
		Where("status = ? AND updated_at < ?", models.OutboxStatusProcessing, threshold).
		Updates(map[string]any{
			"status":       models.OutboxStatusPending,
			"claim_token":  nil,
			"available_at": time.Now().UTC(),
			"updated_at":   time.Now().UTC(),
			"last_error":   "recovered after relay restart",
		}).Error
	if err != nil {
		return fmt.Errorf("recover stuck outbox events: %w", err)
	}
	return nil
}

// DeadLetterOutbox moves an event into the dead-letter state. The row is
// retained (not deleted) with the failure reason so operators can inspect and
// replay it after correcting the underlying problem.
func (repository *postgresRepository) DeadLetterOutbox(ctx context.Context, eventID uint64, cause error) error {
	message := ""
	if cause != nil {
		message = cause.Error()
	}
	err := repository.db.WithContext(ctx).
		Model(&models.OutboxEvent{}).
		Where("id = ?", eventID).
		Updates(map[string]any{
			"status":      models.OutboxStatusDeadLetter,
			"claim_token": nil,
			"last_error":  message,
			"updated_at":  time.Now().UTC(),
		}).Error
	if err != nil {
		return fmt.Errorf("dead-letter outbox event: %w", err)
	}
	return nil
}

// isUniqueViolation detects unique-constraint failures across the two drivers
// used in production (PostgreSQL via pgx/lib/pq) and tests (SQLite).
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicated key") ||
		strings.Contains(msg, "unique index")
}
