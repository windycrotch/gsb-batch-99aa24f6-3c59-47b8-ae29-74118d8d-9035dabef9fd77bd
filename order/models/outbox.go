package models

import "time"

// Outbox event lifecycle statuses. The state machine is:
//
//	pending -> processing -> sent
//	                      \-> pending (on transient failure, retry_count incremented)
//
// A row only becomes externally visible (published to Kafka) after the
// originating DB transaction has committed. The idempotency_key carries a
// UNIQUE constraint so the same business event (e.g. one purchase per paid
// order line) can never be enqueued twice, even under duplicate callbacks or
// concurrent requests.
const (
	OutboxStatusPending    = "pending"
	OutboxStatusProcessing = "processing"
	OutboxStatusSent       = "sent"
	// OutboxStatusDeadLetter holds events that cannot be delivered and will
	// never succeed (e.g. a permanently malformed payload). They are parked
	// instead of retried forever, and remain inspectable via last_error for
	// manual intervention or replay.
	OutboxStatusDeadLetter = "dead_letter"
)

// OutboxEvent is the transactional outbox record. Rows are written in the same
// DB transaction as the business state change they represent, giving an
// atomic all-or-nothing guarantee between state and event.
type OutboxEvent struct {
	ID             uint64 `gorm:"primaryKey;autoIncrement" json:"id"`
	IdempotencyKey string `gorm:"type:varchar(200);not null;uniqueIndex:idx_outbox_idempotency_key" json:"idempotency_key"`
	Topic          string `gorm:"type:varchar(200);not null;index:idx_outbox_pending" json:"topic"`
	EventType      string `gorm:"type:varchar(50);not null" json:"event_type"`
	Payload        string `gorm:"type:text;not null" json:"payload"`
	Status         string `gorm:"type:varchar(20);not null;default:'pending';index:idx_outbox_pending" json:"status"`
	// ClaimToken identifies the relay instance currently delivering a row.
	// It makes concurrent claims across multiple instances unambiguous: a
	// relay only ever reads rows carrying its own token.
	ClaimToken  *string    `gorm:"type:varchar(64);index:idx_outbox_claim_token" json:"claim_token"`
	RetryCount  int        `gorm:"not null;default:0" json:"retry_count"`
	AvailableAt time.Time  `gorm:"not null;index:idx_outbox_pending" json:"available_at"`
	LastError   string     `gorm:"type:text" json:"last_error"`
	CreatedAt   time.Time  `gorm:"not null" json:"created_at"`
	UpdatedAt   time.Time  `gorm:"not null" json:"updated_at"`
	ProcessedAt *time.Time `json:"processed_at"`
}

func (OutboxEvent) TableName() string {
	return "outbox_events"
}
