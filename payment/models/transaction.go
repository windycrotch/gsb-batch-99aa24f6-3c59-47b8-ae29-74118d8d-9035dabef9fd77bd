package models

import (
	"gorm.io/gorm"
)

type TransactionStatus string

const (
	Failed  = TransactionStatus("Failed")
	Success = TransactionStatus("Success")
)

func (s TransactionStatus) String() string {
	return string(s)
}

type Transaction struct {
	gorm.Model
	OrderId    uint64 `json:"order_id" gorm:"index:idx_transactions_order_id"`
	UserId     uint64 `json:"user_id"`
	CustomerId string `json:"customer_id"`
	// PaymentId is the provider-side unique payment identifier. The unique
	// index makes webhook processing idempotent: a redelivered callback for
	// the same payment cannot create a second transaction row, which is the
	// payment-service half of duplicate-callback convergence.
	PaymentId    string `json:"payment_id" gorm:"type:varchar(200);not null;uniqueIndex:idx_transactions_payment_id"`
	TotalPrice   int64  `json:"total_price"`
	SettledPrice int64  `json:"settled_price"`
	Currency     string `json:"currency"`
	Status       string `json:"status" gorm:"type:varchar(20)"`
}

// OrderPaymentStatus maps a normalized provider transaction status onto the
// order service payment state machine. Unknown values map to "" so callers
// can reject them explicitly instead of persisting garbage.
func (t *Transaction) OrderPaymentStatus() string {
	switch t.Status {
	case string(Success):
		return "paid"
	case string(Failed):
		return "failed"
	default:
		return ""
	}
}
