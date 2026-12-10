package models

import "time"

// Payment status values stored on orders.payment_status.
//
// Pending is the initial status. Transitions are guarded by a state machine in
// the repository layer so that duplicate payment callbacks converge to a
// single deterministic state instead of blindly overwriting each other:
//
//	pending -> paid | failed | cancelled
//	failed  -> paid              (a retry of the payment eventually succeeds)
//	paid    -> paid              (idempotent no-op, never emits another event)
//
// Any transition that is not listed above is rejected.
const (
	PaymentStatusPending   = "pending"
	PaymentStatusPaid      = "paid"
	PaymentStatusFailed    = "failed"
	PaymentStatusCancelled = "cancelled"
)

type Order struct {
	ID            uint `gorm:"primaryKey;autoIncrement"`
	CreatedAt     time.Time
	TotalPrice    float64
	AccountID     uint64 `gorm:"index:idx_orders_account_id"`
	Status        string
	PaymentStatus string            `gorm:"type:varchar(20);not null;default:'pending'"`
	ProductsInfos []ProductsInfo    `gorm:"foreignKey:OrderID"`
	Products      []*OrderedProduct `gorm:"-"`
}

type OrderedProduct struct {
	ID          string
	Name        string
	Description string
	Price       float64
	Quantity    uint32
}
