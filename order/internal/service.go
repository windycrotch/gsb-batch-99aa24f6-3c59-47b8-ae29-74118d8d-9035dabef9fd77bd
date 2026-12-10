package internal

import (
	"context"
	"fmt"
	"log"

	"github.com/IBM/sarama"
	"github.com/rasadov/EcommerceAPI/order/models"
)

type Service interface {
	PostOrder(ctx context.Context, accountID uint64, totalPrice float64, products []*models.OrderedProduct) (*models.Order, error)
	GetOrdersForAccount(ctx context.Context, accountID uint64) ([]*models.Order, error)
	// UpdateOrderPaymentStatus drives the idempotent payment state machine.
	// It reports whether the callback was a duplicate of an already applied
	// state so callers can return the appropriate response without emitting
	// any additional event.
	UpdateOrderPaymentStatus(ctx context.Context, orderId uint64, status string) (alreadyApplied bool, err error)
	GetProducer() sarama.AsyncProducer
}

type orderService struct {
	repository Repository
	producer   sarama.AsyncProducer
}

func NewOrderService(repository Repository, producer sarama.AsyncProducer) Service {
	return &orderService{repository, producer}
}

func (service orderService) GetProducer() sarama.AsyncProducer {
	return service.producer
}

// PostOrder persists the order and its lines atomically.
//
// No Kafka event is published here. A purchase only becomes a recommendation
// event once payment is confirmed (see UpdateOrderPaymentStatus), and even
// then it goes through the transactional outbox instead of an in-process
// goroutine, so events cannot be lost on shutdown or duplicated on retry.
func (service orderService) PostOrder(ctx context.Context, accountID uint64, totalPrice float64, products []*models.OrderedProduct) (*models.Order, error) {
	if len(products) == 0 {
		return nil, fmt.Errorf("%w: order must contain at least one product", ErrInvalidOrder)
	}
	for _, p := range products {
		if p == nil || p.ID == "" || p.Quantity == 0 {
			return nil, fmt.Errorf("%w: each line needs a product id and positive quantity", ErrInvalidOrder)
		}
	}

	order := models.Order{
		AccountID:     accountID,
		TotalPrice:    totalPrice,
		Products:      products,
		PaymentStatus: models.PaymentStatusPending,
	}
	if err := service.repository.PutOrder(ctx, &order); err != nil {
		return nil, err
	}

	log.Printf("order %d created for account %d with %d line(s), status=%s",
		order.ID, accountID, len(products), order.PaymentStatus)
	return &order, nil
}

func (service orderService) GetOrdersForAccount(ctx context.Context, accountID uint64) ([]*models.Order, error) {
	return service.repository.GetOrdersForAccount(ctx, accountID)
}

// UpdateOrderPaymentStatus delegates to the repository state machine. The
// repository guarantees: deterministic convergence for duplicate callbacks,
// no overwrite of an already settled order, and — on the pending -> paid
// transition — purchase events written transactionally with the status
// change so neither can exist without the other.
func (service orderService) UpdateOrderPaymentStatus(ctx context.Context, orderId uint64, paymentStatus string) (bool, error) {
	alreadyApplied, err := service.repository.UpdateOrderPaymentStatus(ctx, orderId, paymentStatus)
	if err != nil {
		log.Printf("payment status update failed for order %d -> %s: %v", orderId, paymentStatus, err)
		return false, err
	}
	if alreadyApplied {
		log.Printf("duplicate payment callback for order %d (status=%s) ignored idempotently",
			orderId, paymentStatus)
	}
	return alreadyApplied, nil
}
