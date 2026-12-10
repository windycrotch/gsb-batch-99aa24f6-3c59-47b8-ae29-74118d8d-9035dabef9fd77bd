package internal

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// OrderStatusUpdater is the narrow seam the webhook needs from the order
// service. The concrete *order.Client satisfies it; tests can substitute a
// fake without standing up a gRPC server.
type OrderStatusUpdater interface {
	UpdateOrderStatus(ctx context.Context, orderId uint64, status string) error
}

type WebhookServer struct {
	service     Service
	orderClient OrderStatusUpdater
}

// NewWebhookServer wires a webhook handler with its service and order client.
func NewWebhookServer(service Service, orderClient OrderStatusUpdater) *WebhookServer {
	return &WebhookServer{service: service, orderClient: orderClient}
}

// deferredResponseWriter intercepts the early WriteHeader(200) emitted by the
// Dodo client wrapper while verifying/parsing a payload, so the webhook handler
// stays in control of the final HTTP status. If that 200 passed straight
// through, a later persistence or order-update failure could no longer be
// reported to the provider. We buffer the interim status and only flush the
// authoritative result once the whole pipeline finishes.
type deferredResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (d *deferredResponseWriter) WriteHeader(statusCode int) {
	// Remember the SDK's intent but do not flush yet.
	d.status = statusCode
	d.wroteHeader = true
}

func (d *deferredResponseWriter) Write(b []byte) (int, error) {
	// A Write without an explicit header implies 200; keep it deferred too.
	if !d.wroteHeader {
		d.status = http.StatusOK
		d.wroteHeader = true
	}
	// Swallow SDK body writes; the provider only needs the status code.
	return len(b), nil
}

// flush sends the authoritative final status to the real connection.
func (d *deferredResponseWriter) flush(code int) {
	d.ResponseWriter.WriteHeader(code)
}

// HandlePaymentWebhook is the entry point for provider callbacks.
//
// Response contract (no silent swallowing):
//   - 200: transaction stored (or recognized as a duplicate) and the order
//     service has converged on the corresponding payment state.
//   - 400: malformed request / bad signature / unknown status (non-retryable).
//   - 502/503: a downstream dependency failed; the provider is expected to
//     retry. Every downstream operation is idempotent, so retries converge
//     instead of duplicating work.
func (s *WebhookServer) HandlePaymentWebhook(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	dw := &deferredResponseWriter{ResponseWriter: w, status: http.StatusOK}

	transaction, duplicate, err := s.service.HandlePaymentWebhook(ctx, dw, r)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidWebhook):
			log.Printf("webhook rejected as invalid: %v", err)
			dw.flush(http.StatusBadRequest)
		default:
			log.Printf("webhook persistence failed: %v", err)
			dw.flush(http.StatusServiceUnavailable)
		}
		return
	}

	if duplicate {
		// A redelivered callback. The transaction already exists and the order
		// has already converged; we still re-assert order status to survive
		// the case where the first delivery died between storing the
		// transaction and calling the order service. That call is idempotent.
		log.Printf("duplicate webhook for payment %s (order %d); re-asserting order status idempotently",
			transaction.PaymentId, transaction.OrderId)
	}

	targetStatus := transaction.OrderPaymentStatus()
	if targetStatus == "" {
		log.Printf("webhook for payment %s carried unknown status %q",
			transaction.PaymentId, transaction.Status)
		dw.flush(http.StatusBadRequest)
		return
	}

	if err := s.orderClient.UpdateOrderStatus(ctx, transaction.OrderId, targetStatus); err != nil {
		if isInvalidOrderRequest(err) {
			// Bad request data (unknown/illegal status, missing order):
			// retrying unchanged cannot succeed.
			log.Printf("order service rejected status for order %d: %v",
				transaction.OrderId, err)
			dw.flush(http.StatusBadRequest)
			return
		}
		// Transient downstream failure: respond non-2xx so the provider
		// retries. Transaction is already stored and order update is
		// idempotent, so redelivery is safe.
		log.Printf("failed to propagate payment status to order %d: %v",
			transaction.OrderId, err)
		dw.flush(http.StatusBadGateway)
		return
	}

	log.Printf("webhook processed: payment=%s order=%d status=%s duplicate=%v",
		transaction.PaymentId, transaction.OrderId, targetStatus, duplicate)
	dw.flush(http.StatusOK)
}

// isInvalidOrderRequest classifies order-service gRPC errors that represent a
// permanent request problem rather than a transient outage.
func isInvalidOrderRequest(err error) bool {
	code := status.Code(err)
	switch code {
	case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition:
		return true
	default:
		return false
	}
}
