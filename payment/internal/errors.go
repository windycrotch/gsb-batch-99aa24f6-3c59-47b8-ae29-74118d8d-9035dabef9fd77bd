package internal

import "errors"

// Classifiable payment-service errors. The webhook handler maps these onto
// distinct HTTP status codes so payment providers and operators can tell
// failure modes apart and decide whether to retry.
var (
	// ErrInvalidWebhook is returned when signature verification fails or the
	// payload cannot be parsed. It is non-retryable (the request is bad).
	ErrInvalidWebhook = errors.New("invalid payment webhook")

	// ErrUnknownPaymentStatus is returned when the provider reports a status
	// that the order state machine does not know about.
	ErrUnknownPaymentStatus = errors.New("unknown payment status")

	// ErrTransactionDuplicate indicates a webhook for an already stored
	// payment_id was redelivered. It is not a failure: processing converges
	// idempotently and no duplicate order event is emitted.
	ErrTransactionDuplicate = errors.New("transaction already registered")

	// ErrOrderUpdateFailed is returned when the order service does not accept
	// the status update. The webhook responds non-2xx so the provider retries;
	// both sides are idempotent, so a retry cannot double-apply anything.
	ErrOrderUpdateFailed = errors.New("failed to propagate status to order service")
)
