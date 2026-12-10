package internal

import "errors"

// Distinct, classifiable error values for every failure path. Callers (the
// gRPC server) map these onto gRPC status codes so clients can tell failure
// modes apart instead of receiving opaque/internal errors. Nothing in the
// order pipeline swallows errors silently.
var (
	// ErrInvalidOrder is returned when the request itself is malformed
	// (empty cart, non-positive quantity, duplicated lines...).
	ErrInvalidOrder = errors.New("invalid order request")

	// ErrProductValidationFailed is returned when the product service cannot
	// confirm every requested product. An order is rejected as a whole in
	// that case — we never price and persist the surviving subset.
	ErrProductValidationFailed = errors.New("product validation failed: not all requested products are available")

	// ErrProductServiceUnavailable is returned when the product service call
	// itself fails (transport/timeout), as opposed to returning a partial set.
	ErrProductServiceUnavailable = errors.New("product service unavailable")

	// ErrAccountValidationFailed is returned when the account cannot be
	// verified against the account service.
	ErrAccountValidationFailed = errors.New("account validation failed")

	// ErrOrderNotFound is returned when an update/query targets an order that
	// does not exist.
	ErrOrderNotFound = errors.New("order not found")

	// ErrInvalidPaymentStatus is returned when a callback carries a status
	// value that is not part of the known payment state machine.
	ErrInvalidPaymentStatus = errors.New("invalid payment status")

	// ErrPaymentStatusConflict is returned when a callback attempts an
	// illegal transition (e.g. trying to move an already paid order back to
	// pending). Repeated identical callbacks are NOT conflicts — they are
	// idempotent no-ops.
	ErrPaymentStatusConflict = errors.New("illegal payment status transition")

	// ErrEventAlreadyEnqueued signals that the idempotency key for an outbox
	// event already exists. It is treated as success by the caller because it
	// proves the business event was already durably recorded.
	ErrEventAlreadyEnqueued = errors.New("outbox event already enqueued")

	// ErrOutboxUnavailable is returned when the outbox cannot be read or
	// written, which blocks any state change that is supposed to emit an event.
	ErrOutboxUnavailable = errors.New("outbox store unavailable")

	// ErrEventPublishFailed is returned by the relay when Kafka does not
	// acknowledge a message. The outbox row stays pending and is retried.
	ErrEventPublishFailed = errors.New("failed to publish outbox event")
)
