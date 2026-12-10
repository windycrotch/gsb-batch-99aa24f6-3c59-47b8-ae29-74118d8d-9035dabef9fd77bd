package storage

import (
	"context"

	"github.com/majidgolshadi/url-shortner/internal/domain"
)

// TokenAllocator produces a fresh, unused short token for a URL being created.
// It is invoked by the repository *inside* the creation transaction, and only
// after the customer's quota slot has been reserved. A request rejected by the
// quota therefore never allocates (and never consumes) an ID.
type TokenAllocator func(ctx context.Context) (token string, err error)

// Repository persists shortened URLs and enforces the per-customer creation
// budget.
//
// The budget is a business invariant: for any customer, the number of live
// url_token rows must never exceed the configured budget, no matter how many
// requests race. The quota decision and the row mutation share one database
// transaction boundary (CreateWithinQuota / Delete), so a failure rolls back
// the whole operation and leaves neither a placeholder row nor a stale counter.
type Repository interface {
	// EnsureSchema creates the auxiliary quota table and reconciles its counters
	// with the existing url_token rows. It must be called once at startup, before
	// the server accepts traffic.
	EnsureSchema(ctx context.Context) error

	// CreateWithinQuota atomically reserves one quota slot for customerID and
	// inserts the shortened URL in the same transaction. The token is allocated
	// through alloc only after the slot is reserved. It returns
	// intErr.BudgetExceededErr without inserting anything when budget is reached.
	CreateWithinQuota(ctx context.Context, customerID, targetURL string, headers map[string]string, budget int, alloc TokenAllocator) (string, error)

	// Delete removes the URL identified by token and releases its quota slot in
	// the same transaction. It returns intErr.URLNotFoundErr when the token does
	// not exist (or was already deleted).
	Delete(ctx context.Context, token string) error

	// Fetch returns the URL for token. It returns intErr.URLNotFoundErr when the
	// row does not exist.
	Fetch(ctx context.Context, token string) (*domain.URL, error)

	// UpdateOgHTML stores pre-rendered Open Graph HTML for an existing URL. The
	// row is locked while updating so a concurrent delete is observed: if the URL
	// was deleted first it returns intErr.URLNotFoundErr and writes nothing.
	UpdateOgHTML(ctx context.Context, token string, ogHTML string) error
}
