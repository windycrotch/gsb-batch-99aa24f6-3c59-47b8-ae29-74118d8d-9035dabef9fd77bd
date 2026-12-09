package inventory

import (
	"context"
	"fmt"
	"reflect"
	"sync"
)

// TypeMismatchError indicates that a cache key holds a value of a different
// concrete type than the caller expected. Callers must treat this as a
// poisoned entry: discard it (Invalidate / cache Delete) and recreate the
// client. The typed accessor returns this error instead of panicking on an
// unchecked type assertion.
type TypeMismatchError struct {
	Key      string
	Expected string
	Actual   string
}

func (e *TypeMismatchError) Error() string {
	return fmt.Sprintf("client cache key %q holds %s, expected %s", e.Key, e.Actual, e.Expected)
}

// Registry is a concurrency-safe, keyed client store. It is the testable
// counterpart of the plugin's ConnectionCache usage:
//
//   - keys are fully qualified by service AND region (never an empty region),
//     so two regions can never share a client;
//   - LoadOrCreate coalesces concurrent creation for the same key
//     (singleflight), so a burst of concurrent hydrates cannot build duplicate
//     clients;
//   - only successfully constructed clients are stored;
//   - GetTyped performs a safe type assertion and reports TypeMismatchError
//     instead of panicking.
//
// A Registry is safe for concurrent use and may be reused across queries
// (the "safe reuse" path after cancellation). Invalidate/Clear implement
// the "discard completely" path.
type Registry struct {
	mu      sync.Mutex
	clients map[string]any
	calls   map[string]*inflight
}

type inflight struct {
	done  chan struct{}
	value any
	err   error
}

// NewRegistry creates an empty client registry.
func NewRegistry() *Registry {
	return &Registry{
		clients: make(map[string]any),
		calls:   make(map[string]*inflight),
	}
}

// Get returns the raw cached value for key.
func (r *Registry) Get(key string) (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.clients[key]
	return v, ok
}

// GetTyped returns the cached client as T.
//
//   - found and matching type: (client, true, nil)
//   - absent: (zero, false, nil)
//   - present but wrong type: (zero, true, *TypeMismatchError)
func GetTyped[T any](r *Registry, key string) (T, bool, error) {
	var zero T
	raw, ok := r.Get(key)
	if !ok {
		return zero, false, nil
	}
	client, ok := raw.(T)
	if !ok {
		return zero, true, &TypeMismatchError{
			Key:      key,
			Expected: typeName[T](),
			Actual:   fmt.Sprintf("%T", raw),
		}
	}
	return client, true, nil
}

// LoadOrCreate returns the cached client for key or creates it once. If
// another goroutine is already creating the same key, the caller waits for
// that result. A failed creation is not cached and the inflight call is
// removed, so a subsequent query can retry construction.
func (r *Registry) LoadOrCreate(ctx context.Context, key string, factory func(context.Context) (any, error)) (any, error) {
	r.mu.Lock()
	if v, ok := r.clients[key]; ok {
		r.mu.Unlock()
		return v, nil
	}
	if call, ok := r.calls[key]; ok {
		r.mu.Unlock()
		select {
		case <-call.done:
			return call.value, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &inflight{done: make(chan struct{})}
	r.calls[key] = call
	r.mu.Unlock()

	value, err := factory(ctx)

	r.mu.Lock()
	delete(r.calls, key)
	if err == nil {
		r.clients[key] = value
	}
	call.value = value
	call.err = err
	close(call.done)
	r.mu.Unlock()

	return value, err
}

// LoadTyped is the generic convenience form of LoadOrCreate.
func LoadTyped[T any](ctx context.Context, r *Registry, key string, factory func(context.Context) (T, error)) (T, error) {
	raw, err := r.LoadOrCreate(ctx, key, func(ctx context.Context) (any, error) {
		return factory(ctx)
	})
	var zero T
	if err != nil {
		return zero, err
	}
	client, ok := raw.(T)
	if !ok {
		// The registry only stores values produced by a T factory for this
		// key, so this indicates a key alias collision; surface it instead of
		// panicking.
		return zero, &TypeMismatchError{Key: key, Expected: typeName[T](), Actual: fmt.Sprintf("%T", raw)}
	}
	return client, nil
}

// Invalidate removes the client for key (the "discard" recovery path).
func (r *Registry) Invalidate(key string) {
	r.mu.Lock()
	delete(r.clients, key)
	r.mu.Unlock()
}

// Clear removes all cached clients.
func (r *Registry) Clear() {
	r.mu.Lock()
	r.clients = make(map[string]any)
	r.mu.Unlock()
}

// Len returns the number of cached clients.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.clients)
}

func typeName[T any]() string {
	var zero T
	t := reflect.TypeOf(zero)
	if t == nil {
		return fmt.Sprintf("%T", zero)
	}
	return t.String()
}
