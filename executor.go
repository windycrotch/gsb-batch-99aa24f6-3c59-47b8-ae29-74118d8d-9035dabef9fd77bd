package responder

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// DefaultShutdownTimeout is the default maximum time to wait for in-flight
// webhook deliveries to complete during shutdown before terminating them.
const DefaultShutdownTimeout = 30 * time.Second

// DispatchResult describes what the Executor did with a delivery.
type DispatchResult int

const (
	// Dispatched - the delivery was accepted and its handlers are running.
	Dispatched DispatchResult = iota
	// Duplicate - the delivery ID was already seen, handlers were not re-run.
	Duplicate
	// Rejected - the executor is shutting down and not accepting new deliveries.
	Rejected
)

// Executor runs HookHandlers for webhook deliveries. It guarantees that a
// given (non-empty) delivery ID is executed at most once for the lifetime of
// the process, while distinct delivery IDs run concurrently.
type Executor struct {
	ctx      context.Context
	cancel   context.CancelFunc
	seen     map[string]struct{}
	handlers []HookHandler
	wg       sync.WaitGroup
	timeout  time.Duration
	mu       sync.Mutex
	stopping bool
}

// NewExecutor creates an Executor that runs the given handlers for each
// accepted delivery. shutdownTimeout bounds how long Shutdown waits for
// in-flight deliveries before terminating them; values <= 0 select
// DefaultShutdownTimeout.
func NewExecutor(shutdownTimeout time.Duration, handlers ...HookHandler) *Executor {
	if shutdownTimeout <= 0 {
		shutdownTimeout = DefaultShutdownTimeout
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Executor{
		handlers: handlers,
		timeout:  shutdownTimeout,
		ctx:      ctx,
		cancel:   cancel,
		seen:     map[string]struct{}{},
	}
}

// Dispatch runs the handlers for a delivery in the background and returns
// immediately. Deliveries with an ID that was already seen are not re-run
// (Duplicate is returned). After Shutdown has begun, new deliveries are
// refused (Rejected is returned). Deliveries with an empty ID are always run.
func (e *Executor) Dispatch(eventType, deliveryID string, payload []byte) DispatchResult {
	e.mu.Lock()

	if deliveryID != "" {
		if _, ok := e.seen[deliveryID]; ok {
			// already executed (or executing) - even while shutting down,
			// duplicates are acknowledged without re-running
			e.mu.Unlock()

			return Duplicate
		}
	}

	if e.stopping {
		e.mu.Unlock()

		return Rejected
	}

	if deliveryID != "" {
		e.seen[deliveryID] = struct{}{}
	}

	e.wg.Add(1)
	e.mu.Unlock()

	go func() {
		defer e.wg.Done()

		for _, h := range e.handlers {
			h(e.ctx, eventType, deliveryID, payload)
		}
	}()

	return Dispatched
}

// Shutdown stops accepting new deliveries and waits for in-flight deliveries
// to complete, up to the configured timeout. Deliveries still running when
// the timeout expires have their context cancelled (terminating any commands
// they started) and the termination is logged.
func (e *Executor) Shutdown() {
	e.mu.Lock()
	alreadyStopping := e.stopping
	e.stopping = true
	e.mu.Unlock()

	if alreadyStopping {
		return
	}

	done := make(chan struct{})

	go func() {
		e.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("all in-flight webhook deliveries completed")
	case <-time.After(e.timeout):
		slog.Warn("shutdown timeout exceeded, terminating in-flight deliveries",
			"timeout", e.timeout)

		e.cancel()
		<-done

		slog.Info("in-flight webhook deliveries terminated")
	}
}
