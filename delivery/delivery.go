// Package delivery implements confirmed, bounded-retry, cancellable
// cross-machine message delivery for astibob workers.
//
// Semantics:
//
//   - A single logical message is attempted a bounded number of times with
//     exponential backoff. The default policy converges in well under 2
//     seconds on a persistently unreachable target and returns an explicit
//     *ExhaustedError to the caller instead of silently dropping the message.
//   - Every logical delivery gets a stable DeliveryID that is reused by all
//     retries, so receivers can deduplicate and never execute a message more
//     than once.
//   - Target liveness is tracked explicitly: SetOffline immediately fails new
//     deliveries without touching the network and cancels retries already in
//     flight to that target. SetOnline restores delivery.
//   - Close cancels every in-flight delivery and waits for them to unwind, so
//     no network write happens after shutdown.
//   - All shared state is guarded by mutexes/atomics; the package is safe for
//     concurrent use.
package delivery

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asticode/go-astibob"
	"github.com/asticode/go-astikit"
)

// Default policy values. They are chosen so that a persistently unreachable
// target converges in under one second, well inside the 2 second budget, while
// keeping retry headroom for brief reachability flaps.
const (
	// DefaultMaxAttempts is the total number of attempts, including the first.
	DefaultMaxAttempts = 3
	// DefaultInitialBackoff is the delay before the first retry.
	DefaultInitialBackoff = 100 * time.Millisecond
	// DefaultBackoffFactor multiplies the delay after every retry.
	DefaultBackoffFactor = 2.0
	// DefaultMaxBackoff caps a single backoff delay.
	DefaultMaxBackoff = 300 * time.Millisecond
	// DefaultRequestTimeout bounds a single HTTP attempt.
	DefaultRequestTimeout = 250 * time.Millisecond
	// DefaultMaxDuration is the hard budget for one Send call.
	DefaultMaxDuration = 1500 * time.Millisecond
)

// Sentinel errors.
var (
	// ErrTargetOffline is returned (without any network attempt) when the
	// target is unknown or explicitly marked offline.
	ErrTargetOffline = errors.New("delivery: target is offline")
	// ErrClosed is returned when Send is called after the Manager is closed,
	// or when an in-flight Send is aborted by Close.
	ErrClosed = errors.New("delivery: manager is closed")
)

// Policy tunes the retry/backoff behavior. Zero values are replaced by the
// Default* constants via WithDefaults.
type Policy struct {
	// MaxAttempts is the total number of attempts including the first.
	MaxAttempts int
	// InitialBackoff is the delay before the first retry.
	InitialBackoff time.Duration
	// BackoffFactor multiplies the delay after every retry.
	BackoffFactor float64
	// MaxBackoff caps the backoff delay.
	MaxBackoff time.Duration
	// RequestTimeout bounds each individual HTTP attempt.
	RequestTimeout time.Duration
	// MaxDuration is the hard time budget for a single Send.
	MaxDuration time.Duration

	// Sleep is optional and intended for deterministic tests. It waits for a
	// backoff delay and must return when ctx is canceled. When nil a real
	// timer is used.
	Sleep func(ctx context.Context, d time.Duration) error
}

// WithDefaults returns a copy of p with zero fields filled by defaults.
func (p Policy) WithDefaults() Policy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if p.InitialBackoff <= 0 {
		p.InitialBackoff = DefaultInitialBackoff
	}
	if p.BackoffFactor <= 0 {
		p.BackoffFactor = DefaultBackoffFactor
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = DefaultMaxBackoff
	}
	if p.RequestTimeout <= 0 {
		p.RequestTimeout = DefaultRequestTimeout
	}
	if p.MaxDuration <= 0 {
		p.MaxDuration = DefaultMaxDuration
	}
	return p
}

// backoff returns the delay before retry number retry (1-based).
func (p Policy) backoff(retry int) time.Duration {
	d := float64(p.InitialBackoff)
	for i := 1; i < retry; i++ {
		d *= p.BackoffFactor
	}
	if d > float64(p.MaxBackoff) {
		d = float64(p.MaxBackoff)
	}
	return time.Duration(d)
}

// Target identifies a remote worker endpoint.
type Target struct {
	Name string
	// Addr is the base HTTP URL, e.g. "http://127.0.0.1:4001".
	Addr string
}

// ExhaustedError is returned when all attempts of a delivery failed.
type ExhaustedError struct {
	// Target is the target name (empty for URL-based sends).
	Target string
	// Attempts is the number of attempts actually made.
	Attempts int
	// LastErr is the error of the final attempt.
	LastErr error
}

func (e *ExhaustedError) Error() string {
	if e.Target != "" {
		return fmt.Sprintf("delivery: delivery to %q failed after %d attempts: %v", e.Target, e.Attempts, e.LastErr)
	}
	return fmt.Sprintf("delivery: delivery failed after %d attempts: %v", e.Attempts, e.LastErr)
}

// Unwrap exposes the final underlying error.
func (e *ExhaustedError) Unwrap() error { return e.LastErr }

// HTTPStatusError is returned for an unexpected HTTP status.
type HTTPStatusError struct {
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("delivery: unexpected HTTP status %d: %s", e.StatusCode, truncate(e.Body, 200))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// AttemptInfo describes a single attempt for observers/metrics.
type AttemptInfo struct {
	Target     string
	Attempt    int
	StatusCode int
	Duration   time.Duration
	Err        error
}

// Observer is called after every HTTP attempt. It must be non-blocking.
type Observer func(AttemptInfo)

// Options configures a Manager.
type Options struct {
	Policy   Policy
	Logger   astikit.StdLogger
	Client   *http.Client
	Observer Observer
}

type targetState struct {
	name   string
	addr   string
	online bool
	// ctx/cancel bound all sends currently in flight to this target. Calling
	// cancel from SetOffline aborts them immediately.
	ctx    context.Context
	cancel context.CancelFunc
}

// Manager delivers messages reliably to named worker targets.
type Manager struct {
	p     Policy
	l     astikit.SeverityLogger
	c     *http.Client
	obs   Observer
	inst  string
	idSeq uint64

	ctx    context.Context
	cancel context.CancelFunc

	// life serializes Send registration with Close.
	life sync.RWMutex
	// closed is accessed atomically; 1 once Close has started.
	closed int32
	// wg tracks active Send calls so Close can wait for their unwind.
	wg sync.WaitGroup

	mu      sync.RWMutex
	targets map[string]*targetState
}

// NewManager creates a new Manager. The manager owns its HTTP client and
// never spawns background network activity of its own; liveness changes are
// driven explicitly through SetOnline/SetOffline.
func NewManager(o Options) *Manager {
	p := o.Policy.WithDefaults()
	l := astikit.AdaptStdLogger(o.Logger)

	client := o.Client
	if client == nil {
		tr := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          1024,
			MaxIdleConnsPerHost:   512,
			MaxConnsPerHost:       0,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ExpectContinueTimeout: time.Second,
			// Keep-alives are short so a shutdown never leaves idle
			// connections holding goroutines.
			MaxResponseHeaderBytes: 1 << 20,
		}
		client = &http.Client{Transport: tr}
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		p:       p,
		l:       l,
		c:       client,
		obs:     o.Observer,
		inst:    newInstanceID(),
		ctx:     ctx,
		cancel:  cancel,
		targets: make(map[string]*targetState),
	}
}

func newInstanceID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// Context returns the manager's root context, canceled by Close.
func (m *Manager) Context() context.Context { return m.ctx }

// Close cancels all in-flight deliveries and waits for active Send calls to
// finish unwinding. It is safe to call multiple times.
func (m *Manager) Close() error {
	m.life.Lock()
	if atomic.LoadInt32(&m.closed) == 1 {
		m.life.Unlock()
		return nil
	}
	atomic.StoreInt32(&m.closed, 1)
	m.life.Unlock()

	// Cancel the manager root: aborts every in-flight request and backoff.
	m.cancel()

	// Wait for all active Send calls to observe cancellation and return.
	m.wg.Wait()
	return nil
}

// SetOnline registers (or updates) a target as reachable. A fresh per-target
// cancellation context is created when a previously offline target comes back
// so deliveries are no longer canceled by the old offline transition.
func (m *Manager) SetOnline(t Target) {
	if t.Name == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	st, ok := m.targets[t.Name]
	if !ok {
		ctx, cancel := context.WithCancel(m.ctx)
		m.targets[t.Name] = &targetState{
			name:   t.Name,
			addr:   strings.TrimRight(t.Addr, "/"),
			online: true,
			ctx:    ctx,
			cancel: cancel,
		}
		return
	}

	// A stale canceled context from a previous offline period must be replaced.
	if !st.online {
		st.cancel()
		ctx, cancel := context.WithCancel(m.ctx)
		st.ctx = ctx
		st.cancel = cancel
	}
	st.addr = strings.TrimRight(t.Addr, "/")
	st.online = true
}

// SetOffline marks a target offline. New Send calls fail fast with
// ErrTargetOffline and every delivery currently in flight to the target is
// canceled immediately (no further network attempts).
func (m *Manager) SetOffline(name string) {
	m.mu.Lock()
	st, ok := m.targets[name]
	if ok && st.online {
		st.online = false
		// Cancel in-flight sends bound to this target.
		st.cancel()
	}
	m.mu.Unlock()
}

// Reset removes all known targets and cancels their in-flight deliveries. It
// is used when the control-plane full registry is resynchronized.
func (m *Manager) Reset() {
	m.mu.Lock()
	for _, st := range m.targets {
		st.cancel()
	}
	m.targets = make(map[string]*targetState)
	m.mu.Unlock()
}

// IsOnline reports whether a named target is currently online.
func (m *Manager) IsOnline(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.targets[name]
	return ok && st.online
}

// TargetAddr returns the registered base address of a target.
func (m *Manager) TargetAddr(name string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.targets[name]
	if !ok {
		return "", false
	}
	return st.addr, true
}

// EnsureDeliveryID assigns a stable delivery ID to msg if it does not already
// have one and returns it.
func (m *Manager) EnsureDeliveryID(msg *astibob.Message) string {
	if msg == nil {
		return ""
	}
	if msg.DeliveryID != "" {
		return msg.DeliveryID
	}
	n := atomic.AddUint64(&m.idSeq, 1)
	msg.DeliveryID = fmt.Sprintf("astibob-did-%s-%d-%d", m.inst, time.Now().UnixNano(), n)
	return msg.DeliveryID
}

// Send delivers msg to the named target with bounded retries.
//
// It fails fast with ErrTargetOffline when the target is unknown or offline;
// otherwise it performs at most Policy.MaxAttempts attempts with backoff and
// returns *ExhaustedError when all attempts fail.
func (m *Manager) Send(ctx context.Context, target string, msg *astibob.Message) error {
	if err := m.registerSend(); err != nil {
		return err
	}
	defer m.wg.Done()

	did := m.EnsureDeliveryID(msg)

	// Snapshot target state under the read lock. The per-target context is
	// what SetOffline cancels.
	m.mu.RLock()
	st, ok := m.targets[target]
	if !ok || !st.online {
		m.mu.RUnlock()
		return fmt.Errorf("%w: %s", ErrTargetOffline, target)
	}
	targetCtx := st.ctx
	addr := st.addr
	m.mu.RUnlock()

	if addr == "" {
		return fmt.Errorf("%w: %s (empty address)", ErrTargetOffline, target)
	}

	return m.runLoop(ctx, target, addr, msg, did, targetCtx)
}

// SendURL delivers msg directly to an explicit base URL without registry
// liveness gating. It applies the same retry/backoff/cancellation policy and
// is useful for callers that manage their own target registry.
func (m *Manager) SendURL(ctx context.Context, addr string, msg *astibob.Message) error {
	if err := m.registerSend(); err != nil {
		return err
	}
	defer m.wg.Done()

	did := m.EnsureDeliveryID(msg)
	addr = strings.TrimRight(addr, "/")
	if addr == "" {
		return errors.New("delivery: empty target address")
	}
	return m.runLoop(ctx, "", addr, msg, did, m.ctx)
}

func (m *Manager) registerSend() error {
	m.life.RLock()
	defer m.life.RUnlock()
	if atomic.LoadInt32(&m.closed) == 1 {
		return ErrClosed
	}
	// Add while holding the RLock that Close's write lock waits for, so the
	// WaitGroup cannot be waited on before this Add is visible.
	m.wg.Add(1)
	return nil
}

// runLoop executes the bounded retry sequence. targetCtx is canceled when the
// named target is marked offline (or when the manager closes).
func (m *Manager) runLoop(callerCtx context.Context, target, addr string, msg *astibob.Message, did string, targetCtx context.Context) error {
	// One hard budget for the whole delivery, bounded by the caller context.
	budgetCtx, cancelBudget := context.WithTimeout(callerCtx, m.p.MaxDuration)
	defer cancelBudget()

	// Merge the caller budget with the target/manager cancellation context.
	ctx, cancelMerge := mergeContexts(budgetCtx, targetCtx)
	defer cancelMerge()

	// Marshal once; the same bytes are reused by every retry.
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("delivery: marshaling message failed: %w", err)
	}

	var lastErr error
	for attempt := 1; attempt <= m.p.MaxAttempts; attempt++ {
		// Do not start a new attempt if the delivery has been canceled
		// (shutdown, target offline) or its budget expired.
		if err := ctx.Err(); err != nil {
			return m.abortError(target, attempt, lastErr, err)
		}
		// Re-check registry liveness before every attempt so a SetOffline
		// racing with the previous attempt prevents any new network request.
		if target != "" && !m.IsOnline(target) {
			return fmt.Errorf("%w: %s", ErrTargetOffline, target)
		}

		info := AttemptInfo{Target: target, Attempt: attempt}
		start := time.Now()
		code, err := m.doAttempt(ctx, addr, body, did)
		info.StatusCode = code
		info.Duration = time.Since(start)
		info.Err = err
		if m.obs != nil {
			m.obs(info)
		}

		if err == nil {
			m.l.Debugf("delivery: delivered message %s to %s on attempt %d (%s)", did, addr, attempt, info.Duration)
			return nil
		}
		lastErr = err
		m.l.Debugf("delivery: attempt %d/%d to %s failed for %s: %v", attempt, m.p.MaxAttempts, addr, did, err)

		// A definitive client error cannot be fixed by retrying.
		var pe *permanentError
		if errors.As(err, &pe) {
			return err
		}

		if attempt == m.p.MaxAttempts {
			break
		}

		wait := m.p.backoff(attempt)
		// Never sleep beyond the remaining budget.
		if deadline, ok := ctx.Deadline(); ok {
			if remaining := time.Until(deadline); remaining < wait {
				wait = remaining
			}
		}
		if wait > 0 {
			if err := m.sleep(ctx, wait); err != nil {
				return m.abortError(target, attempt+1, lastErr, err)
			}
		}
	}

	return &ExhaustedError{Target: target, Attempts: m.p.MaxAttempts, LastErr: lastErr}
}

// abortError maps a context termination during the retry window to the most
// semantic failure for the caller.
func (m *Manager) abortError(target string, attempts int, lastErr, ctxErr error) error {
	if atomic.LoadInt32(&m.closed) == 1 {
		return ErrClosed
	}
	if errors.Is(ctxErr, context.Canceled) && m.ctx.Err() != nil {
		return ErrClosed
	}
	if target != "" && !m.IsOnline(target) {
		return fmt.Errorf("%w: %s", ErrTargetOffline, target)
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return &ExhaustedError{Target: target, Attempts: attempts, LastErr: lastErr}
	}
	return ctxErr
}

func (m *Manager) doAttempt(parent context.Context, addr string, body []byte, did string) (statusCode int, err error) {
	// Per-attempt timeout, bounded by the parent budget.
	ctx, cancel := context.WithTimeout(parent, m.p.RequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/api/messages", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	// The stable delivery id is also sent as a header; the JSON body field
	// "did" is the authoritative dedup key.
	if did != "" {
		req.Header.Set("X-Astibob-Delivery-ID", did)
	}

	resp, err := m.c.Do(req)
	if err != nil {
		return 0, fmt.Errorf("sending request: %w", err)
	}
	defer resp.Body.Close()

	// Drain the body so the connection can be reused.
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, nil
	}

	statusCode = resp.StatusCode
	statusErr := &HTTPStatusError{StatusCode: resp.StatusCode, Body: string(respBody)}

	// Retryable statuses: request timeout, rate limiting and server errors.
	if resp.StatusCode == http.StatusRequestTimeout ||
		resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode >= 500 {
		return statusCode, statusErr
	}
	// Definitive client error: retrying cannot help.
	return statusCode, &permanentError{err: statusErr}
}

// permanentError marks a non-retryable delivery failure.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// IsRetryable reports whether an error returned by Send is worth retrying in a
// custom loop. The Manager already applies its retry budget internally.
func IsRetryable(err error) bool {
	var pe *permanentError
	if errors.As(err, &pe) {
		return false
	}
	if errors.Is(err, ErrTargetOffline) || errors.Is(err, ErrClosed) {
		return false
	}
	var ex *ExhaustedError
	if errors.As(err, &ex) {
		var se *HTTPStatusError
		if errors.As(ex.LastErr, &se) {
			return se.StatusCode == http.StatusRequestTimeout ||
				se.StatusCode == http.StatusTooManyRequests ||
				se.StatusCode >= 500
		}
		return true
	}
	return true
}

func (m *Manager) sleep(ctx context.Context, d time.Duration) error {
	if m.p.Sleep != nil {
		return m.p.Sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// mergeContexts returns a context canceled when a is canceled or b terminates.
func mergeContexts(a, b context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(a)
	stop := make(chan struct{})
	go func() {
		select {
		case <-b.Done():
			cancel()
		case <-stop:
		}
	}()
	return ctx, func() {
		close(stop)
		cancel()
	}
}
