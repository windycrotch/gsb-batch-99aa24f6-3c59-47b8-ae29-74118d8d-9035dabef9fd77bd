package gomail

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMailService_SendIdempotent checks a repeated idempotency key is not sent twice
func TestMailService_SendIdempotent(t *testing.T) {
	t.Parallel()

	provider := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	email := newValidEmail()
	email.IdempotencyKey = "key-1"

	first, err := service.Send(context.Background(), email, SMTP)
	require.NoError(t, err)

	// Same key again: the recorded result is returned, no provider is called
	second, err := service.Send(context.Background(), email, SMTP)
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, 1, provider.callCount())

	// Same key on a different email instance: still a duplicate
	other := newValidEmail()
	other.IdempotencyKey = "key-1"
	third, err := service.Send(context.Background(), other, SMTP)
	require.NoError(t, err)
	assert.Equal(t, first, third)
	assert.Equal(t, 1, provider.callCount())

	// A different key sends normally
	email.IdempotencyKey = "key-2"
	_, err = service.Send(context.Background(), email, SMTP)
	require.NoError(t, err)
	assert.Equal(t, 2, provider.callCount())
}

// TestMailService_SendIdempotentConcurrent checks 20 concurrent submissions with
// the same key produce exactly one provider call
func TestMailService_SendIdempotentConcurrent(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	provider := &fakeProvider{sendFn: func(context.Context, *Email) (*SendResult, error) {
		<-release // hold the first send so every goroutine overlaps it
		return &SendResult{MessageID: testMessageID}, nil
	}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	const submissions = 20
	results := make([]*SendResult, submissions)
	errs := make([]error, submissions)
	var wg sync.WaitGroup
	for i := range submissions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			email := newValidEmail()
			email.IdempotencyKey = "shared-key"
			results[i], errs[i] = service.Send(context.Background(), email, SMTP)
		}()
	}

	// Wait until the leader is inside the provider, then release it
	require.Eventually(t, func() bool { return provider.callCount() == 1 }, 5*time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	for i := range submissions {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
		assert.Equal(t, testMessageID, results[i].MessageID)
		assert.Equal(t, SMTP, results[i].Provider)
	}
	assert.Equal(t, 1, provider.callCount(), "one idempotency key must produce one provider call")
}

// TestMailService_SendIdempotentFailure checks a failed send is recorded and
// repeated with the same key without calling a provider again
func TestMailService_SendIdempotentFailure(t *testing.T) {
	t.Parallel()

	first := &fakeProvider{err: errProviderDown}
	second := &fakeProvider{err: ErrPostmarkError}
	service := newTestService(t, map[ServiceProvider]Provider{SendGrid: first, Postmark: second})

	email := newValidEmail()
	email.IdempotencyKey = "failing-key"

	_, err := service.Send(context.Background(), email, SendGrid, Postmark)
	require.Error(t, err)
	require.ErrorIs(t, err, errProviderDown)
	require.ErrorIs(t, err, ErrPostmarkError)
	assert.Contains(t, err.Error(), "SendGrid: provider is down")
	assert.Contains(t, err.Error(), "Postmark: error from postmark")

	// The duplicate gets the recorded failure (with every provider's reason) and
	// no provider is called again
	_, dupErr := service.Send(context.Background(), email, SendGrid, Postmark)
	require.Error(t, dupErr)
	assert.Equal(t, err.Error(), dupErr.Error())
	assert.Equal(t, 1, first.callCount())
	assert.Equal(t, 1, second.callCount())
}

// TestMailService_SendIdempotentFailover checks a duplicate returns the result
// of the failover chain, not a new send
func TestMailService_SendIdempotentFailover(t *testing.T) {
	t.Parallel()

	down := &fakeProvider{err: errProviderDown}
	up := &fakeProvider{result: &SendResult{MessageID: "from-postmark"}}
	service := newTestService(t, map[ServiceProvider]Provider{SendGrid: down, Postmark: up})

	email := newValidEmail()
	email.IdempotencyKey = "failover-key"

	result, err := service.Send(context.Background(), email, SendGrid, Postmark)
	require.NoError(t, err)
	assert.Equal(t, Postmark, result.Provider)

	dup, err := service.Send(context.Background(), email, SendGrid, Postmark)
	require.NoError(t, err)
	assert.Equal(t, result, dup)
	assert.Equal(t, 1, down.callCount())
	assert.Equal(t, 1, up.callCount())
}

// TestMailService_SendIdempotentEviction checks the store is bounded and evicts
// the least recently used record
func TestMailService_SendIdempotentEviction(t *testing.T) {
	t.Parallel()

	provider := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})
	service.MaxIdempotencyKeys = 2

	send := func(key string) {
		email := newValidEmail()
		email.IdempotencyKey = key
		_, err := service.Send(context.Background(), email, SMTP)
		require.NoError(t, err)
	}

	send("a")
	send("b")
	send("c") // evicts "a", the least recently used
	assert.Equal(t, 2, service.idemStore().len())

	send("b") // still recorded: no new provider call
	assert.Equal(t, 3, provider.callCount())

	send("a") // evicted: sent again
	assert.Equal(t, 4, provider.callCount())
	assert.LessOrEqual(t, service.idemStore().len(), 2)
}

// TestMailService_SendIdempotentStoreBound checks the default 10000 record limit
func TestMailService_SendIdempotentStoreBound(t *testing.T) {
	t.Parallel()

	provider := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	for i := range defaultMaxIdempotencyKeys + 500 {
		email := newValidEmail()
		email.IdempotencyKey = fmt.Sprintf("key-%d", i)
		_, err := service.Send(context.Background(), email, SMTP)
		require.NoError(t, err)
	}
	assert.Equal(t, defaultMaxIdempotencyKeys, service.idemStore().len())
}

// TestMailService_SendDedupesProviders checks one send never delivers through
// the same provider twice
func TestMailService_SendDedupesProviders(t *testing.T) {
	t.Parallel()

	t.Run("successful provider", func(t *testing.T) {
		provider := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
		service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

		_, err := service.Send(context.Background(), newValidEmail(), SMTP, SMTP, SMTP)
		require.NoError(t, err)
		assert.Equal(t, 1, provider.callCount())
	})

	t.Run("failing provider is not retried within one call", func(t *testing.T) {
		provider := &fakeProvider{err: errProviderDown}
		fallback := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
		service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider, Postmark: fallback})

		result, err := service.Send(context.Background(), newValidEmail(), SMTP, SMTP, Postmark)
		require.NoError(t, err)
		assert.Equal(t, Postmark, result.Provider)
		assert.Equal(t, 1, provider.callCount())
	})
}

// TestMailService_SendConcurrentSameEmail checks concurrent sends of one email
// with a reader attachment: every provider call sees the full content
func TestMailService_SendConcurrentSameEmail(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var contents []string
	provider := &fakeProvider{sendFn: func(_ context.Context, email *Email) (*SendResult, error) {
		attachments, err := readAttachments(email)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		contents = append(contents, string(attachments[0].content))
		mu.Unlock()
		return &SendResult{}, nil
	}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	email := newValidEmail()
	email.AddAttachment(testFileName, "text/plain", strings.NewReader("shared attachment"))

	const sends = 10
	errs := make(chan error, sends)
	for range sends {
		go func() {
			_, err := service.Send(context.Background(), email, SMTP)
			errs <- err
		}()
	}
	for range sends {
		require.NoError(t, <-errs)
	}

	require.Len(t, contents, sends)
	for _, content := range contents {
		assert.Equal(t, "shared attachment", content, "no send may see an empty or truncated attachment")
	}
	assert.Nil(t, email.Attachments[0].FileReader, "the drained reader is cleared after buffering")
	assert.Equal(t, []byte("shared attachment"), email.Attachments[0].Content)
}

// TestMailService_SendIdempotentLatency measures the P95 of 1000 serial sends
// against a local provider stub (acceptance: P95 <= 200ms)
func TestMailService_SendIdempotentLatency(t *testing.T) {
	t.Parallel()

	provider := &fakeProvider{result: &SendResult{MessageID: testMessageID}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	const calls = 1000
	durations := make([]time.Duration, 0, calls)
	for i := range calls {
		email := newValidEmail()
		email.IdempotencyKey = fmt.Sprintf("latency-%d", i)
		start := time.Now()
		_, err := service.Send(context.Background(), email, SMTP)
		require.NoError(t, err)
		durations = append(durations, time.Since(start))
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[calls*95/100]
	t.Logf("P95 send latency over %d calls: %s", calls, p95)
	assert.LessOrEqual(t, p95, 200*time.Millisecond, "P95 of a single send must not exceed 200ms")
}

// TestMailService_SendIdempotentWaiting checks a concurrent duplicate waits for
// the in-flight send and returns its result
func TestMailService_SendIdempotentWaiting(t *testing.T) {
	t.Parallel()

	var inFlight atomic.Int32
	provider := &fakeProvider{sendFn: func(context.Context, *Email) (*SendResult, error) {
		inFlight.Add(1)
		time.Sleep(50 * time.Millisecond)
		return &SendResult{MessageID: testMessageID}, nil
	}}
	service := newTestService(t, map[ServiceProvider]Provider{SMTP: provider})

	email := newValidEmail()
	email.IdempotencyKey = "wait-key"

	first := make(chan *SendResult, 1)
	go func() {
		result, err := service.Send(context.Background(), email, SMTP)
		require.NoError(t, err)
		first <- result
	}()

	// Submit the duplicate while the leader is inside the provider
	require.Eventually(t, func() bool { return inFlight.Load() == 1 }, 5*time.Second, time.Millisecond)
	duplicate := newValidEmail()
	duplicate.IdempotencyKey = "wait-key"
	result, err := service.Send(context.Background(), duplicate, SMTP)
	require.NoError(t, err)
	assert.Equal(t, <-first, result)
	assert.Equal(t, int32(1), inFlight.Load())
}
