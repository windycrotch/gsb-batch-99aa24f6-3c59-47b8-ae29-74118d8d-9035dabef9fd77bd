package inventory

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetrySucceedsAfterTransientFailures(t *testing.T) {
	var attempts atomic.Int32
	p := FastPolicy()
	p.MaxAttempts = 4

	rep, err := Do(context.Background(), p, func(ctx context.Context) (CallResult, error) {
		n := attempts.Add(1)
		if n < 3 {
			return CallResult{StatusCode: 429}, errors.New("Too Many Requests")
		}
		return CallResult{StatusCode: 200}, nil
	}, nil)
	if err != nil {
		t.Fatalf("expected convergence after retries, got %v", err)
	}
	if rep.Attempts != 3 || rep.Retries != 2 {
		t.Fatalf("report = %+v, want 3 attempts / 2 retries", rep)
	}
}

func TestRetryExhaustionReturnsWrappedError(t *testing.T) {
	var attempts atomic.Int32
	p := FastPolicy()
	p.MaxAttempts = 3

	_, err := Do(context.Background(), p, func(ctx context.Context) (CallResult, error) {
		attempts.Add(1)
		return CallResult{StatusCode: 429, RetryAfter: 0}, errors.New("Too Many Requests")
	}, nil)
	if !errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("expected ErrRetryExhausted wrap, got %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3", attempts.Load())
	}
}

func TestNonRetryableErrorFailsImmediately(t *testing.T) {
	var attempts atomic.Int32
	p := FastPolicy()
	p.MaxAttempts = 5

	_, err := Do(context.Background(), p, func(ctx context.Context) (CallResult, error) {
		attempts.Add(1)
		return CallResult{StatusCode: 400}, errors.New("bad request")
	}, nil)
	if err == nil || errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("expected immediate non-retryable error, got %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d, want 1 (no retry on 400)", attempts.Load())
	}
}

func TestCancelledContextIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var attempts atomic.Int32
	_, err := Do(ctx, FastPolicy(), func(ctx context.Context) (CallResult, error) {
		attempts.Add(1)
		return CallResult{StatusCode: 503}, errors.New("service unavailable")
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if attempts.Load() != 0 {
		t.Fatalf("call made after cancellation: attempts=%d", attempts.Load())
	}
}

func TestRetryableClassification(t *testing.T) {
	cases := []struct {
		status int
		err    error
		want   bool
	}{
		{429, nil, true},
		{500, nil, true},
		{503, nil, true},
		{404, nil, false},
		{400, errors.New("Bad Request"), false},
		{0, errors.New("connection reset by peer"), true},
		{0, context.Canceled, false},
		{0, errors.New("i/o timeout"), true},
		{0, errors.New("dial tcp: connect: connection refused"), true},
	}
	for _, tc := range cases {
		if got := Retryable(tc.status, tc.err); got != tc.want {
			t.Errorf("Retryable(status=%d, err=%v) = %v, want %v", tc.status, tc.err, got, tc.want)
		}
	}
}

func TestBackoffHonorsRetryAfter(t *testing.T) {
	p := Policy{BaseDelay: 10 * time.Millisecond, MaxDelay: time.Second, Multiplier: 2, Jitter: 0}
	if d := p.backoff(1, 0); d != 10*time.Millisecond {
		t.Errorf("backoff(1) = %v, want 10ms", d)
	}
	if d := p.backoff(2, 0); d != 20*time.Millisecond {
		t.Errorf("backoff(2) = %v, want 20ms", d)
	}
	if d := p.backoff(1, 250*time.Millisecond); d != 250*time.Millisecond {
		t.Errorf("Retry-After should win: got %v", d)
	}
}

func TestRegistryTypedAccessMismatchAndRecreate(t *testing.T) {
	r := NewRegistry()

	if _, ok, err := GetTyped[string](r, "k"); ok || err != nil {
		t.Fatalf("miss: ok=%v err=%v", ok, err)
	}

	if _, err := r.LoadOrCreate(context.Background(), "k", func(context.Context) (any, error) {
		return 42, nil
	}); err != nil {
		t.Fatal(err)
	}

	_, ok, err := GetTyped[string](r, "k")
	if err == nil || !ok {
		t.Fatalf("expected TypeMismatchError with present=true, got ok=%v err=%v", ok, err)
	}
	var mismatch *TypeMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected *TypeMismatchError, got %T: %v", err, err)
	}

	r.Invalidate("k")
	s, err := LoadTyped[string](context.Background(), r, "k", func(context.Context) (string, error) {
		return "client", nil
	})
	if err != nil || s != "client" {
		t.Fatalf("recreate typed client: s=%q err=%v", s, err)
	}
	got, ok, err := GetTyped[string](r, "k")
	if err != nil || !ok || got != "client" {
		t.Fatalf("typed cache reuse: got=%q ok=%v err=%v", got, ok, err)
	}
}

func TestRegistrySingleflightCoalescesCreation(t *testing.T) {
	r := NewRegistry()
	var factories atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := r.LoadOrCreate(context.Background(), "region:eu-de", func(context.Context) (any, error) {
				factories.Add(1)
				time.Sleep(20 * time.Millisecond)
				return "shared-client", nil
			})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if factories.Load() != 1 {
		t.Fatalf("factory calls = %d, want exactly 1 (singleflight)", factories.Load())
	}
	if r.Len() != 1 {
		t.Fatalf("registry len = %d, want 1", r.Len())
	}
}

func TestRegistryFailedCreationIsNotCached(t *testing.T) {
	r := NewRegistry()
	fail := errors.New("construct failed")
	_, err := r.LoadOrCreate(context.Background(), "bad", func(context.Context) (any, error) {
		return nil, fail
	})
	if !errors.Is(err, fail) {
		t.Fatalf("expected construction error, got %v", err)
	}
	if r.Len() != 0 {
		t.Fatalf("failed client was cached: len=%d", r.Len())
	}
	v, err := r.LoadOrCreate(context.Background(), "bad", func(context.Context) (any, error) {
		return "ok", nil
	})
	if err != nil || v != "ok" {
		t.Fatalf("recovery after failed creation: v=%v err=%v", v, err)
	}
}

func TestCatalogFetchedOnce(t *testing.T) {
	c := &Catalog{}
	var fetches atomic.Int32
	fetch := func(context.Context) ([]ServiceInstance, error) {
		fetches.Add(1)
		time.Sleep(10 * time.Millisecond)
		return []ServiceInstance{{CRN: "crn:v1:bluemix:public:cloud-object-storage:eu-de:a::g::", Region: "eu-de"}}, nil
	}
	var wg sync.WaitGroup
	results := make(chan []ServiceInstance, 10)
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := c.Get(context.Background(), fetch)
			results <- got
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for got := range results {
		if len(got) != 1 || got[0].Region != "eu-de" {
			t.Fatalf("unexpected catalog result: %+v", got)
		}
	}
	if fetches.Load() != 1 {
		t.Fatalf("catalog fetches = %d, want 1", fetches.Load())
	}
	if _, err := c.Get(context.Background(), fetch); err != nil {
		t.Fatal(err)
	}
	if fetches.Load() != 1 {
		t.Fatalf("catalog fetches after reuse = %d, want 1", fetches.Load())
	}
}

func TestParseServiceInstanceCRN(t *testing.T) {
	crn := "crn:v1:bluemix:public:cloud-object-storage:eu-de:a:account-1:guid-1::"
	si, ok := ParseServiceInstanceCRN(crn)
	if !ok {
		t.Fatal("expected valid CRN")
	}
	if si.ServiceType != "cloud-object-storage" || si.Region != "eu-de" {
		t.Fatalf("parsed = %+v", si)
	}
	if _, ok := ParseServiceInstanceCRN("too:short"); ok {
		t.Fatal("malformed CRN should return ok=false")
	}
}

func TestStartFromHref(t *testing.T) {
	if got := startFromHref(nil); got != "" {
		t.Fatalf("startFromHref(nil) = %q, want empty", got)
	}
	href := "https://example.invalid/vpcs?start=offset-42&limit=100"
	if got := startFromHref(&href); got != "offset-42" {
		t.Fatalf("startFromHref = %q, want offset-42", got)
	}
}
