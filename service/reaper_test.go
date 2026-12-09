package service

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	browserv1 "github.com/alcounit/browser-controller/apis/browser/v1"
	browsersvcclient "github.com/alcounit/browser-service/pkg/client"
	browserclient "github.com/alcounit/browser-service/pkg/client/browser"
	"github.com/alcounit/browser-service/pkg/event"
	"github.com/rs/zerolog"
)

// reaperFakeClient is a minimal thread-safe browserclient.Client used to
// exercise BrowserReaper semantics directly.
type reaperFakeClient struct {
	mu          sync.Mutex
	browsers    map[string]*browserv1.Browser
	deleteCalls map[string]int
	deleteHook  func(name string, call int) error
}

func newReaperFakeClient() *reaperFakeClient {
	return &reaperFakeClient{
		browsers:    map[string]*browserv1.Browser{},
		deleteCalls: map[string]int{},
	}
}

var _ browserclient.Client = (*reaperFakeClient)(nil)

func (c *reaperFakeClient) Create(_ context.Context, _ string, b *browserv1.Browser) (*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.browsers[b.GetName()] = b
	return b, nil
}

func (c *reaperFakeClient) Get(_ context.Context, _, name string) (*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.browsers[name], nil
}

func (c *reaperFakeClient) Delete(_ context.Context, _ string, name string) error {
	c.mu.Lock()
	c.deleteCalls[name]++
	call := c.deleteCalls[name]
	hook := c.deleteHook
	c.mu.Unlock()

	if hook != nil {
		if err := hook(name, call); err != nil {
			return err
		}
	}

	c.mu.Lock()
	delete(c.browsers, name)
	c.mu.Unlock()
	return nil
}

func (c *reaperFakeClient) List(_ context.Context, _ string) ([]*browserv1.Browser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*browserv1.Browser, 0, len(c.browsers))
	for _, b := range c.browsers {
		out = append(out, b)
	}
	return out, nil
}

func (c *reaperFakeClient) Events(_ context.Context, _ string, _ ...event.EventsOption) (browserclient.EventStream, error) {
	return &reaperTestStream{
		events: make(chan *event.BrowserEvent),
		errs:   make(chan error),
	}, nil
}

// reaperTestStream is a minimal EventStream used only by the reaper unit
// tests; the reaper never consumes events, so the channels stay open.
type reaperTestStream struct {
	events chan *event.BrowserEvent
	errs   chan error
}

func (s *reaperTestStream) Events() <-chan *event.BrowserEvent { return s.events }
func (s *reaperTestStream) Errors() <-chan error               { return s.errs }
func (s *reaperTestStream) Close()                             {}

func (c *reaperFakeClient) exists(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.browsers[name]
	return ok
}

func (c *reaperFakeClient) deleteCount(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deleteCalls[name]
}

func TestReaperDeletesOnlyTheNamedResource(t *testing.T) {
	c := newReaperFakeClient()
	c.browsers["br-a"] = &browserv1.Browser{}
	c.browsers["br-b"] = &browserv1.Browser{}

	r := NewBrowserReaper(c, time.Second)
	r.Reap(context.Background(), "ns", "br-a", zerolog.Nop())

	if c.exists("br-a") {
		t.Fatal("br-a should have been reclaimed")
	}
	if !c.exists("br-b") {
		t.Fatal("br-b belongs to another concurrent session and must be untouched")
	}
	if got := c.deleteCount("br-a"); got != 1 {
		t.Fatalf("Delete(br-a) calls = %d, want 1", got)
	}

	// Repeated reclaim of the same (now absent) resource must be harmless and
	// must not touch br-b.
	r.Reap(context.Background(), "ns", "br-a", zerolog.Nop())
	if !c.exists("br-b") {
		t.Fatal("br-b must remain after a repeated reclaim trigger")
	}
}

func TestReaperTreatsNotFoundAsSuccessWithoutRetry(t *testing.T) {
	c := newReaperFakeClient()
	c.deleteHook = func(string, int) error {
		return &browsersvcclient.APIError{StatusCode: http.StatusNotFound}
	}

	r := NewBrowserReaper(c, 2*time.Second)
	r.Reap(context.Background(), "ns", "already-gone", zerolog.Nop())

	if got := c.deleteCount("already-gone"); got != 1 {
		t.Fatalf("a 404 must stop the reclaim loop immediately, Delete calls = %d, want 1", got)
	}
}

func TestReaperRetriesTransientErrorsUntilDeleted(t *testing.T) {
	c := newReaperFakeClient()
	var attempts int
	var mu sync.Mutex
	c.deleteHook = func(_ string, call int) error {
		mu.Lock()
		attempts = call
		mu.Unlock()
		if call < 3 {
			return errors.New("browser-service temporarily unavailable")
		}
		return nil
	}
	c.browsers["flaky"] = &browserv1.Browser{}

	r := NewBrowserReaper(c, 2*time.Second)
	start := time.Now()
	r.Reap(context.Background(), "ns", "flaky", zerolog.Nop())
	elapsed := time.Since(start)

	if c.exists("flaky") {
		t.Fatal("resource should be deleted after transient failures cleared")
	}
	mu.Lock()
	gotAttempts := attempts
	mu.Unlock()
	if gotAttempts != 3 {
		t.Fatalf("expected 3 delete attempts, got %d", gotAttempts)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("retry loop exceeded its budget: %v", elapsed)
	}
}

func TestReaperIgnoresCanceledParentContext(t *testing.T) {
	c := newReaperFakeClient()
	c.browsers["canceled-request"] = &browserv1.Browser{}

	parent, cancel := context.WithCancel(context.Background())
	cancel() // simulates the client disconnecting / wait context being canceled

	NewBrowserReaper(c, time.Second).Reap(parent, "ns", "canceled-request", zerolog.Nop())

	if c.exists("canceled-request") {
		t.Fatal("client cancellation must not prevent the allocated resource from being reclaimed")
	}
	if got := c.deleteCount("canceled-request"); got != 1 {
		t.Fatalf("Delete calls = %d, want 1", got)
	}
}

func TestReaperNoopOnEmptyNameOrNilClient(t *testing.T) {
	var r *BrowserReaper
	r.Reap(context.Background(), "ns", "x", zerolog.Nop()) // nil receiver must not panic

	r = NewBrowserReaper(nil, time.Second)
	r.Reap(context.Background(), "ns", "x", zerolog.Nop()) // nil client must not panic

	c := newReaperFakeClient()
	NewBrowserReaper(c, time.Second).Reap(context.Background(), "ns", "", zerolog.Nop())
	if len(c.deleteCalls) != 0 {
		t.Fatalf("empty name must not trigger Delete, got %#v", c.deleteCalls)
	}
}
