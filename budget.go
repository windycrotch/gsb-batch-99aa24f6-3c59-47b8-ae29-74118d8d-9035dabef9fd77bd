package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"
)

// errScanBudget is returned for requests refused or cut short because the
// overall -max-time budget ran out. It is also the cause attached to the
// budget's request contexts, so a fetch interrupted by the deadline can be
// told apart from one that failed on its own — by the error, never by the
// wall clock.
var errScanBudget = errors.New("scan time budget reached")

// scanBudget is the overall time budget for one scan. A nil budget never
// runs out.
type scanBudget struct {
	limit    time.Duration
	deadline time.Time
	hit      atomic.Bool // set once a request was refused or cut short
}

func newScanBudget(start time.Time, limit time.Duration) *scanBudget {
	if limit <= 0 {
		return nil
	}
	return &scanBudget{limit: limit, deadline: start.Add(limit)}
}

// spent reports whether the deadline has passed.
func (b *scanBudget) spent() bool {
	return b != nil && !time.Now().Before(b.deadline)
}

// note is the report note for a scan that ran out of time, or "" if the
// budget never cut anything short.
func (b *scanBudget) note(pages int) string {
	if b == nil || !b.hit.Load() {
		return ""
	}
	return fmt.Sprintf("Scan time budget (-max-time %s) was reached: this is a partial report of the %d page(s) fetched before then.", b.limit, pages)
}

// budgetTransport refuses requests once the budget is spent and cancels
// requests still running at the deadline.
type budgetTransport struct {
	base   http.RoundTripper
	budget *scanBudget
}

func (t *budgetTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.budget.spent() {
		t.budget.hit.Store(true)
		return nil, errScanBudget
	}
	ctx, cancel := context.WithDeadlineCause(req.Context(), t.budget.deadline, errScanBudget)
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		// Only a failure caused by the budget's own deadline counts as a
		// budget cut. A genuine transport error is reported as-is, even if
		// the deadline happens to pass by the time it surfaces.
		if errors.Is(context.Cause(ctx), errScanBudget) {
			t.budget.hit.Store(true)
			return nil, errScanBudget
		}
		return nil, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel, ctx: ctx}
	return resp, nil
}

// cancelOnClose releases the request context once the body is closed, and
// reports a read that failed because the budget deadline cancelled the
// request as errScanBudget rather than as a page fetch error.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
	ctx    context.Context
}

func (c *cancelOnClose) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	// io.EOF means the body arrived complete, however close to the deadline
	// that was; only an interrupted read is a budget cut.
	if err != nil && err != io.EOF && errors.Is(context.Cause(c.ctx), errScanBudget) {
		return n, errScanBudget
	}
	return n, err
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
