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
// overall -max-time budget ran out.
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
	ctx, cancel := context.WithDeadline(req.Context(), t.budget.deadline)
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		if t.budget.spent() {
			t.budget.hit.Store(true)
			return nil, errScanBudget
		}
		return nil, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

// cancelOnClose releases the request context once the body is closed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
