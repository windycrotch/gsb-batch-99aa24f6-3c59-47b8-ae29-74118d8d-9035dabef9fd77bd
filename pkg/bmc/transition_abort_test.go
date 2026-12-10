package bmc

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stmcginnis/gofish"
	"github.com/stmcginnis/gofish/schemas"
)

// blockingClient is a fake Client whose power-state reads block until the
// context is done, letting abort tests cancel mid-confirmation
// deterministically (no HTTP, no timing races).
type blockingClient struct {
	mu       sync.Mutex
	resetOps []Operation
	resetCh  chan struct{} // signalled on each ResetOperation
}

func newBlockingClient() *blockingClient {
	return &blockingClient{resetCh: make(chan struct{}, 8)}
}

func (f *blockingClient) Gofish() *gofish.APIClient { return nil }
func (f *blockingClient) Vendor() Vendor            { return VendorGeneric }
func (f *blockingClient) Logout()                   {}

func (f *blockingClient) GetPowerState(ctx context.Context, systemID string) (schemas.PowerState, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func (f *blockingClient) GetResetTypes(ctx context.Context, systemID string) ([]schemas.ResetType, error) {
	return []schemas.ResetType{schemas.GracefulShutdownResetType, schemas.ForceOffResetType}, nil
}

func (f *blockingClient) Reset(ctx context.Context, systemID string, resetType schemas.ResetType) (*schemas.TaskMonitorInfo, error) {
	return nil, nil
}

func (f *blockingClient) ResetOperation(ctx context.Context, systemID string, op Operation) (*schemas.TaskMonitorInfo, error) {
	f.mu.Lock()
	f.resetOps = append(f.resetOps, op)
	f.mu.Unlock()
	f.resetCh <- struct{}{}
	return nil, nil
}

func (f *blockingClient) ops() []Operation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Operation(nil), f.resetOps...)
}

// TestResetAndConfirm_AbortedStopsEscalation verifies that cancelling the
// caller's context mid-confirmation stops the transition from advancing the
// machine: the outcome is reported as aborted (distinct from timed-out) and
// the graceful→forced escalation is never issued.
func TestResetAndConfirm_AbortedStopsEscalation(t *testing.T) {
	fc := newBlockingClient()
	ctx, cancel := context.WithCancel(context.Background())

	type outcome struct {
		res *TransitionResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := ResetAndConfirm(ctx, fc, "Node0", OpOff, TransitionOptions{
			PollInterval: time.Millisecond,
			Timeout:      time.Minute, // the caller's cancel must beat the deadline
			Escalate:     true,
		})
		done <- outcome{res, err}
	}()

	// The graceful op is issued, then confirmation blocks on the power-state
	// read; cancel while it is blocked.
	select {
	case <-fc.resetCh:
	case <-time.After(2 * time.Second):
		t.Fatal("graceful operation was never issued")
	}
	cancel()

	select {
	case out := <-done:
		if out.err != nil {
			t.Fatalf("ResetAndConfirm error = %v, want nil (issued but aborted)", out.err)
		}
		if out.res.Status != StatusAborted {
			t.Fatalf("status = %q, want %q", out.res.Status, StatusAborted)
		}
		if out.res.Escalated {
			t.Fatal("escalation must not happen after the caller is gone")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ResetAndConfirm did not return after cancellation")
	}

	// Only the graceful operation was ever issued; no ForceOff followed.
	if ops := fc.ops(); len(ops) != 1 || ops[0] != OpOff {
		t.Fatalf("issued ops = %v, want exactly [off]", ops)
	}
}

// TestResetAndConfirm_DeadlineStillEscalates guards the other side of the
// distinction: when the operation's own deadline expires (caller still
// present), the outcome is timed-out and escalation remains available.
func TestResetAndConfirm_DeadlineStillEscalates(t *testing.T) {
	gc, pm := newPowerMock(t, schemas.OnPowerState, true /* ignores GracefulShutdown */)

	res, err := ResetAndConfirm(context.Background(), gc, "Node0", OpOff, fastOpts())
	if err != nil {
		t.Fatalf("ResetAndConfirm(off) error: %v", err)
	}
	if res.Status != StatusConfirmed || !res.Escalated {
		t.Fatalf("status=%q escalated=%v, want confirmed via escalation", res.Status, res.Escalated)
	}
	want := []string{string(schemas.GracefulShutdownResetType), string(schemas.ForceOffResetType)}
	if got := pm.resetLog(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("reset log = %v, want %v", got, want)
	}
}
