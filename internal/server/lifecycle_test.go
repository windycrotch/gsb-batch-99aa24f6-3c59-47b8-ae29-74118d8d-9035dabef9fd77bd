package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/openchami/magellan/internal/server"
	_ "github.com/openchami/magellan/pkg/bmc/vendors"
	"github.com/openchami/magellan/pkg/test"
	"github.com/stmcginnis/gofish/schemas"
)

// controlledMock is a stateful Redfish ComputerSystem mock whose reset
// behavior tests can steer: resets can be gated (held until the test releases
// them) and individual reset types can be ignored (to model a node that never
// reaches the requested state). Every received reset type is reported on the
// resets channel, and inFlight tracks how many HTTP requests the mock is
// currently serving so shutdown tests can assert nothing is still talking to
// the BMC.
type controlledMock struct {
	srv *httptest.Server

	mu       sync.Mutex
	state    schemas.PowerState
	resetLog []string
	ignored  map[schemas.ResetType]bool

	resets   chan string
	polls    chan struct{} // signalled (non-blocking) on power-state reads that follow a completed reset
	gate     chan struct{} // when non-nil, reset handlers block until closed
	inFlight atomic.Int32
	// responded is set once a reset response has been written; polls are only
	// signalled afterwards, so observing a poll proves the daemon finished
	// issuing the reset and is now confirming.
	responded atomic.Bool
}

func newControlledMock(t *testing.T, initial schemas.PowerState) *controlledMock {
	t.Helper()
	m := &controlledMock{
		state:   initial,
		ignored: map[schemas.ResetType]bool{},
		resets:  make(chan string, 64),
		polls:   make(chan struct{}, 64),
	}
	mux := chi.NewMux()
	wrap := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			m.inFlight.Add(1)
			defer m.inFlight.Add(-1)
			h(w, r)
		}
	}
	mux.HandleFunc("/redfish/v1/", wrap(test.Make(test.RESPONSE_ServiceRoot)))
	mux.HandleFunc("/redfish/v1", wrap(test.Make(test.RESPONSE_ServiceRoot)))
	mux.HandleFunc("/redfish/Systems", wrap(test.Make(test.RESPONSE_Systems)))
	mux.HandleFunc("/redfish/v1/Systems", wrap(test.Make(test.RESPONSE_Systems)))
	mux.HandleFunc("/redfish/v1/Systems/Node0", wrap(func(w http.ResponseWriter, r *http.Request) {
		if m.responded.Load() {
			select {
			case m.polls <- struct{}{}:
			default:
			}
		}
		m.mu.Lock()
		state := m.state
		m.mu.Unlock()
		_, _ = w.Write([]byte(fmt.Sprintf(`{
			"@odata.id": "/redfish/v1/Systems/Node0",
			"@odata.type": "#ComputerSystem.v1_5_0.ComputerSystem",
			"Id": "Node0", "Name": "Node0", "PowerState": "%s",
			"Actions": { "#ComputerSystem.Reset": {
				"ResetType@Redfish.AllowableValues": ["On","ForceOff","GracefulShutdown","ForceRestart"],
				"target": "/redfish/v1/Systems/Node0/Actions/ComputerSystem.Reset"
			}}
		}`, state)))
	}))
	mux.HandleFunc("/redfish/v1/Systems/Node0/Actions/ComputerSystem.Reset", wrap(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ ResetType string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		rt := schemas.ResetType(body.ResetType)
		m.mu.Lock()
		m.resetLog = append(m.resetLog, string(rt))
		m.mu.Unlock()
		// Signal, but never block the mock on an unread signal: tests that
		// don't drain the channel (e.g. the load test) must not wedge the
		// reset handler.
		select {
		case m.resets <- string(rt):
		default:
		}
		if gate := m.gate; gate != nil {
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			case <-time.After(30 * time.Second):
			}
		}
		m.mu.Lock()
		if !m.ignored[rt] {
			switch rt {
			case schemas.OnResetType, schemas.ForceOnResetType:
				m.state = schemas.OnPowerState
			case schemas.ForceOffResetType, schemas.GracefulShutdownResetType:
				m.state = schemas.OffPowerState
			}
		}
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		m.responded.Store(true)
	}))
	m.srv = httptest.NewTLSServer(mux)
	t.Cleanup(m.srv.Close)
	return m
}

// ignore makes the mock disregard the given reset types (the power state
// never changes in response to them).
func (m *controlledMock) ignore(types ...schemas.ResetType) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rt := range types {
		m.ignored[rt] = true
	}
}

// log returns the reset types received so far, in order.
func (m *controlledMock) log() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.resetLog...)
}

// expectReset waits for the next reset the mock receives, failing the test if
// none arrives within the timeout.
func (m *controlledMock) expectReset(t *testing.T, timeout time.Duration) string {
	t.Helper()
	select {
	case rt := <-m.resets:
		return rt
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for a reset to reach the mock (log so far: %v)", m.log())
		return ""
	}
}

// expectNoReset asserts that no further reset reaches the mock within the
// given window.
func (m *controlledMock) expectNoReset(t *testing.T, window time.Duration) {
	t.Helper()
	select {
	case rt := <-m.resets:
		t.Fatalf("unexpected reset %q reached the mock (log: %v)", rt, m.log())
	case <-time.After(window):
	}
}

// doAsync issues a request against the handler in a goroutine and returns a
// channel that receives the recorded response.
func doAsync(h http.Handler, req *http.Request) <-chan *httptest.ResponseRecorder {
	ch := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		ch <- rec
	}()
	return ch
}

func postPowerReq(t *testing.T, body map[string]any) *http.Request {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/power", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	return req
}

// TestConflictingPowerActionsSerialize verifies that a power operation issued
// while a conflicting operation is in flight on the same (BMC, system) target
// does not interleave with it: the second operation's reset must not reach
// the BMC until the first operation has fully completed.
func TestConflictingPowerActionsSerialize(t *testing.T) {
	mock := newControlledMock(t, schemas.OnPowerState)
	h := newTestHandler(t, server.Config{})

	// Gate the mock's reset handler: the first operation ("off") holds its
	// reset open, so any interleaved second operation would be observable as
	// a reset reaching the mock while the gate is still closed.
	gate := make(chan struct{})
	mock.gate = gate

	// Operation A: graceful off, with confirmation. It blocks inside the
	// mock's gated reset handler.
	aDone := doAsync(h, postPowerReq(t, map[string]any{
		"bmc": mock.srv.URL, "system": "Node0", "operation": "off", "wait": true, "timeoutSeconds": 10,
	}))
	if got := mock.expectReset(t, 15*time.Second); got != string(schemas.GracefulShutdownResetType) {
		t.Fatalf("first reset = %q, want GracefulShutdown", got)
	}

	// Operation B: conflicting "on" against the same target. It must queue
	// behind A, not interleave.
	bDone := doAsync(h, postPowerReq(t, map[string]any{
		"bmc": mock.srv.URL, "system": "Node0", "operation": "on",
	}))

	// While A is still gated, B's reset must not reach the BMC.
	mock.expectNoReset(t, 300*time.Millisecond)

	// Let A finish; B may now proceed.
	close(gate)

	select {
	case rec := <-aDone:
		if rec.Code != http.StatusOK {
			t.Fatalf("operation A status = %d, want 200 (confirmed); body=%s", rec.Code, rec.Body.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("operation A did not complete after the gate was released")
	}

	if got := mock.expectReset(t, 15*time.Second); got != string(schemas.OnResetType) {
		t.Fatalf("second reset = %q, want On", got)
	}
	select {
	case rec := <-bDone:
		if rec.Code != http.StatusAccepted {
			t.Fatalf("operation B status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("operation B did not complete")
	}

	// The BMC saw the operations strictly in order: off, then on.
	want := []string{string(schemas.GracefulShutdownResetType), string(schemas.OnResetType)}
	if got := mock.log(); !equalStrings(got, want) {
		t.Fatalf("reset log = %v, want %v", got, want)
	}
	// And the final state matches the last operation, with no contradiction.
	rec := do(t, h, http.MethodGet, powerQuery("/v1/power", mock.srv.URL, "Node0"), nil, nil)
	if rec.Code != http.StatusOK || decodeBody(t, rec)["powerState"] != string(schemas.OnPowerState) {
		t.Fatalf("final power state inconsistent: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

// TestWaitAbortedOnClientDisconnect verifies that when the client of a
// wait-confirmed operation goes away, the server stops advancing the machine:
// confirmation stops, the graceful→forced escalation is NOT issued, and the
// result is distinguishably "aborted" rather than "timed-out".
func TestWaitAbortedOnClientDisconnect(t *testing.T) {
	mock := newControlledMock(t, schemas.OnPowerState)
	// The node ignores GracefulShutdown, so without the fix the operation
	// would "time out" (due to the cancelled context) and then escalate to
	// ForceOff — advancing the machine after the caller is gone.
	mock.ignore(schemas.GracefulShutdownResetType)
	h := newTestHandler(t, server.Config{})

	ctx, cancel := context.WithCancel(context.Background())
	req := postPowerReq(t, map[string]any{
		"bmc": mock.srv.URL, "system": "Node0", "operation": "off", "wait": true, "timeoutSeconds": 60,
	})
	done := doAsync(h, req.WithContext(ctx))

	// Wait for the graceful attempt to be issued AND for the confirmation
	// loop to start polling (so the disconnect lands mid-confirmation, not
	// mid-issue), then drop the client.
	if got := mock.expectReset(t, 15*time.Second); got != string(schemas.GracefulShutdownResetType) {
		t.Fatalf("first reset = %q, want GracefulShutdown", got)
	}
	select {
	case <-mock.polls:
	case <-time.After(15 * time.Second):
		t.Fatal("confirmation polling did not start")
	}
	cancel()

	var rec *httptest.ResponseRecorder
	select {
	case rec = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after the client disconnected")
	}
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (unconfirmed); body=%s", rec.Code, rec.Body.String())
	}
	if got := decodeBody(t, rec)["status"]; got != "aborted" {
		t.Fatalf("status field = %v, want %q (distinguishable from a timeout)", got, "aborted")
	}

	// The machine must not be advanced further: no ForceOff escalation.
	mock.expectNoReset(t, 500*time.Millisecond)
	if got := mock.log(); !equalStrings(got, []string{string(schemas.GracefulShutdownResetType)}) {
		t.Fatalf("reset log = %v, want only the initial GracefulShutdown", got)
	}
}

// TestWaitTimeoutReturnsUnconfirmed verifies that a wait-confirmed operation
// whose own deadline expires reports a distinguishable unconfirmed result
// (202 + "timed-out") rather than a generic error.
func TestWaitTimeoutReturnsUnconfirmed(t *testing.T) {
	mock := newControlledMock(t, schemas.OnPowerState)
	mock.ignore(schemas.GracefulShutdownResetType)
	h := newTestHandler(t, server.Config{})

	// soft-off has no forced escalation, so the operation simply times out.
	rec := do(t, h, http.MethodPost, "/v1/power", map[string]any{
		"bmc": mock.srv.URL, "system": "Node0", "operation": "soft-off", "wait": true, "timeoutSeconds": 1,
	}, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (unconfirmed); body=%s", rec.Code, rec.Body.String())
	}
	if got := decodeBody(t, rec)["status"]; got != "timed-out" {
		t.Fatalf("status field = %v, want %q", got, "timed-out")
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
