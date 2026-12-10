package signaling

// connect_guard.go — the per-agent in-flight guard for the two-number connect
// (POST /v1/calls/connect, the console's "dual-number callback"). A connect
// dials the agent's phone FIRST and only then the customer, so two concurrent
// connects for the same agent number would ring the same handset twice, open
// two billed carrier legs and produce two "ringing" rows for one person.
//
// The guard makes one callback from initiation to terminal state a single
// claim: the first request for a (tenant, normalized-agent-number) pair owns
// the slot until runConnect's unified finish has reaped every leg and settled
// the CDR; every racing request is refused up front with errConnectInFlight —
// before a call row exists and before a carrier leg is placed — so a conflict
// can never leave an orphan "ringing" record or a held placeholder behind.
//
// The key uses the normalized E.164 agent number (Connect normalizes both
// numbers before claiming), so the same handset typed as 9876543210 /
// 09876543210 / +919876543210 cannot take two claims. The map is per gateway
// process; the control API pins a tenant's place requests to one gateway
// control listener, and the claim's lifetime is exactly the call's lifetime.

import (
	"errors"
	"sync"

	"github.com/google/uuid"
)

// errConnectInFlight is returned when the agent already has an unsettled
// connect on this gateway. controlPlaced maps it to HTTP 409, so the API's
// gatewayPlace passes the conflict straight through to the console.
var errConnectInFlight = errors.New("agent already has a callback in progress")

// connectAgentKey scopes the guard to one tenant's normalized agent number.
func connectAgentKey(tenant uuid.UUID, agentE164 string) string {
	return tenant.String() + "|" + agentE164
}

// beginConnect claims the agent's single connect slot. It returns a nil release
// and false when the agent already has a connect that has not fully settled;
// the caller must then refuse without placing anything. On success the
// returned release is idempotent and is the ONLY way the slot is freed:
// Connect hands it to runConnect, whose finish funnel defers it on every exit
// path (agent/customer no-answer, either side's hangup first, bridged
// hangup, attach failure, panic unwinding).
func (s *Server) beginConnect(tenant uuid.UUID, agentE164 string) (func(), bool) {
	key := connectAgentKey(tenant, agentE164)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.connectAgents == nil {
		s.connectAgents = make(map[string]struct{})
	}
	if _, busy := s.connectAgents[key]; busy {
		return nil, false
	}
	s.connectAgents[key] = struct{}{}

	var once sync.Once
	release := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.connectAgents, key)
			s.mu.Unlock()
		})
	}
	return release, true
}

// connectInFlight reports whether the agent currently owns a connect claim.
// Tests and diagnostics use it; the hot initiation path uses beginConnect.
func (s *Server) connectInFlight(tenant uuid.UUID, agentE164 string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.connectAgents[connectAgentKey(tenant, agentE164)]
	return ok
}

// activeConnects is the number of agent connect claims currently held — the
// "active placeholder" gauge the concurrency budget asserts returns to zero
// once a burst round has converged.
func (s *Server) activeConnects() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.connectAgents)
}
