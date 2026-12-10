package signaling

// connect.go — two-number connect (click-to-call / callback, the API's POST
// /v1/calls/connect): ring the agent's phone and, once it answers, the
// client's, then join both legs into one room as ports. The call is then like
// any other media-plane call: one CDR, the same recording (agent left, client
// right), supervisable. The agent hears the tenant's hold music while the
// client rings. Either side hanging up ends the call; a number that doesn't
// answer fails it.
//
// One connect is a single, converging state chain per agent phone:
//
//	validate numbers → resolve trunks → claim the agent slot → drain/port
//	→ open the CDR (ringing) → ring agent → attach agent → hold music →
//	ring client → attach client + answer/record → bridged → either side ends
//	→ stop music, settle the CDR to its terminal cause, hang/detach the other
//	leg, release the port count and the agent claim.
//
// The per-agent claim (connect_guard.go) refuses a second connect while one is
// unsettled, so a handset never rings twice and a refused request opens no row
// and dials no leg. Every background exit goes through runConnect's one finish
// funnel, so no outcome can leave the record in "ringing", the music playing, a
// carrier leg alive or a placeholder occupied.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/shridarpatil/tring/internal/authtoken"
	"github.com/shridarpatil/tring/internal/dial"
	"github.com/shridarpatil/tring/internal/logging"
	"github.com/shridarpatil/tring/internal/media/room"
	"github.com/shridarpatil/tring/internal/trunkselect"
)

// connectRingTimeout bounds how long each number rings. A var (not a const) so
// the no-answer/timeout verification can shorten it without waiting a minute.
var connectRingTimeout = 60 * time.Second

// errConnectNoCDR: the call row couldn't be created, so the call isn't placed
// (it would be invisible).
var errConnectNoCDR = errors.New("could not record the call")

// Connect validates both numbers, claims the agent's single in-flight slot,
// opens the call row (ringing) and places the call in the background,
// returning the call's id. Errors are returned only for calls never placed —
// and in that case no call row exists and no slot is held: an illegal number,
// a tenant without a trunk, an agent with an in-flight callback, or a
// draining gateway all fail closed before anything is occupied. A number that
// doesn't answer fails the opened call row instead, in the background.
func (s *Server) Connect(ctx context.Context, tenant uuid.UUID, agentNumber, clientNumber string) (uuid.UUID, error) {
	if s.cfg.Originator == nil || s.cfg.Trunks == nil || s.cfg.Calls == nil {
		return uuid.Nil, errDialUnavailable
	}
	agent, err := dial.India(agentNumber)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: agent_number: %v", errDialInvalidNumber, err)
	}
	client, err := dial.India(clientNumber)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: client_number: %v", errDialInvalidNumber, err)
	}
	trunks, err := s.cfg.Trunks.OutboundTrunks(ctx, tenant)
	if err != nil || len(trunks) == 0 {
		return uuid.Nil, fmt.Errorf("%w: %v", errDialNoTrunk, err)
	}

	// One unsettled callback per (tenant, normalized agent number). The claim
	// is taken after pure validation and the trunk check (so those failures
	// never occupy the agent) and before the CDR/port work; a burst of
	// concurrent requests serializes here in lock time: exactly one proceeds,
	// the rest get errConnectInFlight within the conflict budget with nothing
	// placed and nothing recorded.
	releaseClaim, ok := s.beginConnect(tenant, agent)
	if !ok {
		return uuid.Nil, errConnectInFlight
	}

	// startPortCall counts the call for Drain and refuses while draining. A
	// refusal hands the agent claim straight back; calls already in flight
	// keep running and Drain waits for them.
	if !s.startPortCall() {
		releaseClaim()
		return uuid.Nil, errDraining
	}

	// from = the agent (rung first), to = the client.
	roomID := room.RoomID(tenant.String() + "/connect-" + uuid.NewString())
	s.cfg.Calls.StartedOutbound(ctx, tenant, string(roomID), agent, client, "", "")
	callID := s.cfg.Calls.CallID(string(roomID))
	if callID == uuid.Nil {
		// The row could not be opened: nothing is running, so free both slots
		// instead of leaving the agent claimed by an invisible call.
		s.endPortCall()
		releaseClaim()
		return uuid.Nil, errConnectNoCDR
	}
	go s.runConnect(roomID, tenant, agent, client, trunks, releaseClaim)
	return callID, nil
}

// runConnect places a Connect call: agent first, then client, then waits for
// either side to hang up. The agent leg dials on Connect's up-front selection
// (trunks) so that check doesn't advance a round_robin rotation on its own.
//
// Every exit reaches finish exactly once (guarded by sync.Once): the wait
// music is stopped, the CDR is settled to its terminal cause first, then the
// known legs are hung up and detached, the Drain port count is decremented and
// the agent claim released. The deferred fallback covers an unexpected return
// or panic unwinding so a placeholder can never be stranded.
func (s *Server) runConnect(roomID room.RoomID, tenant uuid.UUID, agent, client string, trunks []trunkselect.Trunk, releaseClaim func()) {
	var (
		finishOnce sync.Once
		stopHold   func()
		agentPID   room.ParticipantID
		clientPID  room.ParticipantID
		clientSet  bool
	)

	// finish is the single terminal funnel for every path below. status is
	// "failed" for a call that never bridged (CDR Failed) and "ended" for a
	// bridged conversation (CDR Ended).
	finish := func(status, cause string) {
		finishOnce.Do(func() {
			if stopHold != nil {
				stopHold() // the wait music must never outlive the call
				stopHold = nil
			}
			// Settle the record off "ringing" BEFORE hanging the surviving
			// leg up, so a terminal CDR is never observed after the teardown.
			if s.cfg.Calls != nil {
				if status == "failed" {
					s.cfg.Calls.Failed(string(roomID), cause)
				} else {
					s.cfg.Calls.Ended(string(roomID), cause)
				}
			}
			pids := make([]room.ParticipantID, 0, 2)
			if agentPID != "" {
				pids = append(pids, agentPID)
			}
			if clientSet && clientPID != "" {
				pids = append(pids, clientPID)
			}
			s.endConnect(roomID, pids...) // a leg that already ended is a no-op hangup
			s.endPortCall()
			releaseClaim() // last: the agent may start the next callback only after full reaping
			s.log.Info("connect: settled", "room", roomID, "status", status, "cause", cause)
		})
	}
	// Backstop for any return path that forgot to call finish (and for panic
	// unwinding): settle as a system failure and release every placeholder.
	defer func() { finish("failed", "system") }()

	s.sfu.SetRoomCodec(roomID, phoneCodec) // two phone legs: no browser, no transcode
	defer s.sfu.SetRoomCodec(roomID, room.Opus)

	// ── Leg 1: ring the agent's phone. ──────────────────────────────────────
	octx, cancel := context.WithTimeout(context.Background(), connectRingTimeout)
	agentLeg, callerID, _, err := s.originateOn(octx, roomID, tenant, trunks, agent, "", nil)
	cancel()
	if err != nil {
		s.log.Warn("connect: agent's number not answered", "room", roomID, "to", agent, "err", err)
		finish("failed", "agent_not_answered")
		return
	}
	agentPID = agentLeg.Source.ID()
	tagParticipant(agentPID, "agent")
	if err := s.sfu.AttachPort(roomID, agentLeg.Source, agentLeg.Codec, agentLeg.Write); err != nil {
		s.log.Error("connect: attach agent failed", "room", roomID, "err", err)
		finish("failed", "system") // endConnect hangs up the answered agent leg
		return
	}
	s.log.Info("connect: agent answered, ringing client", "room", roomID, "to", client, "caller_id", callerID)

	// ── Leg 2: the agent hears hold music while the client rings. ──────────
	stopHold = s.playHold(roomID, s.tenantHoldMusic(roomID))
	octx, cancel = context.WithTimeout(context.Background(), connectRingTimeout)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-agentLeg.Done: // agent hung up first: cancel the client ring now
			cancel()
		case <-octx.Done(): // the ring timed out (or the dial returned and cancelled)
		}
	}()
	clientLeg, _, _, oerr := s.originateOut(octx, roomID, tenant, client, "", nil)
	cancel()
	<-watchDone // let the agent-hangup watcher's cancellation settle before classifying
	// The client ring phase is over (answered, failed, timed out or
	// cancelled by the agent's hangup): stop the music immediately; the stop
	// func is itself idempotent and finish calls it again as a backstop.
	if stopHold != nil {
		stopHold()
		stopHold = nil
	}

	// The agent may have hung up while the client was ringing — including the
	// window where the client answered at the same instant. That settles as
	// an agent hangup, not as a connected call, and any fresh client leg is
	// hung up too.
	agentHungUp := closed(agentLeg.Done)
	if oerr != nil || agentHungUp {
		cause := "client_not_answered"
		if agentHungUp {
			cause = "agent_hangup"
		}
		s.log.Warn("connect: client not connected", "room", roomID, "to", client, "cause", cause, "err", oerr)
		if clientLeg != nil {
			clientPID = clientLeg.Source.ID()
			clientSet = true
		}
		finish("failed", cause)
		return
	}
	clientPID = clientLeg.Source.ID()
	clientSet = true
	tagParticipant(clientPID, "callee")
	if err := s.sfu.AttachPort(roomID, clientLeg.Source, clientLeg.Codec, clientLeg.Write); err != nil {
		s.log.Error("connect: attach client failed", "room", roomID, "err", err)
		finish("failed", "system")
		return
	}

	// ── Both connected: answered and recording starts (client left channel, ─
	// agent right — the same stereo layout as every outbound call).
	if sink := s.cfg.Calls.Customer(string(roomID), clientPID); sink != nil {
		s.sfu.AddSink(roomID, clientPID, sink)
	}
	if sink := s.cfg.Calls.Answered(string(roomID), agentPID, ""); sink != nil {
		s.sfu.AddSink(roomID, agentPID, sink)
	}
	s.log.Info("connect: connected", "room", roomID)

	// ── Bridged: whichever side hangs up first decides the cause; finish ────
	// then hangs/detaches the OTHER leg, so neither party is left in billed
	// dead air and the record reaches its terminal state.
	cause := "client_hangup"
	select {
	case <-agentLeg.Done:
		cause = "agent_hangup"
	case <-clientLeg.Done:
	}
	finish("ended", cause)
}

// endConnect hangs up and detaches a Connect call's legs (a leg that already
// ended is a no-op hangup) and ends any supervisor sessions.
func (s *Server) endConnect(roomID room.RoomID, pids ...room.ParticipantID) {
	for _, pid := range pids {
		_ = s.cfg.Originator.HangupOutbound(pid)
		s.sfu.DetachPort(roomID, pid)
		logging.ClearParticipant(string(pid))
	}
	s.closeSupervisors(roomID)
	s.log.Info("connect: room ended", "room", roomID)
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// ControlHandler serves the API-only control endpoints. cmd/tring serves it
// on its own loopback listener (gateway_control_addr), never on the public one.
func (s *Server) ControlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /control/campaign", s.handleControlCampaign)
	mux.HandleFunc("POST /control/connect", s.handleControlConnect)
	mux.HandleFunc("POST /control/call", s.handleControlCall)
	mux.HandleFunc("POST /control/agent-kick", s.handleControlAgentKick)
	mux.HandleFunc("POST /control/transfer", s.handleControlTransfer)
	mux.HandleFunc("POST /control/wrap-up-done", s.handleControlWrapUpDone)
	return mux
}

// handleControlTransfer is POST /control/transfer {room, sip, to_sip | to_team}
// → 204: the API's REST blind transfer of agent sip's leg in room. It runs the
// agent's own msgTransfer (commitTransfer), so the agent's SDK gets the same
// transfer-ok + ended. 404 when this gateway has no such agent leg in the
// token's tenant (which is also what keeps one tenant off another's rooms);
// 400/409 for a refused transfer, with the agent still on the call.
func (s *Server) handleControlTransfer(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.controlTenant(w, r)
	if !ok {
		return
	}
	var req struct {
		Room   string `json:"room"`
		SIP    string `json:"sip"`
		ToSip  string `json:"to_sip"`
		ToTeam string `json:"to_team"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.Room == "" || req.SIP == "" {
		controlError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	p, c := s.agentCallLeg(tenant.String(), req.SIP, room.RoomID(req.Room))
	if p == nil {
		controlError(w, http.StatusNotFound, "agent is not on that call")
		return
	}
	if c == nil {
		// Mid-reconnect (page refresh): there's no socket to tell the agent the
		// call left them, so its SDK would rejoin and break the transfer.
		controlError(w, http.StatusConflict, "agent is reconnecting")
		return
	}
	ring, err := s.commitTransfer(c, p, tenant, req.SIP, req.ToSip, req.ToTeam)
	switch {
	case errors.Is(err, errTransferTarget), errors.Is(err, errTransferSelf):
		controlError(w, http.StatusBadRequest, err.Error())
		return
	case err != nil:
		controlError(w, http.StatusConflict, err.Error())
		return
	}
	go ring()
	w.WriteHeader(http.StatusNoContent)
}

// handleControlConnect is POST /control/connect {agent_number, client_number}
// → 201 {call_id}. The tenant comes from the token.
func (s *Server) handleControlConnect(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.controlTenant(w, r)
	if !ok {
		return
	}
	var req struct {
		AgentNumber  string `json:"agent_number"`
		ClientNumber string `json:"client_number"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		controlError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	callID, err := s.Connect(r.Context(), tenant, req.AgentNumber, req.ClientNumber)
	s.controlPlaced(w, tenant, callID, err)
}

// handleControlCall is POST /control/call {agent_sip, to, agent_label?,
// caller_id?} → 201 {call_id}: click-to-call to a web agent (clicktocall.go).
func (s *Server) handleControlCall(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.controlTenant(w, r)
	if !ok {
		return
	}
	var req struct {
		AgentSIP   string `json:"agent_sip"`
		To         string `json:"to"`
		AgentLabel string `json:"agent_label"`
		CallerID   string `json:"caller_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.AgentSIP == "" {
		controlError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	callID, err := s.Call(r.Context(), tenant, CallRequest{
		AgentSIP: req.AgentSIP, To: req.To, Label: req.AgentLabel, CallerID: req.CallerID,
	})
	s.controlPlaced(w, tenant, callID, err)
}

// handleControlAgentKick is POST /control/agent-kick {sip} → 204: the API
// renamed the agent, so their presence socket is registered under a name that
// no longer exists. Closing it makes the SDK reconnect with a fresh token
// carrying the new name — an ordinary drop, so no new wire message. A no-op
// when the agent isn't connected to this gateway.
func (s *Server) handleControlAgentKick(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.controlTenant(w, r)
	if !ok {
		return
	}
	var req struct {
		SIP string `json:"sip"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.SIP == "" {
		controlError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	s.kickAgent(tenant.String(), req.SIP)
	w.WriteHeader(http.StatusNoContent)
}

// controlTenant authenticates a control request by the API's token and returns
// its tenant, or answers 401.
func (s *Server) controlTenant(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	raw := bearer(r)
	if raw == "" {
		controlError(w, http.StatusUnauthorized, "missing token")
		return uuid.Nil, false
	}
	c, err := authtoken.ParseControl(raw, s.cfg.JWTSecret)
	if err != nil {
		controlError(w, http.StatusUnauthorized, "invalid token")
		return uuid.Nil, false
	}
	return c.TenantID, true
}

// controlPlaced answers a call-placing control request: 201 {call_id}, or the
// status for why the call wasn't placed.
func (s *Server) controlPlaced(w http.ResponseWriter, tenant, callID uuid.UUID, err error) {
	switch {
	case errors.Is(err, errDialInvalidNumber), errors.Is(err, errDialCallerID):
		controlError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, errDialNoTrunk):
		controlError(w, http.StatusUnprocessableEntity, "no outbound trunk")
		return
	case errors.Is(err, errAgentOffline), errors.Is(err, errAgentBusy), errors.Is(err, errConnectInFlight):
		// 409 Conflict: the agent (widget or phone) already has an unsettled
		// callback. The caller may retry after the call settles; this is not a
		// malformed request.
		controlError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, errDialUnavailable):
		controlError(w, http.StatusServiceUnavailable, "outbound calling not available")
		return
	case errors.Is(err, errDraining):
		controlError(w, http.StatusServiceUnavailable, err.Error())
		return
	case err != nil:
		s.log.Error("control: call not placed", "tenant", tenant, "err", err)
		controlError(w, http.StatusInternalServerError, "call not placed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]uuid.UUID{"call_id": callID})
}

func controlError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
