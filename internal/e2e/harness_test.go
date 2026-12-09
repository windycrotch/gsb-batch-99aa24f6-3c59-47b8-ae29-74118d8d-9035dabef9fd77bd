// SPDX-FileCopyrightText: Copyright 2026 SAP SE or an SAP affiliate company
//
// SPDX-License-Identifier: Apache-2.0

// Package e2e contains an HTTP-level acceptance harness for the endpoint
// lifecycle. It is SKIPPED unless ARCHER_E2E=1 is set; when enabled it boots
// the real go-swagger HTTP stack with the real controller and a real PostgreSQL
// (ARCHER_E2E_DSN), plus an in-process Neutron stub and a simulator of the
// backend agent's PENDING_DELETE cleanup. The stub is test infrastructure
// only and is never part of the production request chain.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/loads"
	"github.com/google/uuid"
	"github.com/gophercloud/gophercloud/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/z0ne-dev/mgx/v2"

	"github.com/sapcc/archer/v2/internal/config"
	"github.com/sapcc/archer/v2/internal/controller"
	"github.com/sapcc/archer/v2/internal/db/migrations"
	"github.com/sapcc/archer/v2/internal/middlewares"
	"github.com/sapcc/archer/v2/internal/neutron"
	"github.com/sapcc/archer/v2/models"
	"github.com/sapcc/archer/v2/restapi/operations"
	"github.com/sapcc/archer/v2/restapi/operations/endpoint"
	"github.com/sapcc/archer/v2/restapi/operations/quota"
	"github.com/sapcc/archer/v2/restapi/operations/service"
)

// Fixed sample topology for the shared endpoint target network. Each scenario
// provisions its own service network owned by its project.
const (
	epNetID    = "22222222-2222-4222-8222-222222222222"
	epSubnetID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	physnet    = "physnet1"
	agentHost  = "e2e-host"
)

func e2eDSN() string {
	if dsn := os.Getenv("ARCHER_E2E_DSN"); dsn != "" {
		return dsn
	}
	return "postgres://postgres:postgres@127.0.0.1:5433/archer_e2e?sslmode=disable"
}

func specPath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "swagger.yaml")
}

// ---------------------------------------------------------------------------
// Neutron stub
// ---------------------------------------------------------------------------

type stubPort struct {
	ID          string
	NetworkID   string
	SubnetID    string
	IP          string
	ProjectID   string
	DeviceOwner string
	DeviceID    string
}

type netFixture struct {
	SubnetID  string
	ProjectID string
	SegmentID int
}

type neutronStub struct {
	mu             sync.Mutex
	srv            *httptest.Server
	ports          map[string]*stubPort
	networks       map[string]netFixture
	failDeletes    map[string]int // portID -> number of DELETEs forced to 500
	deleteAttempts map[string]int // portID -> total DELETE requests seen
	ipSeq          int
}

func newNeutronStub(t *testing.T) *neutronStub {
	t.Helper()
	s := &neutronStub{
		ports:          make(map[string]*stubPort),
		networks:       make(map[string]netFixture),
		failDeletes:    make(map[string]int),
		deleteAttempts: make(map[string]int),
	}
	// Shared endpoint target network: no service-create project check runs
	// against it (endpoint creation only reads its subnets).
	s.networks[epNetID] = netFixture{SubnetID: epSubnetID, ProjectID: "proj-endpoint-net", SegmentID: 100}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2.0/networks/{id}", s.handleNetwork)
	mux.HandleFunc("GET /v2.0/network-ip-availabilities/{id}", s.handleIPAvailability)
	mux.HandleFunc("GET /v2.0/ports", s.handleListPorts)
	mux.HandleFunc("POST /v2.0/ports", s.handleCreatePort)
	mux.HandleFunc("GET /v2.0/ports/{id}", s.handleGetPort)
	mux.HandleFunc("DELETE /v2.0/ports/{id}", s.handleDeletePort)
	mux.HandleFunc("PUT /v2.0/ports/{id}", s.handleUpdatePort)
	s.srv = httptest.NewServer(mux)
	t.Cleanup(s.srv.Close)
	return s
}

// addNetwork registers a Neutron network owned by project. Each scenario gets
// its own service network so the handler's network/project ownership check
// matches the project that creates the service.
func (s *neutronStub) addNetwork(id, subnetID, project string) {
	s.mu.Lock()
	s.networks[id] = netFixture{SubnetID: subnetID, ProjectID: project, SegmentID: 100}
	s.mu.Unlock()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func neutronNotFound(w http.ResponseWriter, id string) {
	writeJSON(w, http.StatusNotFound, map[string]any{
		"NeutronError": map[string]string{
			"type":    "PortNotFound",
			"message": fmt.Sprintf("Port %s could not be found.", id),
		},
	})
}

func (s *neutronStub) handleNetwork(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	fx, ok := s.networks[id]
	s.mu.Unlock()
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, fmt.Sprintf(`{"NeutronError":{"type":"NetworkNotFound","message":"Network %s could not be found."}}`, id))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"network": map[string]any{
		"id":         id,
		"name":       "net-" + id[:8],
		"subnets":    []string{fx.SubnetID},
		"project_id": fx.ProjectID,
		"segments": []map[string]any{{
			"provider:physical_network": physnet,
			"provider:network_type":     "vlan",
			"provider:segmentation_id":  fx.SegmentID,
		}},
	}})
}

func (s *neutronStub) handleIPAvailability(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	writeJSON(w, http.StatusOK, map[string]any{"network_ip_availability": map[string]any{
		"network_id":   id,
		"network_name": "net",
		"tenant_id":    "proj-stub",
		"total_ips":    256,
		"used_ips":     0,
	}})
}

func (s *neutronStub) handleListPorts(w http.ResponseWriter, r *http.Request) {
	// The service-create SNAT/SelfIP conflict checks list agent-owned ports;
	// the stub topology has none, so always return an empty list.
	writeJSON(w, http.StatusOK, map[string]any{"ports": []any{}})
}

func (s *neutronStub) handleCreatePort(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string `json:"name"`
		NetworkID   string `json:"network_id"`
		TenantID    string `json:"tenant_id"`
		ProjectID   string `json:"project_id"`
		DeviceOwner string `json:"device_owner"`
		DeviceID    string `json:"device_id"`
		FixedIPs    []struct {
			SubnetID  string `json:"subnet_id"`
			IPAddress string `json:"ip_address"`
		} `json:"fixed_ips"`
	}
	// gophercloud wraps create options under the Neutron "port" key.
	var wrapper struct {
		Port json.RawMessage `json:"port"`
	}
	if err := json.NewDecoder(r.Body).Decode(&wrapper); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := json.Unmarshal(wrapper.Port, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.mu.Lock()
	s.ipSeq++
	seq := s.ipSeq
	s.mu.Unlock()

	subnet := epSubnetID
	if len(req.FixedIPs) > 0 && req.FixedIPs[0].SubnetID != "" {
		subnet = req.FixedIPs[0].SubnetID
	}
	ip := fmt.Sprintf("10.30.%d.%d", (seq/254)+1, seq%254+1)
	if len(req.FixedIPs) > 0 && req.FixedIPs[0].IPAddress != "" {
		ip = req.FixedIPs[0].IPAddress
	}
	project := req.ProjectID
	if project == "" {
		project = req.TenantID
	}
	p := &stubPort{
		ID:          uuid.NewString(),
		NetworkID:   req.NetworkID,
		SubnetID:    subnet,
		IP:          ip,
		ProjectID:   project,
		DeviceOwner: req.DeviceOwner,
		DeviceID:    req.DeviceID,
	}
	s.mu.Lock()
	s.ports[p.ID] = p
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, portResponse(p))
}

func portResponse(p *stubPort) map[string]any {
	return map[string]any{"port": map[string]any{
		"id":              p.ID,
		"name":            p.DeviceID,
		"status":          "ACTIVE",
		"network_id":      p.NetworkID,
		"project_id":      p.ProjectID,
		"device_owner":    p.DeviceOwner,
		"device_id":       p.DeviceID,
		"binding:host_id": agentHost,
		"fixed_ips":       []map[string]string{{"subnet_id": p.SubnetID, "ip_address": p.IP}},
	}}
}

func (s *neutronStub) handleGetPort(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	p, ok := s.ports[id]
	s.mu.Unlock()
	if !ok {
		// Ports pre-seeded by tests are registered via seedPort.
		neutronNotFound(w, id)
		return
	}
	writeJSON(w, http.StatusOK, portResponse(p))
}

func (s *neutronStub) handleUpdatePort(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	p, ok := s.ports[id]
	s.mu.Unlock()
	if !ok {
		neutronNotFound(w, id)
		return
	}
	writeJSON(w, http.StatusOK, portResponse(p))
}

func (s *neutronStub) handleDeletePort(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	s.deleteAttempts[id]++
	if s.failDeletes[id] > 0 {
		s.failDeletes[id]--
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"NeutronError": map[string]string{
				"type":    "InternalServerError",
				"message": "simulated backend cleanup failure for port " + id,
			},
		})
		return
	}
	delete(s.ports, id)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// seedPort registers a caller-supplied port (e.g. a shared target_port for the
// concurrent same-port scenario).
func (s *neutronStub) seedPort(id, project string) *stubPort {
	p := &stubPort{
		ID:        id,
		NetworkID: epNetID,
		SubnetID:  epSubnetID,
		IP:        "10.30.99.1",
		ProjectID: project,
	}
	s.mu.Lock()
	s.ports[id] = p
	s.mu.Unlock()
	return p
}

// failDeleteOnce makes the next DELETE for portID fail with 500 exactly once.
func (s *neutronStub) failDeleteOnce(portID string) {
	s.mu.Lock()
	s.failDeletes[portID] = 1
	s.mu.Unlock()
}

func (s *neutronStub) deleteAttemptCount(portID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteAttempts[portID]
}

// client builds a NeutronClient pointed at the stub with the /v2.0 resource base.
func (s *neutronStub) client() *neutron.NeutronClient {
	sc := &gophercloud.ServiceClient{
		ProviderClient: &gophercloud.ProviderClient{TokenID: "e2e-token"},
		Endpoint:       s.srv.URL + "/",
		ResourceBase:   s.srv.URL + "/v2.0/",
	}
	nc := &neutron.NeutronClient{ServiceClient: sc}
	nc.InitCache()
	return nc
}

// ---------------------------------------------------------------------------
// Backend cleanup simulator (mirrors the agent PENDING_DELETE contract)
// ---------------------------------------------------------------------------

type cleaner struct {
	pool     *pgxpool.Pool
	nc       *neutron.NeutronClient
	interval time.Duration
	paused   atomic.Bool
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func newCleaner(pool *pgxpool.Pool, nc *neutron.NeutronClient, interval time.Duration) *cleaner {
	return &cleaner{pool: pool, nc: nc, interval: interval, stopCh: make(chan struct{}), doneCh: make(chan struct{})}
}

func (c *cleaner) Start() {
	go func() {
		defer close(c.doneCh)
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-c.stopCh:
				return
			case <-ticker.C:
				if !c.paused.Load() {
					_ = c.Sweep(context.Background())
				}
			}
		}
	}()
}

func (c *cleaner) Stop() {
	close(c.stopCh)
	<-c.doneCh
}

func (c *cleaner) Pause()  { c.paused.Store(true) }
func (c *cleaner) Resume() { c.paused.Store(false) }

// Sweep performs one cleanup pass exactly like the archer agent: delete the
// owned Neutron port first (failures abort the pass so the row stays
// PENDING_DELETE for a retry), then remove the endpoint row only while it is
// still PENDING_DELETE (db.DeleteIfStatus semantics).
func (c *cleaner) Sweep(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		SELECT e.id, ep.port_id, ep.owned
		FROM endpoint e
		JOIN endpoint_port ep ON ep.endpoint_id = e.id
		WHERE e.status = $1`, models.EndpointStatusPENDINGDELETE)
	if err != nil {
		return err
	}
	type job struct {
		id     string
		portID string
		owned  bool
	}
	var jobs []job
	for rows.Next() {
		var j job
		if err := rows.Scan(&j.id, &j.portID, &j.owned); err != nil {
			rows.Close()
			return err
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, j := range jobs {
		if j.owned {
			if err := c.nc.DeletePort(ctx, j.portID); err != nil {
				if gophercloud.ResponseCodeIs(err, http.StatusNotFound) {
					// port already gone; fall through to row deletion
				} else {
					// Backend cleanup failed: keep the row for a later retry.
					continue
				}
			}
		}
		if _, err := c.pool.Exec(ctx,
			`DELETE FROM endpoint WHERE id = $1 AND status = $2`,
			j.id, models.EndpointStatusPENDINGDELETE); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Harness + HTTP helpers
// ---------------------------------------------------------------------------

type callResult struct {
	Status   int
	Body     map[string]any
	Payload  any
	Raw      []byte
	Duration time.Duration
	Err      error
}

type harness struct {
	t       *testing.T
	pool    *pgxpool.Pool
	stub    *neutronStub
	apiSrv  *httptest.Server
	httpCli *http.Client
	baseURL string
	cleaner *cleaner
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()

	poolCfg, err := pgxpool.ParseConfig(e2eDSN())
	require.NoError(t, err)
	// Use the pool default sizing (max(4, NumCPU)) like archer-server so the
	// load measurement includes the same connection-pool behaviour.
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`)
	require.NoError(t, err)
	migrator, err := mgx.New(migrations.Migrations)
	require.NoError(t, err)
	require.NoError(t, migrator.Migrate(ctx, pool))

	config.Global.Quota.Enabled = true
	config.Global.Quota.DefaultQuotaEndpoint = 100000
	config.Global.Quota.DefaultQuotaService = 100000
	config.Global.ApiSettings.PaginationMaxLimit = 1000
	config.Global.ApiSettings.AuthStrategy = "none"
	config.Global.Agent.AgentStaleTimeout = 5 * time.Minute

	_, err = pool.Exec(ctx, `
		INSERT INTO agents (host, availability_zone, provider, physnet, enabled, heartbeat_at)
		VALUES ($1, NULL, 'tenant', $2, true, now())
		ON CONFLICT (host) DO UPDATE SET enabled = true, heartbeat_at = now(), physnet = EXCLUDED.physnet`,
		agentHost, physnet)
	require.NoError(t, err)

	stub := newNeutronStub(t)
	nc := stub.client()

	spec, err := loads.Spec(specPath())
	require.NoError(t, err)
	api := operations.NewArcherAPI(spec)
	api.XAuthTokenAuth = func(string) (any, error) { return nil, nil }

	ctl := controller.NewController(pool, spec, nc, nil)
	api.EndpointPostEndpointHandler = endpoint.PostEndpointHandlerFunc(ctl.PostEndpointHandler)
	api.EndpointGetEndpointHandler = endpoint.GetEndpointHandlerFunc(ctl.GetEndpointHandler)
	api.EndpointGetEndpointEndpointIDHandler = endpoint.GetEndpointEndpointIDHandlerFunc(ctl.GetEndpointEndpointIDHandler)
	api.EndpointPutEndpointEndpointIDHandler = endpoint.PutEndpointEndpointIDHandlerFunc(ctl.PutEndpointEndpointIDHandler)
	api.EndpointDeleteEndpointEndpointIDHandler = endpoint.DeleteEndpointEndpointIDHandlerFunc(ctl.DeleteEndpointEndpointIDHandler)

	api.ServicePostServiceHandler = service.PostServiceHandlerFunc(ctl.PostServiceHandler)
	api.ServiceGetServiceHandler = service.GetServiceHandlerFunc(ctl.GetServiceHandler)
	api.ServicePutServiceServiceIDAcceptEndpointsHandler = service.PutServiceServiceIDAcceptEndpointsHandlerFunc(ctl.PutServiceServiceIDAcceptEndpointsHandler)
	api.ServicePutServiceServiceIDRejectEndpointsHandler = service.PutServiceServiceIDRejectEndpointsHandlerFunc(ctl.PutServiceServiceIDRejectEndpointsHandler)

	api.QuotaGetQuotasHandler = quota.GetQuotasHandlerFunc(ctl.GetQuotasHandler)
	api.QuotaGetQuotasProjectIDHandler = quota.GetQuotasProjectIDHandlerFunc(ctl.GetQuotasProjectIDHandler)
	api.QuotaPutQuotasProjectIDHandler = quota.PutQuotasProjectIDHandlerFunc(ctl.PutQuotasProjectIDHandler)

	handler := middlewares.RecoveryMiddleware(api.Serve(nil))
	apiSrv := httptest.NewServer(handler)
	t.Cleanup(apiSrv.Close)

	httpCli := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			MaxConnsPerHost:     0,
		},
	}

	cl := newCleaner(pool, nc, 25*time.Millisecond)
	cl.Start()
	t.Cleanup(cl.Stop)

	return &harness{
		t:       t,
		pool:    pool,
		stub:    stub,
		apiSrv:  apiSrv,
		httpCli: httpCli,
		baseURL: apiSrv.URL,
		cleaner: cl,
	}
}

func (h *harness) call(method, path, project string, body any) callResult {
	h.t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return callResult{Err: err}
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, h.baseURL+path, reader)
	if err != nil {
		return callResult{Err: err}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if project != "" {
		req.Header.Set("X-Project-Id", project)
	}
	start := time.Now()
	resp, err := h.httpCli.Do(req)
	dur := time.Since(start)
	if err != nil {
		return callResult{Duration: dur, Err: err}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return callResult{Status: resp.StatusCode, Duration: dur, Err: err}
	}
	res := callResult{Status: resp.StatusCode, Raw: raw, Duration: dur}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &res.Payload)
		if m, ok := res.Payload.(map[string]any); ok {
			res.Body = m
		}
	}
	return res
}

func (h *harness) mustCall(t *testing.T, method, path, project string, body any) callResult {
	t.Helper()
	res := h.call(method, path, project, body)
	require.NoError(t, res.Err, "HTTP %s %s failed", method, path)
	return res
}

func (h *harness) putQuota(t *testing.T, project string, endpointLimit, serviceLimit int64) {
	t.Helper()
	res := h.mustCall(t, http.MethodPut, "/quotas/"+project, project,
		map[string]any{"endpoint": endpointLimit, "service": serviceLimit})
	require.Equal(t, http.StatusOK, res.Status, "put quota: %s", res.Raw)
}

func (h *harness) createService(t *testing.T, project string, requireApproval bool) string {
	t.Helper()
	// Each service owns a distinct Neutron network in its project so the
	// handler's network/project ownership validation passes realistically.
	svcNetworkID := uuid.NewString()
	svcSubnet := uuid.NewString()
	h.stub.addNetwork(svcNetworkID, svcSubnet, project)

	body := map[string]any{
		"name":             "e2e-svc-" + uuid.NewString()[:8],
		"network_id":       svcNetworkID,
		"ip_addresses":     []string{"10.1.0.10"},
		"ports":            []int32{0},
		"require_approval": requireApproval,
		"visibility":       "private",
		"provider":         "tenant",
		"protocol":         "HTTP",
	}
	res := h.mustCall(t, http.MethodPost, "/service", project, body)
	require.Equal(t, http.StatusCreated, res.Status, "create service: %s", res.Raw)
	id, ok := res.Body["id"].(string)
	require.True(t, ok, "service id missing in %v", res.Body)
	return id
}

func (h *harness) createEndpoint(project, serviceID string, target map[string]any) callResult {
	body := map[string]any{
		"service_id": serviceID,
		"name":       "e2e-ep",
		"target":     target,
		"tags":       []string{"e2e"},
	}
	return h.call(http.MethodPost, "/endpoint", project, body)
}

func (h *harness) acceptEndpoints(project, serviceID string, ids []string) callResult {
	return h.call(http.MethodPut, "/service/"+serviceID+"/accept_endpoints", project,
		map[string]any{"endpoint_ids": ids})
}

func (h *harness) deleteEndpoint(project, id string) callResult {
	return h.call(http.MethodDelete, "/endpoint/"+id, project, nil)
}

func (h *harness) getEndpoint(project, id string) callResult {
	return h.call(http.MethodGet, "/endpoint/"+id, project, nil)
}

// quotaUsage returns in_use_endpoint from GET /quotas/{project}.
func (h *harness) quotaUsage(t *testing.T, project string) int64 {
	t.Helper()
	res := h.mustCall(t, http.MethodGet, "/quotas/"+project, project, nil)
	require.Equal(t, http.StatusOK, res.Status, "get quota: %s", res.Raw)
	v, _ := res.Body["in_use_endpoint"].(float64)
	return int64(v)
}

func (h *harness) dbInt(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, h.pool.QueryRow(context.Background(), query, args...).Scan(&n), query)
	return n
}

func (h *harness) dbStatus(t *testing.T, id string) string {
	t.Helper()
	var status string
	err := h.pool.QueryRow(context.Background(), `SELECT status FROM endpoint WHERE id=$1`, id).Scan(&status)
	require.NoError(t, err)
	return status
}

func (h *harness) waitEndpointGone(t *testing.T, id string, timeout time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool {
		return h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE id=$1`, id) == 0
	}, timeout, 20*time.Millisecond, "endpoint %s was not cleaned up", id)
}

func (h *harness) waitProjectCount(t *testing.T, project string, want int64, timeout time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool {
		return h.dbInt(t, `SELECT COUNT(*) FROM endpoint WHERE project_id=$1`, project) == want
	}, timeout, 20*time.Millisecond, "project %s endpoint count did not reach %d", project, want)
}

// percentile returns the nearest-rank percentile of the sample durations.
func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*p) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// barrier is a simple start barrier for concurrent request bursts.
type barrier struct {
	once sync.Once
	ch   chan struct{}
}

func newBarrier(n int) *barrier { return &barrier{ch: make(chan struct{})} }

func (b *barrier) wait()    { <-b.ch }
func (b *barrier) release() { b.once.Do(func() { close(b.ch) }) }
