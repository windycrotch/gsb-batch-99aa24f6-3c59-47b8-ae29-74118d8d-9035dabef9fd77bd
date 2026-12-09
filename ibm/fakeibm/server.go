// Package fakeibm provides a local, deterministic fake of the IBM Cloud
// HTTP endpoints used by the Steampipe IBM plugin's multi-region inventory
// path:
//
//   - IAM token endpoint (POST /identity/token)
//   - resource controller account catalog (GET /v2/resource_instances)
//   - regional VPC APIs (GET /vpc/<region>/v1/vpcs|instances, paged)
//   - regional IBM Cloud Object Storage extended listing
//     (GET /cos/<region>/?extended, S3-style XML)
//
// It needs no real credentials and no network access. Scenarios are
// constructed in-process by scripting per-route faults (rate limiting /
// transient errors), injecting latency, or installing blocking gates used to
// reproduce query cancellation. Request counters make the "fetch exactly
// once / no retry amplification" guarantees directly assertable.
package fakeibm

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// EnvFakeEndpoint is the environment variable the plugin's endpoint
// resolver honors as a single master fake base URL.
const EnvFakeEndpoint = "IBM_FAKE_ENDPOINT"

// FixedAccountID is the deterministic account id embedded in fixture CRNs.
const FixedAccountID = "00000000-1111-4aaa-bbbb-000000000001"

// DefaultRegions is the fixed 8-region matrix used by the acceptance
// scenarios (all are valid entries in the plugin's Regions list).
var DefaultRegions = []string{
	"us-south", "us-east", "eu-de", "eu-gb",
	"jp-tok", "au-syd", "ca-tor", "br-sao",
}

// FixedCreatedAt is the deterministic timestamp used by every fixture row.
const FixedCreatedAt = "2026-01-02T03:04:05Z"

// VPC is a fixed VPC fixture row.
type VPC struct {
	ID     string
	Name   string
	CRN    string
	Region string
}

// Instance is a fixed virtual-server-instance fixture row.
type Instance struct {
	ID     string
	Name   string
	CRN    string
	Region string
	Zone   string
}

// Bucket is a fixed COS bucket fixture row.
type Bucket struct {
	Name   string
	Region string
}

// ServiceInstance is a resource-controller service-instance fixture entry.
type ServiceInstance struct {
	CRN         string
	ServiceType string
	Region      string
	ID          string
}

// Fixtures is the fixed resource sample set.
type Fixtures struct {
	Regions          []string
	PerRegion        int
	VPCs             map[string][]VPC
	Instances        map[string][]Instance
	Buckets          map[string][]Bucket
	ServiceInstances []ServiceInstance
}

// NewFixtures builds the deterministic sample set: perRegion resources of
// each kind in every region, plus one cloud-object-storage service instance
// per region and two non-COS service instances that the COS matrix guard
// must skip.
func NewFixtures(regions []string, perRegion int) *Fixtures {
	regs := append([]string(nil), regions...)
	f := &Fixtures{
		Regions:   regs,
		PerRegion: perRegion,
		VPCs:      make(map[string][]VPC, len(regs)),
		Instances: make(map[string][]Instance, len(regs)),
		Buckets:   make(map[string][]Bucket, len(regs)),
	}
	for _, region := range regs {
		vpcs := make([]VPC, perRegion)
		instances := make([]Instance, perRegion)
		buckets := make([]Bucket, perRegion)
		for i := 0; i < perRegion; i++ {
			n := i + 1
			vpcID := fmt.Sprintf("vpc-%s-%03d", region, n)
			vpcs[i] = VPC{
				ID:     vpcID,
				Name:   fmt.Sprintf("vpc-%s-%03d", region, n),
				Region: region,
				CRN:    fmt.Sprintf("crn:v1:bluemix:public:is:%s:a/%s::vpc/%s", region, FixedAccountID, vpcID),
			}
			insID := fmt.Sprintf("ins-%s-%03d", region, n)
			instances[i] = Instance{
				ID:     insID,
				Name:   fmt.Sprintf("instance-%s-%03d", region, n),
				Region: region,
				Zone:   region + "-1",
				CRN:    fmt.Sprintf("crn:v1:bluemix:public:is:%s:a/%s::instance/%s", region, FixedAccountID, insID),
			}
			bucketName := fmt.Sprintf("bucket-%s-%03d", region, n)
			buckets[i] = Bucket{Name: bucketName, Region: region}
		}
		f.VPCs[region] = vpcs
		f.Instances[region] = instances
		f.Buckets[region] = buckets

		f.ServiceInstances = append(f.ServiceInstances, ServiceInstance{
			CRN:         fmt.Sprintf("crn:v1:bluemix:public:cloud-object-storage:%s:a/%s:cos-%s-guid::", region, FixedAccountID, region),
			ServiceType: "cloud-object-storage",
			Region:      region,
			ID:          fmt.Sprintf("cos-%s-guid", region),
		})
	}
	// Non-COS account-level instances must be present in the catalog but
	// skipped by the ibm_cos_bucket matrix list guard.
	f.ServiceInstances = append(f.ServiceInstances,
		ServiceInstance{
			CRN:         "crn:v1:bluemix:public:is:us-south:a/" + FixedAccountID + ":is-guid::",
			ServiceType: "is", Region: "us-south", ID: "is-guid",
		},
		ServiceInstance{
			CRN:         "crn:v1:bluemix:public:kms:us-south:a/" + FixedAccountID + ":kms-guid::",
			ServiceType: "kms", Region: "us-south", ID: "kms-guid",
		},
	)
	return f
}

// Fault is one scripted HTTP failure consumed by a route in order.
type Fault struct {
	Status     int
	Delay      time.Duration
	RetryAfter string
	Body       string
}

// Script is an ordered sequence of faults for one route key. After all
// faults are consumed the route serves its normal fixture response.
type Script struct {
	mu       sync.Mutex
	faults   []Fault
	consumed int
}

// NewScript creates a script from faults.
func NewScript(faults ...Fault) *Script {
	return &Script{faults: append([]Fault(nil), faults...)}
}

func (s *Script) next() *Fault {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.consumed >= len(s.faults) {
		return nil
	}
	f := s.faults[s.consumed]
	s.consumed++
	return &f
}

// Consumed reports how many faults have been served.
func (s *Script) Consumed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.consumed
}

// Hold is a blocking gate used to keep a request in flight until a test
// cancels its context or releases the gate.
type Hold struct {
	entered chan struct{}
	release chan struct{}
	enter   sync.Once
	rel     sync.Once
}

// NewHold creates a gate.
func NewHold() *Hold {
	return &Hold{entered: make(chan struct{}, 64), release: make(chan struct{})}
}

// Entered returns a channel closed when the first request hits the gate.
func (h *Hold) Entered() <-chan struct{} { return h.entered }

func (h *Hold) signal() {
	h.enter.Do(func() { close(h.entered) })
}

// Release unblocks all held requests.
func (h *Hold) Release() {
	h.rel.Do(func() { close(h.release) })
}

// Server is the fake IBM Cloud endpoint.
type Server struct {
	*httptest.Server
	Fixtures *Fixtures

	mu        sync.Mutex
	latency   time.Duration
	scripts   map[string]*Script
	holds     map[string]*Hold
	counters  map[string]*atomic.Int64
	total     atomic.Int64
	iamTokens atomic.Int64
}

// NewServer starts a fake server serving the given fixtures. The caller must
// call Close (typically via t.Cleanup).
func NewServer(fixtures *Fixtures) *Server {
	s := &Server{
		Fixtures: fixtures,
		scripts:  make(map[string]*Script),
		holds:    make(map[string]*Hold),
		counters: make(map[string]*atomic.Int64),
	}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

// SetLatency adds a fixed delay to every non-faulted request (simulates
// regional network latency in performance measurements).
func (s *Server) SetLatency(d time.Duration) {
	s.mu.Lock()
	s.latency = d
	s.mu.Unlock()
}

// Script installs (or replaces) the fault script for a route key such as
// "vpcs:eu-de".
func (s *Server) Script(key string, script *Script) {
	s.mu.Lock()
	s.scripts[key] = script
	s.mu.Unlock()
}

// HoldKey installs (or returns the existing) blocking gate for key.
func (s *Server) HoldKey(key string) *Hold {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.holds[key]; ok {
		return h
	}
	h := NewHold()
	s.holds[key] = h
	return h
}

// Count returns the number of requests served for route key.
func (s *Server) Count(key string) int64 {
	s.mu.Lock()
	c := s.counters[key]
	s.mu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

// TotalCount returns the total number of requests across all routes.
func (s *Server) TotalCount() int64 { return s.total.Load() }

// IAMTokenCount returns the number of IAM token requests served.
func (s *Server) IAMTokenCount() int64 { return s.iamTokens.Load() }

// CountsSnapshot returns a copy of all per-route counters.
func (s *Server) CountsSnapshot() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64, len(s.counters))
	for k, c := range s.counters {
		out[k] = c.Load()
	}
	return out
}

// ResetCounters zeroes all counters. Scripts and holds are untouched.
func (s *Server) ResetCounters() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.counters {
		c.Store(0)
	}
	s.total.Store(0)
	s.iamTokens.Store(0)
}

func (s *Server) counterFor(key string) *atomic.Int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.counters[key]
	if !ok {
		c = &atomic.Int64{}
		s.counters[key] = c
	}
	return c
}

func (s *Server) scriptFor(key string) *Script {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scripts[key]
}

func (s *Server) holdFor(key string) *Hold {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holds[key]
}

func (s *Server) latencyValue() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latency
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	s.total.Add(1)
	key, handler := s.route(r)
	s.counterFor(key).Add(1)

	// Scripted faults take precedence over normal responses and holds.
	if script := s.scriptFor(key); script != nil {
		if fault := script.next(); fault != nil {
			if fault.Delay > 0 {
				sleepContext(r.Context(), fault.Delay)
			}
			if fault.RetryAfter != "" {
				w.Header().Set("Retry-After", fault.RetryAfter)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(fault.Status)
			body := fault.Body
			if body == "" {
				body = faultErrorBody(fault.Status)
			}
			_, _ = io.WriteString(w, body)
			return
		}
	}

	// Blocking gate for cancellation scenarios.
	if hold := s.holdFor(key); hold != nil {
		hold.signal()
		select {
		case <-hold.release:
		case <-r.Context().Done():
			return
		}
	}

	if d := s.latencyValue(); d > 0 {
		sleepContext(r.Context(), d)
	}

	handler(w, r)
}

// route classifies the request and returns its counter key and handler.
func (s *Server) route(r *http.Request) (string, http.HandlerFunc) {
	path := r.URL.Path
	switch {
	case r.Method == http.MethodPost && path == "/identity/token":
		return "iam_token", s.handleIAMToken
	case r.Method == http.MethodGet && path == "/v2/resource_instances":
		return "resource_instances", s.handleResourceInstances
	case strings.HasPrefix(path, "/vpc/"):
		parts := strings.Split(strings.TrimPrefix(path, "/vpc/"), "/")
		region := ""
		if len(parts) > 0 {
			region = parts[0]
		}
		if len(parts) >= 3 && parts[1] == "v1" {
			switch parts[2] {
			case "vpcs":
				return "vpcs:" + region, s.handleVPCList(region)
			case "instances":
				return "instances:" + region, s.handleInstanceList(region)
			}
		}
		return "unknown_vpc:" + path, s.handleNotFound
	case strings.HasPrefix(path, "/cos/"):
		rest := strings.TrimPrefix(path, "/cos/")
		region := strings.SplitN(rest, "/", 2)[0]
		return "cos:" + region, s.handleCOSList(region)
	default:
		return "unknown:" + path, s.handleNotFound
	}
}

func (s *Server) handleNotFound(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = io.WriteString(w, `{"errors":[{"code":"not_found","message":"fake endpoint: route not found"}]}`)
}

func (s *Server) handleIAMToken(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	s.iamTokens.Add(1)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":  "fake-iam-access-token",
		"refresh_token": "fake-iam-refresh-token",
		"token_type":    "Bearer",
		"expires_in":    3600,
		"expiration":    time.Now().Add(time.Hour).Unix(),
	})
}

// ---- resource controller (account catalog) ----

type rcResource struct {
	ID   string `json:"id"`
	CRN  string `json:"crn"`
	Name string `json:"name"`
	GUID string `json:"guid"`
}

type rcList struct {
	NextURL   string       `json:"next_url"`
	Resources []rcResource `json:"resources"`
	RowsCount int          `json:"rows_count"`
}

func (s *Server) handleResourceInstances(w http.ResponseWriter, _ *http.Request) {
	resources := make([]rcResource, 0, len(s.Fixtures.ServiceInstances))
	for _, si := range s.Fixtures.ServiceInstances {
		resources = append(resources, rcResource{
			ID:   si.ID,
			CRN:  si.CRN,
			Name: si.ID,
			GUID: si.ID,
		})
	}
	writeJSON(w, http.StatusOK, rcList{Resources: resources, RowsCount: len(resources)})
}

// ---- VPC API ----

type vpcJSON struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	CRN       string `json:"crn"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
	Href      string `json:"href"`
}

type collectionNext struct {
	Href string `json:"href"`
}

type vpcCollectionJSON struct {
	First      collectionNext  `json:"first"`
	Limit      int64           `json:"limit"`
	Next       *collectionNext `json:"next,omitempty"`
	TotalCount int             `json:"total_count"`
	Vpcs       []vpcJSON       `json:"vpcs"`
}

func (s *Server) handleVPCList(region string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		all := s.Fixtures.VPCs[region]
		start, end, limit := pageBounds(r, len(all))
		page := all[start:end]
		items := make([]vpcJSON, 0, len(page))
		for _, v := range page {
			items = append(items, vpcJSON{
				ID: v.ID, Name: v.Name, CRN: v.CRN, Status: "available",
				CreatedAt: FixedCreatedAt,
				Href:      fmt.Sprintf("%s/vpc/%s/v1/vpcs/%s", s.URL, region, v.ID),
			})
		}
		resp := vpcCollectionJSON{
			First:      collectionNext{Href: fmt.Sprintf("%s/vpc/%s/v1/vpcs?start=0&limit=%d", s.URL, region, limit)},
			Limit:      limit,
			TotalCount: len(all),
			Vpcs:       items,
		}
		if end < len(all) {
			resp.Next = &collectionNext{Href: fmt.Sprintf("%s/vpc/%s/v1/vpcs?start=%d&limit=%d", s.URL, region, end, limit)}
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

type zoneJSON struct {
	Name string `json:"name"`
}

type vpcRefJSON struct {
	ID  string `json:"id"`
	CRN string `json:"crn"`
}

type instanceJSON struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	CRN       string     `json:"crn"`
	Status    string     `json:"status"`
	CreatedAt string     `json:"created_at"`
	Href      string     `json:"href"`
	Zone      zoneJSON   `json:"zone"`
	VPC       vpcRefJSON `json:"vpc"`
}

type instanceCollectionJSON struct {
	First      collectionNext  `json:"first"`
	Limit      int64           `json:"limit"`
	Next       *collectionNext `json:"next,omitempty"`
	TotalCount int             `json:"total_count"`
	Instances  []instanceJSON  `json:"instances"`
}

func (s *Server) handleInstanceList(region string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		all := s.Fixtures.Instances[region]
		start, end, limit := pageBounds(r, len(all))
		page := all[start:end]
		items := make([]instanceJSON, 0, len(page))
		for _, in := range page {
			items = append(items, instanceJSON{
				ID: in.ID, Name: in.Name, CRN: in.CRN, Status: "running",
				CreatedAt: FixedCreatedAt,
				Href:      fmt.Sprintf("%s/vpc/%s/v1/instances/%s", s.URL, region, in.ID),
				Zone:      zoneJSON{Name: in.Zone},
				VPC: vpcRefJSON{
					ID:  fmt.Sprintf("vpc-%s-001", region),
					CRN: fmt.Sprintf("crn:v1:bluemix:public:is:%s:a/%s::vpc/vpc-%s-001", region, FixedAccountID, region),
				},
			})
		}
		resp := instanceCollectionJSON{
			First:      collectionNext{Href: fmt.Sprintf("%s/vpc/%s/v1/instances?start=0&limit=%d", s.URL, region, limit)},
			Limit:      limit,
			TotalCount: len(all),
			Instances:  items,
		}
		if end < len(all) {
			resp.Next = &collectionNext{Href: fmt.Sprintf("%s/vpc/%s/v1/instances?start=%d&limit=%d", s.URL, region, end, limit)}
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

// ---- COS (S3-compatible XML) ----

type xmlBucket struct {
	Name               string `xml:"Name"`
	CreationDate       string `xml:"CreationDate"`
	LocationConstraint string `xml:"LocationConstraint"`
}

type xmlBucketsWrapper struct {
	Bucket []xmlBucket `xml:"Bucket"`
}

type listAllMyBucketsResult struct {
	XMLName xml.Name          `xml:"ListAllMyBucketsResult"`
	Buckets xmlBucketsWrapper `xml:"Buckets"`
}

func (s *Server) handleCOSList(region string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		buckets := s.Fixtures.Buckets[region]
		result := listAllMyBucketsResult{Buckets: xmlBucketsWrapper{Bucket: make([]xmlBucket, 0, len(buckets))}}
		for _, b := range buckets {
			result.Buckets.Bucket = append(result.Buckets.Bucket, xmlBucket{
				Name:               b.Name,
				CreationDate:       "2026-01-02T03:04:05.000Z",
				LocationConstraint: b.Region,
			})
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>`))
		enc := xml.NewEncoder(w)
		enc.Indent("", "  ")
		_ = enc.Encode(result)
	}
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func faultErrorBody(status int) string {
	msg := http.StatusText(status)
	if msg == "" {
		msg = "error"
	}
	b, _ := json.Marshal(map[string]any{
		"errors": []map[string]string{{"code": "api_error", "message": msg}},
	})
	return string(b)
}

// pageBounds applies the SDK's limit/start query parameters and returns the
// [start,end) slice bounds for a fixture collection of total items. start is
// the numeric offset emitted in our next-page href.
func pageBounds(r *http.Request, total int) (start, end int, limit int64) {
	limit = 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			limit = n
		}
	}
	start = offsetFromStart(r)
	if start > total {
		start = total
	}
	end = start + int(limit)
	if end > total {
		end = total
	}
	return start, end, limit
}

func offsetFromStart(r *http.Request) int {
	v := r.URL.Query().Get("start")
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func sleepContext(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
