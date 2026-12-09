package ibm

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/vpc-go-sdk/vpcv1"
	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/anywhere"
	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"

	"github.com/turbot/steampipe-plugin-ibm/ibm/fakeibm"
	"github.com/turbot/steampipe-plugin-ibm/ibm/inventory"
)

// ---------------------------------------------------------------------------
// In-process production-entry harness.
//
// It boots the REAL plugin via plugin.Server (the same PluginFunc and table
// map as main.go), registers a connection whose HCL config selects the fixed
// 8-region matrix, points every IBM endpoint at the local fakeibm server via
// IBM_FAKE_ENDPOINT, and executes queries through the SDK's in-process
// LocalPluginStream / CallExecuteAsync path. No real credentials or network
// access to IBM are involved.
// ---------------------------------------------------------------------------

type acceptanceHarness struct {
	t         testing.TB
	srv       *fakeibm.Server
	pluginSrv *grpc.PluginServer
	connName  string
	callSeq   atomic.Uint64
}

func newAcceptanceHarness(tb testing.TB, regions []string, perRegion int) *acceptanceHarness {
	tb.Helper()

	fixtures := fakeibm.NewFixtures(regions, perRegion)
	srv := fakeibm.NewServer(fixtures)
	tb.Cleanup(srv.Close)

	// Route the whole chain (VPC per-region paths, resource controller, IAM,
	// COS per-region paths) at the local fake. Aggressive but deterministic
	// retry backoff keeps the scenario tests fast.
	tb.Setenv(fakeibm.EnvFakeEndpoint, srv.URL)
	tb.Setenv("IBMCLOUD_API_KEY", "fake-api-key")
	tb.Setenv("IBM_RETRY_BASE_DELAY_MS", "1")
	tb.Setenv("IBM_RETRY_MAX_DELAY_MS", "50")
	tb.Setenv("IBM_RETRY_JITTER", "0")
	tb.Setenv("IBM_RETRY_MAX_ATTEMPTS", "4")

	ps := plugin.Server(&plugin.ServeOpts{PluginFunc: Plugin})

	cfg := connectionConfigHCL(regions)
	resp, err := ps.SetConnectionConfig(&proto.SetConnectionConfigRequest{
		ConnectionName:   "acceptance",
		ConnectionConfig: cfg,
	})
	if err != nil {
		tb.Fatalf("register connection config: %v", err)
	}
	if resp != nil && len(resp.FailedConnections) > 0 {
		tb.Fatalf("connection config rejected: %v", resp.FailedConnections)
	}

	return &acceptanceHarness{
		t:         tb,
		srv:       srv,
		pluginSrv: ps,
		connName:  "acceptance",
	}
}

func connectionConfigHCL(regions []string) string {
	quoted := make([]string, len(regions))
	for i, r := range regions {
		quoted[i] = fmt.Sprintf("%q", r)
	}
	return fmt.Sprintf("api_key = \"fake-api-key\"\nregions = [%s]\n", strings.Join(quoted, ", "))
}

// execute runs one query through the real plugin entry and collects every
// returned row. The context controls cancellation.
func (h *acceptanceHarness) execute(ctx context.Context, table string, columns []string, quals map[string]*proto.Quals) ([]*proto.Row, error) {
	stream := anywhere.NewLocalPluginStream(ctx)
	req := &proto.ExecuteRequest{
		Table:        table,
		Connection:   h.connName,
		CallId:       fmt.Sprintf("acceptance-%d", h.callSeq.Add(1)),
		QueryContext: &proto.QueryContext{Columns: columns, Quals: quals},
		ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{
			h.connName: {CacheEnabled: false},
		},
	}
	h.pluginSrv.CallExecuteAsync(req, stream)

	var rows []*proto.Row
	for {
		resp, err := stream.Recv()
		if err != nil {
			return rows, err
		}
		if resp == nil {
			return rows, nil
		}
		if resp.Row != nil {
			rows = append(rows, resp.Row)
		}
	}
}

func rowString(row *proto.Row, column string) string {
	if row == nil || row.Columns == nil {
		return ""
	}
	c := row.Columns[column]
	if c == nil {
		return ""
	}
	return c.GetStringValue()
}

func regionQual(region string) map[string]*proto.Quals {
	return map[string]*proto.Quals{
		"region": {Quals: []*proto.Qual{{
			FieldName: "region",
			Operator:  &proto.Qual_StringValue{StringValue: "="},
			Value:     proto.NewQualValue(region),
		}}},
	}
}

// assertRegionDistribution verifies the A1 invariant: exactly perRegion rows
// per region, no unknown/empty region, no duplicate id column within a region.
func assertRegionDistribution(t *testing.T, rows []*proto.Row, idColumn string, regions []string, perRegion int) map[string]int {
	t.Helper()
	counts := make(map[string]int, len(regions))
	seen := make(map[string]map[string]struct{}, len(regions))
	for _, row := range rows {
		region := rowString(row, "region")
		id := rowString(row, idColumn)
		if !slices.Contains(regions, region) {
			t.Errorf("row %s=%q carries unexpected region %q (cross-region mixing)", idColumn, id, region)
			continue
		}
		counts[region]++
		if seen[region] == nil {
			seen[region] = make(map[string]struct{})
		}
		if id == "" {
			t.Errorf("row in region %q has empty %s", region, idColumn)
			continue
		}
		if _, dup := seen[region][id]; dup {
			t.Errorf("duplicate %s %q within region %q", idColumn, id, region)
		}
		seen[region][id] = struct{}{}
	}
	for _, region := range regions {
		if counts[region] != perRegion {
			t.Errorf("region %q: %d rows, want %d (missing regional segment or duplication)", region, counts[region], perRegion)
		}
	}
	if want := len(regions) * perRegion; len(rows) != want {
		t.Errorf("total rows = %d, want %d", len(rows), want)
	}
	return counts
}

func waitForRouteCount(t *testing.T, srv *fakeibm.Server, key string, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := srv.Count(key); got >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.Count(key); got != want {
		t.Errorf("route %s count = %d, want %d (settled)", key, got, want)
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// ---------------------------------------------------------------------------
// A1 + A2 + A3 + A8: the headline multi-region acceptance scenario.
//
// Probe: go test ./ibm/... -run TestMultiRegion -count=5
// ---------------------------------------------------------------------------

func TestMultiRegion(t *testing.T) {
	regions := fakeibm.DefaultRegions
	const perRegion = 200
	h := newAcceptanceHarness(t, regions, perRegion)
	ctx := context.Background()

	// --- VPCs: 8 regions x 200 through the production table entry -------
	vpcRows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "name", "region"}, nil)
	if err != nil {
		t.Fatalf("ibm_is_vpc multi-region query failed: %v", err)
	}
	assertRegionDistribution(t, vpcRows, "id", regions, perRegion)
	vpcIDs := make(map[string]struct{}, len(vpcRows))
	for _, row := range vpcRows {
		region := rowString(row, "region")
		id := rowString(row, "id")
		vpcIDs[id] = struct{}{}
		// The fixture encodes the owning region in the id; the region
		// column must match it exactly (no cross-region row mixing).
		if wantPrefix := "vpc-" + region + "-"; !strings.HasPrefix(id, wantPrefix) {
			t.Errorf("VPC id %q is attributed to region %q but does not belong to it", id, region)
		}
	}
	// 200 rows with page size 100 => exactly 2 paged requests per region.
	for _, region := range regions {
		if got := h.srv.Count("vpcs:" + region); got != 2 {
			t.Errorf("vpcs:%s requests = %d, want 2 (paged, no fan-out amplification)", region, got)
		}
	}

	// --- Instances: same matrix/connection machinery ----------------------
	insRows, err := h.execute(ctx, "ibm_is_instance", []string{"id", "name", "region"}, nil)
	if err != nil {
		t.Fatalf("ibm_is_instance multi-region query failed: %v", err)
	}
	assertRegionDistribution(t, insRows, "id", regions, perRegion)
	for _, row := range insRows {
		region := rowString(row, "region")
		id := rowString(row, "id")
		if wantPrefix := "ins-" + region + "-"; !strings.HasPrefix(id, wantPrefix) {
			t.Errorf("instance id %q is attributed to region %q but does not belong to it", id, region)
		}
	}
	for _, region := range regions {
		if got := h.srv.Count("instances:" + region); got != 2 {
			t.Errorf("instances:%s requests = %d, want 2", region, got)
		}
	}

	// --- COS buckets via the service-instance matrix (A2 + H1 fix) -------
	bucketRows, err := h.execute(ctx, "ibm_cos_bucket", []string{"name", "region"}, nil)
	if err != nil {
		t.Fatalf("ibm_cos_bucket multi-region query failed: %v", err)
	}
	assertRegionDistribution(t, bucketRows, "name", regions, perRegion)
	for _, row := range bucketRows {
		region := rowString(row, "region")
		name := rowString(row, "name")
		if wantPrefix := "bucket-" + region + "-"; !strings.HasPrefix(name, wantPrefix) {
			t.Errorf("bucket %q is attributed to region %q but LocationConstraint says otherwise", name, region)
		}
	}
	// A2: the account-level service-instance catalog backs the COS matrix and
	// must be pulled exactly once for this query lifecycle (8 COS instances +
	// 2 non-COS instances are all returned by the fake catalog).
	if got := h.srv.Count("resource_instances"); got != 1 {
		t.Errorf("account service-instance catalog calls = %d, want exactly 1 per query lifecycle", got)
	}

	// --- A8: multi-region result set == union of per-region queries -------
	unionIDs := make(map[string]struct{}, len(vpcRows))
	for _, region := range regions {
		rows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, regionQual(region))
		if err != nil {
			t.Fatalf("per-region ibm_is_vpc query for %s failed: %v", region, err)
		}
		if len(rows) != perRegion {
			t.Fatalf("per-region %s returned %d rows, want %d", region, len(rows), perRegion)
		}
		for _, row := range rows {
			unionIDs[rowString(row, "id")] = struct{}{}
		}
	}
	if len(unionIDs) != len(vpcIDs) {
		t.Fatalf("A8 set equality: multi-region has %d ids, union of 8 single-region queries has %d", len(vpcIDs), len(unionIDs))
	}
	for id := range vpcIDs {
		if _, ok := unionIDs[id]; !ok {
			t.Errorf("A8: VPC %s present in multi-region result but missing from per-region union", id)
		}
	}
}

// ---------------------------------------------------------------------------
// A2 direct lifecycle check: the matrix builder is idempotent within one
// QueryData/ConnectionCache lifecycle and the catalog HTTP API is hit once.
// ---------------------------------------------------------------------------

func TestServiceInstanceCatalogOnce(t *testing.T) {
	srv := fakeibm.NewServer(fakeibm.NewFixtures(fakeibm.DefaultRegions, 200))
	t.Cleanup(srv.Close)
	t.Setenv(fakeibm.EnvFakeEndpoint, srv.URL)
	t.Setenv("IBMCLOUD_API_KEY", "fake-api-key")

	cc, err := connection.NewConnectionCache("catalog-once", 1024)
	if err != nil {
		t.Fatalf("create connection cache: %v", err)
	}
	d := &plugin.QueryData{ConnectionCache: cc}
	ctx := context.WithValue(context.Background(), context_key.Logger, hclog.NewNullLogger())

	m1 := BuildServiceInstanceList(ctx, d)
	m2 := BuildServiceInstanceList(ctx, d)

	if len(m1) != 10 {
		t.Fatalf("service instance matrix len = %d, want 10 (8 COS + is + kms)", len(m1))
	}
	if got := srv.Count("resource_instances"); got != 1 {
		t.Fatalf("resource_instances HTTP calls = %d, want exactly 1", got)
	}
	if !reflect.DeepEqual(m1, m2) {
		t.Fatal("matrix changed between repeated accesses within the same lifecycle")
	}

	// The raw CRN catalog accessor shares the cached catalog.
	crns, err := listAllServiceInstances(ctx, d)
	if err != nil {
		t.Fatalf("listAllServiceInstances: %v", err)
	}
	if len(crns) != 10 {
		t.Fatalf("catalog CRNs = %d, want 10", len(crns))
	}
	if got := srv.Count("resource_instances"); got != 1 {
		t.Fatalf("resource_instances HTTP calls after shared access = %d, want still 1", got)
	}

	cosRegions := map[string]bool{}
	for _, item := range m1 {
		if item["service_type"] == "cloud-object-storage" {
			cosRegions[item["region"].(string)] = true
		}
	}
	if len(cosRegions) != len(fakeibm.DefaultRegions) {
		t.Fatalf("COS matrix regions = %d, want %d", len(cosRegions), len(fakeibm.DefaultRegions))
	}
}

// ---------------------------------------------------------------------------
// A6 + A7: rate limiting. A transient 429 sequence converges after retry; a
// persistent 429 exhausts the budget and fails the region explicitly while
// other regions are never re-pulled.
// ---------------------------------------------------------------------------

func TestRegionRateLimitRetry(t *testing.T) {
	regions := fakeibm.DefaultRegions

	t.Run("transient_429_then_success_converges", func(t *testing.T) {
		h := newAcceptanceHarness(t, regions, 200)
		// eu-de's first VPC page gets two 429s; the third attempt succeeds and
		// the second page is served normally.
		h.srv.Script("vpcs:eu-de", fakeibm.NewScript(
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
		))

		rows, err := h.execute(context.Background(), "ibm_is_vpc", []string{"id", "region"}, nil)
		if err != nil {
			t.Fatalf("query should converge after regional retries, got error: %v", err)
		}
		assertRegionDistribution(t, rows, "id", regions, 200)

		// 2 fault attempts + successful first page + second page = 4 hits.
		waitForRouteCount(t, h.srv, "vpcs:eu-de", 4, 5*time.Second)
		if got := h.srv.Count("vpcs:eu-de"); got != 4 {
			t.Errorf("vpcs:eu-de hits = %d, want 4 (2 retried faults + 2 pages)", got)
		}
		// Every other region was fetched exactly twice (two pages) and was not
		// touched by eu-de's retries.
		for _, region := range regions {
			if region == "eu-de" {
				continue
			}
			waitForRouteCount(t, h.srv, "vpcs:"+region, 2, 5*time.Second)
			if got := h.srv.Count("vpcs:" + region); got != 2 {
				t.Errorf("vpcs:%s hits = %d, want 2 (retry amplification into other regions)", region, got)
			}
		}
	})

	t.Run("persistent_429_exhausts_and_fails_explicitly", func(t *testing.T) {
		h := newAcceptanceHarness(t, regions, 200)
		t.Setenv("IBM_RETRY_MAX_ATTEMPTS", "3")
		// More faults than attempts: every eu-de attempt is rate limited.
		h.srv.Script("vpcs:eu-de", fakeibm.NewScript(
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
			fakeibm.Fault{Status: 429, RetryAfter: "0"},
		))

		rows, err := h.execute(context.Background(), "ibm_is_vpc", []string{"id", "region"}, nil)
		if err == nil {
			t.Fatalf("expected explicit failure after retry exhaustion, but query succeeded with %d rows", len(rows))
		}
		if !strings.Contains(err.Error(), "eu-de") {
			t.Fatalf("error %v does not name the failing region eu-de", err)
		}
		if !strings.Contains(err.Error(), "retry attempts exhausted") && !strings.Contains(err.Error(), "429") {
			t.Fatalf("error %v does not indicate retry exhaustion / rate limit", err)
		}

		// The failed region must not silently contribute an empty segment: no
		// eu-de rows may have been streamed (its first page never succeeded).
		for _, row := range rows {
			if rowString(row, "region") == "eu-de" {
				t.Fatalf("eu-de rows were streamed despite exhausted retries: %s", rowString(row, "id"))
			}
		}

		// eu-de was attempted exactly MaxAttempts times on its first page; no
		// second page and no whole-query re-run.
		waitForRouteCount(t, h.srv, "vpcs:eu-de", 3, 5*time.Second)
		if got := h.srv.Count("vpcs:eu-de"); got != 3 {
			t.Errorf("vpcs:eu-de hits = %d, want exactly 3 attempts (retry boundary)", got)
		}
		// Other regions complete their normal two pages; eu-de's failure must
		// not cause any duplicate pulls for them.
		for _, region := range regions {
			if region == "eu-de" {
				continue
			}
			waitForRouteCount(t, h.srv, "vpcs:"+region, 2, 5*time.Second)
			if got := h.srv.Count("vpcs:" + region); got != 2 {
				t.Errorf("vpcs:%s hits = %d, want 2 (no amplification)", region, got)
			}
		}
	})
}

// ---------------------------------------------------------------------------
// A5: cancellation during an in-flight regional fetch must not poison the
// shared connection cache; the next query on the same plugin/connection
// reuses the established clients and returns the complete consistent set.
// Also covers the typed-cache mismatch recovery (no type-assertion panic).
//
// Probe: go test ./ibm/... -run TestCancelDuringConnect -count=10 -race
// ---------------------------------------------------------------------------

func TestCancelDuringConnect(t *testing.T) {
	regions := fakeibm.DefaultRegions
	h := newAcceptanceHarness(t, regions, 200)

	// Hold eu-de's first VPC request open so the query is cancelled while a
	// regional call is in flight.
	hold := h.srv.HoldKey("vpcs:eu-de")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type execResult struct {
		rows []*proto.Row
		err  error
	}
	done := make(chan execResult, 1)
	go func() {
		rows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, nil)
		done <- execResult{rows: rows, err: err}
	}()

	select {
	case <-hold.Entered():
	case <-time.After(15 * time.Second):
		t.Fatal("fake eu-de route was never entered; cancellation scenario not constructed")
	}

	// Give the other concurrent region scans a brief head start, then cancel.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case res := <-done:
		if res.err == nil {
			t.Fatalf("cancelled query returned nil error with %d rows; expected cancellation", len(res.rows))
		}
		if !isCancellationError(res.err) {
			t.Fatalf("expected a cancellation error, got: %v", res.err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("query did not terminate after context cancellation")
	}

	// Release the gate so the follow-up query can reach eu-de. The cached
	// clients (stored only after successful construction) remain reusable.
	hold.Release()

	// The immediately following query on the SAME plugin server and
	// connection cache must succeed fully: no error, no type-assertion panic,
	// all 8 regions x 200 rows with correct attribution.
	rows, err := h.execute(context.Background(), "ibm_is_vpc", []string{"id", "region"}, nil)
	if err != nil {
		t.Fatalf("query after cancellation failed (connection cache poisoned?): %v", err)
	}
	assertRegionDistribution(t, rows, "id", regions, 200)
}

func isCancellationError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "context canceled") || strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "operation was canceled") || strings.Contains(msg, "canceled")
}

// TestClientCacheTypeMismatchRecovery proves the production service factory
// treats a wrong-typed cache entry as a discard-and-rebuild instead of
// panicking on an unchecked type assertion.
func TestClientCacheTypeMismatchRecovery(t *testing.T) {
	srv := fakeibm.NewServer(fakeibm.NewFixtures(fakeibm.DefaultRegions, 200))
	t.Cleanup(srv.Close)
	t.Setenv(fakeibm.EnvFakeEndpoint, srv.URL)
	t.Setenv("IBMCLOUD_API_KEY", "fake-api-key")

	cc, err := connection.NewConnectionCache("mismatch", 1024)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), context_key.Logger, hclog.NewNullLogger())
	d := &plugin.QueryData{ConnectionCache: cc}

	region := "eu-de"
	key := "vpc:" + inventory.VPCEndpoint(region)
	// Poison the cache with a value of an unrelated concrete type.
	if err := cc.Set(ctx, key, "this-is-not-a-vpc-client"); err != nil {
		t.Fatal(err)
	}

	// vpcService must not panic; it logs the mismatch, deletes the entry and
	// builds a real client pointed at the fake.
	conn, err := vpcService(ctx, d, region)
	if err != nil {
		t.Fatalf("vpcService after poisoned cache entry: %v", err)
	}
	if conn == nil {
		t.Fatal("nil client returned")
	}

	// The rebuilt client must actually serve the fixed regional sample through
	// the production SDK call + typed pagination token helper.
	limit := int64(100)
	opts := &vpcv1.ListVpcsOptions{Limit: &limit}
	pageStart := ""
	total := 0
	for {
		if pageStart != "" {
			opts.Start = &pageStart
		}
		col, _, callErr := conn.ListVpcsWithContext(ctx, opts)
		if callErr != nil {
			t.Fatalf("list via recovered client: %v", callErr)
		}
		total += len(col.Vpcs)
		pageStart = inventory.NextStart(col.Next)
		if pageStart == "" {
			break
		}
	}
	if total != 200 {
		t.Fatalf("recovered client listed %d VPCs, want 200", total)
	}

	// A second vpcService call must return the correctly typed cached client.
	conn2, err := vpcService(ctx, d, region)
	if err != nil {
		t.Fatal(err)
	}
	if conn2 != conn {
		t.Fatal("second vpcService call did not reuse the rebuilt typed client")
	}
}

// ---------------------------------------------------------------------------
// A3 + A4: explicit P95 SLO measurement at 8x200 scale and warm repeat
// queries on the same account/connection.
// ---------------------------------------------------------------------------

func TestPerformanceSLO(t *testing.T) {
	regions := fakeibm.DefaultRegions
	h := newAcceptanceHarness(t, regions, 200)
	// The fake is local; no artificial latency so measurements reflect the
	// plugin orchestration, serialization and concurrency.
	h.srv.SetLatency(0)
	ctx := context.Background()

	const runs = 25
	durations := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		start := time.Now()
		rows, err := h.execute(ctx, "ibm_is_vpc", []string{"id", "region"}, nil)
		d := time.Since(start)
		durations = append(durations, d)
		if err != nil {
			t.Fatalf("run %d query failed: %v", i, err)
		}
		if len(rows) != 1600 {
			t.Fatalf("run %d returned %d rows, want 1600", i, len(rows))
		}
	}

	all := append([]time.Duration(nil), durations...)
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	p95All := percentile(all, 0.95)
	t.Logf("multi-region 8x200 over %d runs: min=%v p50=%v p95=%v max=%v",
		runs, all[0], percentile(all, 0.50), p95All, all[len(all)-1])
	if p95All > 3*time.Second {
		t.Errorf("A3 end-to-end P95 = %v, budget 3s", p95All)
	}

	// Warm repeats reuse the connection cache, region matrix and clients.
	warm := append([]time.Duration(nil), durations[1:]...)
	sort.Slice(warm, func(i, j int) bool { return warm[i] < warm[j] })
	p95Warm := percentile(warm, 0.95)
	warmLimit := 800 * time.Millisecond
	if raceDetector {
		// Race-instrumented builds distort wall time; the strict budget is
		// enforced in non-race runs and via BenchmarkMultiRegion.
		warmLimit = 3 * time.Second
	}
	t.Logf("same-account warm repeat over %d runs: p50=%v p95=%v (limit %v, race=%v)",
		len(warm), percentile(warm, 0.50), p95Warm, warmLimit, raceDetector)
	if p95Warm > warmLimit {
		t.Errorf("A4 repeat-query P95 = %v, budget %v", p95Warm, warmLimit)
	}
}
