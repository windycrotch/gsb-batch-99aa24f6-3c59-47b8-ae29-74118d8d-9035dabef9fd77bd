package pipeline_test

// Settlement probe suite.
//
// These tests drive the REAL settlement chain — pipeline.Execute with a
// "settlement" step whose body runs db.select + http.request against a real
// loopback httptest payment gateway and whose commit runs db.update/db.insert
// inside one SQLite transaction together with the durable ledger — so the
// documented probes exercise the same guarantees the HTTP entry exposes:
//
//	go test ./internal/pipeline/... -run TestSettlement -count=5
//	go test ./internal/pipeline/... -run TestSettlementConcurrent -race -count=3
//	go test ./internal/pipeline/... -run TestSettlementBudget -count=3
//	go test ./internal/pipeline/... -run TestSettlementCancel -count=5

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/attisvalentin/supacraft/internal/pipeline"
	"github.com/attisvalentin/supacraft/internal/tenant"

	_ "modernc.org/sqlite"
)

// ---------------------------------------------------------------------------
// Test payment gateway: real loopback HTTP, Idempotency-Key aware.
// ---------------------------------------------------------------------------

type payGateway struct {
	t   *testing.T
	srv *httptest.Server

	mu         sync.Mutex
	created    int // distinct payments created
	hits       int // total HTTP calls received
	inflight   atomic.Int32
	keys       map[string]string
	delay      time.Duration // delay before answering a NEW charge
	failStatus int           // >0: answer this status without creating a charge
	slowSleep  time.Duration // >0: sleep this long (clients time out first)
	holdNew    bool          // new charges are created then held until client cancel
	entered    chan struct{} // buffered 1; signalled when a held charge parks
}

func newPayGateway(t *testing.T) *payGateway {
	t.Helper()
	g := &payGateway{keys: map[string]string{}, entered: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("/charge", g.handleCharge)
	g.srv = httptest.NewServer(mux)
	t.Cleanup(g.srv.Close)
	return g
}

func (g *payGateway) url() string { return g.srv.URL }

func (g *payGateway) handleCharge(w http.ResponseWriter, r *http.Request) {
	g.inflight.Add(1)
	defer g.inflight.Add(-1)

	_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
	key := r.Header.Get("Idempotency-Key")

	g.mu.Lock()
	g.hits++
	failStatus := g.failStatus
	slowSleep := g.slowSleep
	g.mu.Unlock()

	if failStatus != 0 {
		w.WriteHeader(failStatus)
		_, _ = w.Write([]byte(`{"error":"gateway failure"}`))
		return
	}
	if slowSleep > 0 {
		select {
		case <-time.After(slowSleep):
		case <-r.Context().Done():
			return
		}
		writePayJSON(w, http.StatusOK, map[string]any{"id": "ch-late", "status": "paid"})
		return
	}

	g.mu.Lock()
	if id, ok := g.keys[key]; ok {
		g.mu.Unlock()
		writePayJSON(w, http.StatusOK, map[string]any{"id": id, "status": "paid", "replayed": true})
		return
	}
	g.created++
	id := fmt.Sprintf("ch-%d", g.created)
	g.keys[key] = id
	delay := g.delay
	hold := g.holdNew
	g.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if hold {
		select {
		case g.entered <- struct{}{}:
		default:
		}
		// The payment is committed at the gateway; park until the caller
		// disconnects, like a provider whose response never arrives.
		<-r.Context().Done()
		return
	}
	writePayJSON(w, http.StatusOK, map[string]any{"id": id, "status": "paid"})
}

func writePayJSON(w http.ResponseWriter, status int, v map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (g *payGateway) counts() (created, hits int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.created, g.hits
}

func (g *payGateway) setHold(hold bool) {
	g.mu.Lock()
	g.holdNew = hold
	g.mu.Unlock()
}

func (g *payGateway) waitInflight(t *testing.T, want int32) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if g.inflight.Load() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("gateway inflight=%d, want %d", g.inflight.Load(), want)
}

// ---------------------------------------------------------------------------
// Environment: real SQLite tenant DB + schema + pipeline deps.
// ---------------------------------------------------------------------------

type settleEnv struct {
	t      *testing.T
	db     *tenant.DB
	sqlDB  *sql.DB
	schema *tenant.Schema
	cfg    *tenant.TenantConfig
	gw     *payGateway
}

func newSettleEnv(t *testing.T) *settleEnv {
	t.Helper()
	dir := t.TempDir()
	dsn := filepath.Join(dir, "shop.db") +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(on)&_pragma=synchronous(normal)"
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	if err := sqlDB.PingContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	db := &tenant.DB{DB: sqlDB}
	t.Cleanup(func() {
		tenant.ForgetSettlementSchema(db)
		_ = sqlDB.Close()
	})

	for _, ddl := range []string{
		`CREATE TABLE "products" ("id" TEXT PRIMARY KEY, "title" TEXT, "stock" INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE "orders" ("id" TEXT PRIMARY KEY, "product_id" TEXT, "qty" INTEGER, "status" TEXT, "charge_id" TEXT)`,
		`CREATE TABLE "settlement_records" ("id" TEXT PRIMARY KEY, "order_id" TEXT, "charge_id" TEXT, "qty" TEXT)`,
	} {
		if _, err := db.ExecContext(context.Background(), ddl); err != nil {
			t.Fatalf("ddl %s: %v", ddl, err)
		}
	}

	schema := &tenant.Schema{Tables: []tenant.SchemaTable{
		{Name: "products", Columns: []tenant.SchemaColumn{
			{Name: "id", Type: "uuid", Primary: true},
			{Name: "title", Type: "varchar"},
			{Name: "stock", Type: "int"},
		}},
		{Name: "orders", Columns: []tenant.SchemaColumn{
			{Name: "id", Type: "uuid", Primary: true},
			{Name: "product_id", Type: "uuid"},
			{Name: "qty", Type: "int"},
			{Name: "status", Type: "varchar"},
			{Name: "charge_id", Type: "varchar"},
		}},
		{Name: "settlement_records", Columns: []tenant.SchemaColumn{
			{Name: "id", Type: "uuid", Primary: true},
			{Name: "order_id", Type: "uuid"},
			{Name: "charge_id", Type: "varchar"},
			{Name: "qty", Type: "varchar"},
		}},
	}}

	return &settleEnv{
		t: t, db: db, sqlDB: sqlDB,
		schema: schema, cfg: &tenant.TenantConfig{},
		gw: newPayGateway(t),
	}
}

func (e *settleEnv) seedProduct(id string, stock int) {
	e.t.Helper()
	if _, err := e.db.ExecContext(context.Background(),
		`INSERT INTO "products" ("id","title","stock") VALUES (?,?,?)`, id, "Mug", stock); err != nil {
		e.t.Fatal(err)
	}
}

func (e *settleEnv) seedOrder(id, productID string, qty int, status string) {
	e.t.Helper()
	if _, err := e.db.ExecContext(context.Background(),
		`INSERT INTO "orders" ("id","product_id","qty","status") VALUES (?,?,?,?)`, id, productID, qty, status); err != nil {
		e.t.Fatal(err)
	}
}

func (e *settleEnv) stockOf(productID string) int {
	e.t.Helper()
	var stock int
	if err := e.db.QueryRowContext(context.Background(),
		`SELECT "stock" FROM "products" WHERE "id"=?`, productID).Scan(&stock); err != nil {
		e.t.Fatal(err)
	}
	return stock
}

func (e *settleEnv) orderStatus(orderID string) string {
	e.t.Helper()
	var status string
	if err := e.db.QueryRowContext(context.Background(),
		`SELECT "status" FROM "orders" WHERE "id"=?`, orderID).Scan(&status); err != nil {
		e.t.Fatal(err)
	}
	return status
}

func (e *settleEnv) orderCharge(orderID string) string {
	e.t.Helper()
	var charge sql.NullString
	if err := e.db.QueryRowContext(context.Background(),
		`SELECT "charge_id" FROM "orders" WHERE "id"=?`, orderID).Scan(&charge); err != nil {
		e.t.Fatal(err)
	}
	return charge.String
}

func (e *settleEnv) countSQL(query string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.db.QueryRowContext(context.Background(), query, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *settleEnv) ledgerState(key string) (tenant.Settlement, bool) {
	e.t.Helper()
	s, found, err := tenant.ReadSettlement(context.Background(), e.db, key)
	if err != nil {
		e.t.Fatal(err)
	}
	return s, found
}

// exec runs one settlement with a fresh pipeline context and deps. The engine
// mutates StepIndex on deps, so concurrent calls never share deps. On success
// the settlement writes its replayable result into CapturedResponse and
// Execute returns pipeline.ErrResponseSent.
func (e *settleEnv) exec(ctx context.Context, step tenant.FunctionStep, req map[string]any) (map[string]any, error) {
	e.t.Helper()
	pCtx := pipeline.NewPipelineContext()
	pipeline.InitializeBuiltins(pCtx, time.UTC)
	pCtx.Set("request", req)
	deps := &pipeline.StepDeps{
		DBPool: e.db, Schema: e.schema, Config: e.cfg,
		Timezone: time.UTC, MaxDepth: pipeline.MaxCallDepth,
		Functions: map[string]tenant.Function{},
	}
	err := pipeline.Execute(ctx, []tenant.FunctionStep{step}, pCtx, deps)
	return deps.CapturedResponse, err
}

func orderRequest(orderID, productID string, qty int) map[string]any {
	return map[string]any{"order_id": orderID, "product_id": productID, "qty": qty}
}

// settleOptions tweaks the canonical checkout step for boundary scenarios.
type settleOptions struct {
	httpTimeout any
	retries     any
	retryDelay  any
	commitExtra []tenant.FunctionStep
	lease       any
	wait        any
	deadline    any
	result      map[string]any
}

func canonicalCheckout(gwURL, orderID, productID string, qty int, opts ...func(*settleOptions)) tenant.FunctionStep {
	o := &settleOptions{
		result: map[string]any{"ok": true, "order": "{{request.order_id}}", "charge": "{{charge.id}}"},
		lease:  30, wait: 5,
	}
	for _, fn := range opts {
		fn(o)
	}
	body := []tenant.FunctionStep{
		{Type: "db.select", Table: "products", Where: map[string]any{"id": "{{request.product_id}}"}, Single: true, Assign: "product"},
		{
			Type: "http.request", URL: gwURL + "/charge", HTTPMethod: http.MethodPost, Assign: "charge",
			Body:       tenant.StringMap{"order": "{{request.order_id}}", "amount": "{{request.qty}}"},
			Timeout:    o.httpTimeout,
			Retries:    o.retries,
			RetryDelay: o.retryDelay,
		},
		{Type: "transform.math", Expression: "{{product.stock}} - {{request.qty}}", Assign: "left"},
	}
	commit := []tenant.FunctionStep{
		{Type: "db.update", Table: "orders", Where: map[string]any{"id": "{{request.order_id}}"},
			Data: map[string]any{"status": "settled", "charge_id": "{{charge.id}}"}},
		{Type: "db.update", Table: "products", Where: map[string]any{"id": "{{request.product_id}}"},
			Data: map[string]any{"stock": "{{left}}"}},
		{Type: "db.insert", Table: "settlement_records",
			Data: map[string]any{"id": "rec-{{request.order_id}}", "order_id": "{{request.order_id}}", "charge_id": "{{charge.id}}", "qty": "{{request.qty}}"}},
	}
	commit = append(commit, o.commitExtra...)
	return tenant.FunctionStep{
		Type: "settlement", Key: "{{request.order_id}}",
		Lease: o.lease, Wait: o.wait, Deadline: o.deadline,
		StatusCode: http.StatusOK, Result: o.result,
		SubSteps: body, Commit: commit,
	}
}

func withHTTPTiming(timeoutSeconds, retries, retryDelaySeconds int) func(*settleOptions) {
	return func(o *settleOptions) {
		o.httpTimeout = timeoutSeconds
		o.retries = retries
		if retryDelaySeconds > 0 {
			o.retryDelay = retryDelaySeconds
		}
	}
}

func isSettlementSuccess(err error) bool { return errors.Is(err, pipeline.ErrResponseSent) }

func mapsEqualJSON(a, b map[string]any) bool {
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}

// ---------------------------------------------------------------------------
// A2/A8: happy path through the real gateway; a timeout retry replays the
// stored result with no second charge and no second stock deduction.
// ---------------------------------------------------------------------------

func TestSettlementFlowSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.seedProduct("p1", 5)
	env.seedOrder("o1", "p1", 1, "pending")

	step := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
	req := orderRequest("o1", "p1", 1)

	first, err := env.exec(context.Background(), step, req)
	if !isSettlementSuccess(err) {
		t.Fatalf("first settle failed: %v", err)
	}
	if first["charge"] != "ch-1" || first["order"] != "o1" || first["ok"] != true {
		t.Fatalf("unexpected first result: %#v", first)
	}
	if got := env.stockOf("p1"); got != 4 {
		t.Fatalf("stock after settle = %d, want 4", got)
	}
	if st := env.orderStatus("o1"); st != "settled" {
		t.Fatalf("order status = %q, want settled", st)
	}
	if c := env.orderCharge("o1"); c != "ch-1" {
		t.Fatalf("order charge_id = %q, want ch-1", c)
	}
	if n := env.countSQL(`SELECT COUNT(*) FROM "settlement_records" WHERE "order_id"='o1'`); n != 1 {
		t.Fatalf("settlement records = %d, want 1", n)
	}
	created, hits := env.gw.counts()
	if created != 1 || hits != 1 {
		t.Fatalf("gateway created=%d hits=%d, want 1/1", created, hits)
	}
	if st, ok := env.ledgerState("o1"); !ok || st.State != tenant.SettlementSucceeded {
		t.Fatalf("ledger after success: %+v ok=%v", st, ok)
	}

	// Client timeout retry after success: identical result, zero new side
	// effects because the ledger replays the stored outcome.
	second, err := env.exec(context.Background(), step, req)
	if !isSettlementSuccess(err) {
		t.Fatalf("retry after success failed: %v", err)
	}
	if !mapsEqualJSON(second, first) {
		t.Fatalf("retry result %#v differs from first %#v", second, first)
	}
	if got := env.stockOf("p1"); got != 4 {
		t.Fatalf("stock after retry = %d, want still 4", got)
	}
	if n := env.countSQL(`SELECT COUNT(*) FROM "settlement_records" WHERE "order_id"='o1'`); n != 1 {
		t.Fatalf("settlement records after retry = %d, want 1", n)
	}
	created, hits = env.gw.counts()
	if created != 1 || hits != 1 {
		t.Fatalf("retry reached the gateway: created=%d hits=%d, want 1/1 replay", created, hits)
	}
}

// ---------------------------------------------------------------------------
// A3: gateway failure leaves order/stock exactly as before; a retry after
// the gateway recovers runs cleanly from the top.
// ---------------------------------------------------------------------------

func TestSettlementFailureRollbackSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.seedProduct("p1", 5)
	env.seedOrder("o1", "p1", 1, "pending")
	env.gw.failStatus = http.StatusInternalServerError

	step := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
	req := orderRequest("o1", "p1", 1)

	_, err := env.exec(context.Background(), step, req)
	if err == nil || isSettlementSuccess(err) {
		t.Fatalf("expected settlement error from gateway 500, got err=%v", err)
	}
	if st := env.orderStatus("o1"); st != "pending" {
		t.Fatalf("order status after failure = %q, want pending", st)
	}
	if got := env.stockOf("p1"); got != 5 {
		t.Fatalf("stock after failure = %d, want 5 (no half update)", got)
	}
	if n := env.countSQL(`SELECT COUNT(*) FROM "settlement_records"`); n != 0 {
		t.Fatalf("settlement records after failure = %d, want 0", n)
	}
	if st, _ := env.ledgerState("o1"); st.State != tenant.SettlementFailed {
		t.Fatalf("ledger state = %q, want failed", st.State)
	}
	if _, hits := env.gw.counts(); hits != 3 {
		t.Fatalf("gateway hits during failure = %d, want 3 (three attempts)", hits)
	}

	// Gateway recovers; the retry takes over the failed key and settles.
	env.gw.failStatus = 0
	ok, err := env.exec(context.Background(), step, req)
	if !isSettlementSuccess(err) {
		t.Fatalf("retry after recovery failed: %v", err)
	}
	if ok["charge"] != "ch-1" {
		t.Fatalf("retry result = %#v, want charge ch-1", ok)
	}
	if st := env.orderStatus("o1"); st != "settled" {
		t.Fatalf("order status after retry = %q, want settled", st)
	}
	if got := env.stockOf("p1"); got != 4 {
		t.Fatalf("stock after retry = %d, want 4", got)
	}
	if created, _ := env.gw.counts(); created != 1 {
		t.Fatalf("distinct charges = %d, want 1", created)
	}
}

// ---------------------------------------------------------------------------
// A5: three consecutive timeouts -> fast failure, resources released, no
// half-written state.
// ---------------------------------------------------------------------------

func TestSettlementThreeTimeoutsSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.seedProduct("p1", 5)
	env.seedOrder("o1", "p1", 1, "pending")
	env.gw.slowSleep = 1500 * time.Millisecond

	// timeout=1s/attempt, retries=2 => exactly three attempts; the
	// settlement default backoff (100ms doubling) bounds the whole thing.
	step := canonicalCheckout(env.gw.url(), "o1", "p1", 1, withHTTPTiming(1, 2, 0))
	req := orderRequest("o1", "p1", 1)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := time.Now()
	_, err := env.exec(ctx, step, req)
	elapsed := time.Since(start)
	if err == nil || isSettlementSuccess(err) {
		t.Fatalf("expected fast failure after timeouts, got err=%v", err)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("three-timeout settlement took %s; want fast fail (<8s; old behavior ~30s)", elapsed)
	}
	created, hits := env.gw.counts()
	if hits != 3 {
		t.Fatalf("gateway attempts = %d, want exactly 3 timeouts", hits)
	}
	if created != 0 {
		t.Fatalf("timed-out gateway must not create charges, created=%d", created)
	}
	env.gw.waitInflight(t, 0)
	if st := env.orderStatus("o1"); st != "pending" {
		t.Fatalf("order status after timeout storm = %q, want pending", st)
	}
	if got := env.stockOf("p1"); got != 5 {
		t.Fatalf("stock after timeout storm = %d, want 5", got)
	}
	if st, _ := env.ledgerState("o1"); st.State != tenant.SettlementFailed {
		t.Fatalf("ledger state = %q, want failed (lease released)", st.State)
	}
	// The single pool connection / any transaction must be usable again.
	tx, txErr := env.db.Begin(context.Background())
	if txErr != nil {
		t.Fatalf("connection/transaction not released: %v", txErr)
	}
	if _, qErr := tx.ExecContext(context.Background(), `SELECT 1`); qErr != nil {
		t.Fatalf("transaction unusable after fail: %v", qErr)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	t.Logf("three timeouts failed in %s with %d gateway attempts", elapsed, hits)
}

// ---------------------------------------------------------------------------
// A1: 50 concurrent requests for the SAME order advance at most one
// settlement; waiters reuse the winner's result (or retry a 503-style
// in-progress answer), and stock/charge happen exactly once.
// ---------------------------------------------------------------------------

func TestSettlementConcurrentSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.seedProduct("p1", 100)
	env.seedOrder("o1", "p1", 1, "pending")
	env.gw.delay = 5 * time.Millisecond

	const n = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	charges := make([]string, n)
	outcomes := make([]string, n)
	var unexpected []error

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			step := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
			req := orderRequest("o1", "p1", 1)
			for attempt := 0; attempt < 10; attempt++ {
				captured, err := env.exec(context.Background(), step, req)
				if isSettlementSuccess(err) {
					mu.Lock()
					outcomes[i] = "ok"
					charges[i] = fmt.Sprint(captured["charge"])
					mu.Unlock()
					return
				}
				if errors.Is(err, pipeline.ErrSettlementInProgress) {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				mu.Lock()
				outcomes[i] = "error"
				unexpected = append(unexpected, err)
				mu.Unlock()
				return
			}
			mu.Lock()
			outcomes[i] = "starved"
			mu.Unlock()
		}(i)
	}
	close(start)
	wg.Wait()

	for i, o := range outcomes {
		if o != "ok" {
			t.Fatalf("worker %d outcome=%s (unexpected errors: %v)", i, o, unexpected)
		}
		if charges[i] != "ch-1" {
			t.Fatalf("worker %d got charge %q, want ch-1 (shared result)", i, charges[i])
		}
	}
	if created, hits := env.gw.counts(); created != 1 {
		t.Fatalf("gateway created %d charges, want exactly 1 (hits=%d)", created, hits)
	}
	if got := env.stockOf("p1"); got != 99 {
		t.Fatalf("stock = %d, want 99 (one deduction of 1 from 100)", got)
	}
	if st := env.orderStatus("o1"); st != "settled" {
		t.Fatalf("order status = %q, want settled", st)
	}
	if c := env.orderCharge("o1"); c != "ch-1" {
		t.Fatalf("charge_id = %q, want ch-1", c)
	}
	if n := env.countSQL(`SELECT COUNT(*) FROM "settlement_records" WHERE "order_id"='o1'`); n != 1 {
		t.Fatalf("settlement records = %d, want 1", n)
	}
}

// ---------------------------------------------------------------------------
// A4: 50 concurrent settlements of DISTINCT orders through a gateway averaging
// 200ms: P95 <= 1500ms, P99 <= 3000ms; one flow's heap peak stays under 64MB.
// ---------------------------------------------------------------------------

func TestSettlementBudgetSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.gw.delay = 200 * time.Millisecond
	const n = 50
	for i := 0; i < n; i++ {
		pid := fmt.Sprintf("perf-p-%d", i)
		oid := fmt.Sprintf("perf-o-%d", i)
		env.seedProduct(pid, 1)
		env.seedOrder(oid, pid, 1, "pending")
	}

	var wg sync.WaitGroup
	latencies := make([]time.Duration, n)
	errs := make([]error, n)
	start := make(chan struct{})
	begin := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			oid := fmt.Sprintf("perf-o-%d", i)
			pid := fmt.Sprintf("perf-p-%d", i)
			step := canonicalCheckout(env.gw.url(), oid, pid, 1)
			req := orderRequest(oid, pid, 1)
			t0 := time.Now()
			_, err := env.exec(context.Background(), step, req)
			latencies[i] = time.Since(t0)
			errs[i] = err
		}(i)
	}
	close(start)
	wg.Wait()
	wall := time.Since(begin)

	for i, err := range errs {
		if !isSettlementSuccess(err) {
			t.Fatalf("budget request %d failed: %v", i, err)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(n*95)/100-1]
	p99 := latencies[(n*99)/100-1]
	t.Logf("50 concurrent @200ms gateway: wall=%s p95=%s p99=%s max=%s", wall, p95, p99, latencies[n-1])
	if p95 > 1500*time.Millisecond {
		t.Fatalf("P95=%s exceeds 1500ms budget", p95)
	}
	if p99 > 3000*time.Millisecond {
		t.Fatalf("P99=%s exceeds 3000ms budget", p99)
	}
	if created, _ := env.gw.counts(); created != n {
		t.Fatalf("gateway charges=%d, want %d (one per distinct order)", created, n)
	}
	for i := 0; i < n; i++ {
		pid := fmt.Sprintf("perf-p-%d", i)
		oid := fmt.Sprintf("perf-o-%d", i)
		if got := env.stockOf(pid); got != 0 {
			t.Fatalf("product %s stock=%d, want 0", pid, got)
		}
		if st := env.orderStatus(oid); st != "settled" {
			t.Fatalf("order %s status=%q, want settled", oid, st)
		}
	}

	// Memory budget for a single settlement flow: sample heap while one more
	// settlement runs and measure the peak growth over a GC'd baseline.
	t.Run("MemoryPeakUnder64MiB", func(t *testing.T) {
		env.gw.mu.Lock()
		env.gw.delay = 0
		env.gw.mu.Unlock()
		env.seedProduct("mem-p", 1)
		env.seedOrder("mem-o", "mem-p", 1, "pending")

		stop := make(chan struct{})
		var peakHeap atomic.Uint64
		go func() {
			var ms runtime.MemStats
			for {
				select {
				case <-stop:
					return
				default:
					runtime.ReadMemStats(&ms)
					for {
						old := peakHeap.Load()
						if ms.HeapAlloc <= old || peakHeap.CompareAndSwap(old, ms.HeapAlloc) {
							break
						}
					}
					time.Sleep(time.Millisecond)
				}
			}
		}()

		runtime.GC()
		var baseline runtime.MemStats
		runtime.ReadMemStats(&baseline)

		step := canonicalCheckout(env.gw.url(), "mem-o", "mem-p", 1)
		_, err := env.exec(context.Background(), step, orderRequest("mem-o", "mem-p", 1))
		close(stop)
		if !isSettlementSuccess(err) {
			t.Fatalf("memory probe settlement failed: %v", err)
		}
		runtime.GC()
		peakDelta := int64(peakHeap.Load()) - int64(baseline.HeapAlloc)
		if peakDelta < 0 {
			peakDelta = 0
		}
		t.Logf("single-flow heap peak growth ≈ %.2f MiB (limit 64 MiB)", float64(peakDelta)/(1024*1024))
		if peakDelta > 64<<20 {
			t.Fatalf("single settlement heap growth %d bytes exceeds 64MiB", peakDelta)
		}
	})
}

// ---------------------------------------------------------------------------
// A6: client disconnect mid-payment preserves the committed payment (keyed at
// the gateway and in the ledger), rolls back nothing because writes are in
// the later atomic commit, releases the order, and a retry settles with one
// charge. Plus crash takeover that replays a recorded payment answer.
// ---------------------------------------------------------------------------

func TestSettlementCancelSelf(t *testing.T) {
	t.Run("disconnectDuringPaymentRetriesWithOneCharge", func(t *testing.T) {
		env := newSettleEnv(t)
		env.seedProduct("p1", 5)
		env.seedOrder("o1", "p1", 1, "pending")
		env.gw.setHold(true)

		step := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
		req := orderRequest("o1", "p1", 1)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		var runErr error
		go func() {
			_, runErr = env.exec(ctx, step, req)
			close(done)
		}()

		select {
		case <-env.gw.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("gateway never parked the held charge")
		}
		cancel() // client hangs up
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("settlement did not return after client disconnect")
		}
		if runErr == nil || isSettlementSuccess(runErr) {
			t.Fatalf("cancelled run should fail, got %v", runErr)
		}
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("expected context.Canceled in chain, got %v", runErr)
		}
		env.gw.waitInflight(t, 0)

		// No commit phase ran: order and stock are untouched.
		if st := env.orderStatus("o1"); st != "pending" {
			t.Fatalf("order status after disconnect = %q, want pending", st)
		}
		if got := env.stockOf("p1"); got != 5 {
			t.Fatalf("stock after disconnect = %d, want 5", got)
		}
		if st, ok := env.ledgerState("o1"); !ok || st.State != tenant.SettlementFailed {
			t.Fatalf("ledger after disconnect: %+v ok=%v, want failed/released", st, ok)
		}
		if created, _ := env.gw.counts(); created != 1 {
			t.Fatalf("payment should be committed once at gateway, created=%d", created)
		}

		// Retry: the ledger reuses the stable key; the idempotent gateway
		// returns the existing payment, then the atomic commit settles.
		env.gw.setHold(false)
		ok, err := env.exec(context.Background(), step, req)
		if !isSettlementSuccess(err) {
			t.Fatalf("retry after disconnect failed: %v", err)
		}
		if ok["charge"] != "ch-1" {
			t.Fatalf("retry charge = %#v, want ch-1", ok["charge"])
		}
		if st := env.orderStatus("o1"); st != "settled" {
			t.Fatalf("order status after retry = %q, want settled", st)
		}
		if c := env.orderCharge("o1"); c != "ch-1" {
			t.Fatalf("charge_id = %q, want ch-1", c)
		}
		if got := env.stockOf("p1"); got != 4 {
			t.Fatalf("stock after retry = %d, want 4 (deducted once)", got)
		}
		if n := env.countSQL(`SELECT COUNT(*) FROM "settlement_records" WHERE "order_id"='o1'`); n != 1 {
			t.Fatalf("records = %d, want 1", n)
		}
		created, hits := env.gw.counts()
		if created != 1 {
			t.Fatalf("distinct gateway charges = %d, want 1 (disconnect must not double-charge)", created)
		}
		if hits != 2 {
			t.Fatalf("gateway HTTP calls = %d, want 2 (held first call + idempotent retry)", hits)
		}
	})

	t.Run("takeoverReusesRecordedPaymentWithoutGatewayCall", func(t *testing.T) {
		env := newSettleEnv(t)
		env.seedProduct("p1", 5)
		env.seedOrder("o1", "p1", 1, "pending")

		// A dead owner left a running row with an expired lease and the
		// payment answer recorded in progress (crash after the gateway
		// answered, before the commit).
		if err := tenant.EnsureSettlements(context.Background(), env.db); err != nil {
			t.Fatal(err)
		}
		payload := `{"amount":"1","order":"o1"}`
		fingerprint := "POST " + env.gw.url() + "/charge " + payload
		progress, _ := json.Marshal(map[string]any{
			"call:charge:key":      "k-kept",
			"call:charge:request":  fingerprint,
			"call:charge:response": `{"__status":200,"id":"ch_kept","status":"paid"}`,
		})
		if _, err := env.db.ExecContext(context.Background(),
			`INSERT INTO "_supacraft_settlements"
				("key","state","result","progress","error","attempts","lease_until","created_at","updated_at")
				VALUES ('o1','running','',?,'',1,1,1,1)`, string(progress)); err != nil {
			t.Fatal(err)
		}

		step := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
		ok, err := env.exec(context.Background(), step, orderRequest("o1", "p1", 1))
		if !isSettlementSuccess(err) {
			t.Fatalf("takeover failed: %v", err)
		}
		if ok["charge"] != "ch_kept" {
			t.Fatalf("takeover result = %#v, want recorded ch_kept", ok)
		}
		if c := env.orderCharge("o1"); c != "ch_kept" {
			t.Fatalf("charge_id = %q, want ch_kept", c)
		}
		if got := env.stockOf("p1"); got != 4 {
			t.Fatalf("stock = %d, want 4", got)
		}
		if created, hits := env.gw.counts(); created != 0 || hits != 0 {
			t.Fatalf("takeover must replay recorded payment with no gateway call: created=%d hits=%d", created, hits)
		}
		if st, _ := env.ledgerState("o1"); st.State != tenant.SettlementSucceeded {
			t.Fatalf("ledger state = %q, want succeeded", st.State)
		}
	})
}

// ---------------------------------------------------------------------------
// I2: the payment succeeded and its answer was recorded, but the atomic commit
// failed. The key is released with progress intact; a retry with a good commit
// replays the payment and finishes with exactly one charge.
// ---------------------------------------------------------------------------

func TestSettlementCommitRecoversSelf(t *testing.T) {
	env := newSettleEnv(t)
	env.seedProduct("p1", 5)
	env.seedOrder("o1", "p1", 1, "pending")

	badCommit := func(o *settleOptions) {
		o.commitExtra = []tenant.FunctionStep{
			{Type: "fail", StatusCode: http.StatusConflict, Message: "commit refused by test"},
		}
	}
	badStep := canonicalCheckout(env.gw.url(), "o1", "p1", 1, badCommit)
	req := orderRequest("o1", "p1", 1)

	_, err := env.exec(context.Background(), badStep, req)
	if err == nil || isSettlementSuccess(err) {
		t.Fatalf("expected commit failure, got %v", err)
	}
	if st := env.orderStatus("o1"); st != "pending" {
		t.Fatalf("order after failed commit = %q, want pending (tx rolled back)", st)
	}
	if got := env.stockOf("p1"); got != 5 {
		t.Fatalf("stock after failed commit = %d, want 5", got)
	}
	if created, hits := env.gw.counts(); created != 1 || hits != 1 {
		t.Fatalf("first run gateway created=%d hits=%d, want 1/1", created, hits)
	}
	if st, _ := env.ledgerState("o1"); st.State != tenant.SettlementFailed {
		t.Fatalf("ledger state = %q, want failed with progress kept", st.State)
	}

	// Retry with the same body (same call name/fingerprint) and a valid
	// commit: the recorded payment answer is replayed, no second charge.
	goodStep := canonicalCheckout(env.gw.url(), "o1", "p1", 1)
	ok, err := env.exec(context.Background(), goodStep, req)
	if !isSettlementSuccess(err) {
		t.Fatalf("recovery retry failed: %v", err)
	}
	if ok["charge"] != "ch-1" {
		t.Fatalf("recovered result = %#v, want ch-1", ok)
	}
	if st := env.orderStatus("o1"); st != "settled" || env.orderCharge("o1") != "ch-1" {
		t.Fatalf("order not settled from recorded payment: status=%q charge=%q", env.orderStatus("o1"), env.orderCharge("o1"))
	}
	if got := env.stockOf("p1"); got != 4 {
		t.Fatalf("stock = %d, want 4", got)
	}
	created, hits := env.gw.counts()
	if created != 1 {
		t.Fatalf("distinct charges = %d, want 1", created)
	}
	if hits != 1 {
		t.Fatalf("gateway hits = %d, want 1 (answer replayed from ledger)", hits)
	}
}
