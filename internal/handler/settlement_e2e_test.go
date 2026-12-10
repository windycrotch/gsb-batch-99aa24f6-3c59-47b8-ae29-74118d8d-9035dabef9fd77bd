package handler

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/attisvalentin/supacraft/internal/config"
	"github.com/attisvalentin/supacraft/internal/errorlog"
	"github.com/attisvalentin/supacraft/internal/project"
	"github.com/attisvalentin/supacraft/internal/tenant"
)

// settlementHTTPProject is a checkout function whose settlement block calls a
// real loopback payment gateway (the %s placeholder is the gateway base URL).
const settlementHTTPProject = `{
  "name": "settle-http",
  "schema": {"tables": [
    {"name": "products", "columns": [
      {"name": "id", "type": "uuid", "primary": true},
      {"name": "title", "type": "varchar"},
      {"name": "stock", "type": "int"}]},
    {"name": "orders", "columns": [
      {"name": "id", "type": "uuid", "primary": true},
      {"name": "product_id", "type": "uuid"},
      {"name": "qty", "type": "int"},
      {"name": "status", "type": "varchar"},
      {"name": "charge_id", "type": "varchar"}]},
    {"name": "settlement_records", "columns": [
      {"name": "id", "type": "uuid", "primary": true},
      {"name": "order_id", "type": "uuid"},
      {"name": "charge_id", "type": "varchar"}]}
  ]},
  "functions": {
    "checkout": {"route": {"path": "/fn/checkout", "method": "POST"},
      "steps": [
        {"type": "settlement", "key": "{{request.order_id}}", "lease": 30, "wait": 5,
         "result": {"ok": true, "order": "{{request.order_id}}", "charge": "{{charge.id}}"},
         "steps": [
           {"type": "db.select", "table": "products", "where": {"id": "{{request.product_id}}"}, "single": true, "assign": "product"},
           {"type": "http.request", "url": "%s/charge", "method": "POST", "assign": "charge",
            "body": {"order": "{{request.order_id}}", "amount": "{{request.qty}}"}},
           {"type": "transform.math", "expression": "{{product.stock}} - {{request.qty}}", "assign": "left"}
         ],
         "commit": [
           {"type": "db.update", "table": "orders", "where": {"id": "{{request.order_id}}"},
            "data": {"status": "settled", "charge_id": "{{charge.id}}"}},
           {"type": "db.update", "table": "products", "where": {"id": "{{request.product_id}}"},
            "data": {"stock": "{{left}}"}},
           {"type": "db.insert", "table": "settlement_records",
            "data": {"id": "rec-{{request.order_id}}", "order_id": "{{request.order_id}}", "charge_id": "{{charge.id}}"}}
         ]}
      ]}
  }
}`

type httpPayGateway struct {
	mu      sync.Mutex
	created int
	keys    map[string]string
}

func newHTTPPayGateway(t *testing.T) (*httptest.Server, *httpPayGateway) {
	t.Helper()
	g := &httpPayGateway{keys: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		key := r.Header.Get("Idempotency-Key")
		g.mu.Lock()
		if id, ok := g.keys[key]; ok {
			g.mu.Unlock()
			writeGatewayJSON(w, map[string]any{"id": id, "replayed": true})
			return
		}
		g.created++
		id := fmt.Sprintf("ch-%d", g.created)
		g.keys[key] = id
		g.mu.Unlock()
		writeGatewayJSON(w, map[string]any{"id": id, "status": "paid"})
	}))
	t.Cleanup(srv.Close)
	return srv, g
}

func writeGatewayJSON(w http.ResponseWriter, v map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (g *httpPayGateway) chargeCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.created
}

// TestSettlementHTTPE2E drives the real chi router and HandleFunction with a
// real loopback payment gateway: a first POST settles, a timeout-retry POST
// replays the same result over HTTP without a second charge, and a concurrent
// burst for one order collapses to a single settlement.
func TestSettlementHTTPE2E(t *testing.T) {
	gw, gwState := newHTTPPayGateway(t)

	dir := t.TempDir()
	projectJSON := fmt.Sprintf(settlementHTTPProject, gw.URL)
	if err := os.WriteFile(filepath.Join(dir, project.FileName), []byte(projectJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := project.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		DataDir:       p.DataDir(),
		StoragePath:   filepath.Join(p.DataDir(), "storage"),
		MaxFileSize:   1 << 20,
		MaxBodySize:   1 << 16,
		DefaultTenant: p.TenantID(),
	}
	store, err := tenant.NewFileStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pools := tenant.NewPoolManager(cfg)
	t.Cleanup(func() { pools.Retain(nil) })
	errLog, err := errorlog.Open(filepath.Join(p.DataDir(), "errors.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = errLog.Close() })
	router := NewRouter(tenant.NewCachedStore(store), pools, errLog, cfg, nil)

	dbPath := filepath.Join(p.DataDir(), p.TenantID()+".db")
	execSQL(t, dbPath, `INSERT INTO products (id, title, stock) VALUES ('p1','Mug',5), ('p2','Shirt',10)`)
	execSQL(t, dbPath, `INSERT INTO orders (id, product_id, qty, status) VALUES ('o1','p1',1,'pending'), ('o2','p2',1, 'pending')`)

	post := func(body string) (int, map[string]any) {
		req := httptest.NewRequest(http.MethodPost, "/fn/checkout", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = "192.0.2.9:4000"
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}

	// First settlement over the real HTTP entry.
	code, out := post(`{"order_id":"o1","product_id":"p1","qty":1}`)
	if code != http.StatusOK || out["charge"] != "ch-1" || out["ok"] != true {
		t.Fatalf("first POST = %d %v", code, out)
	}
	// Client timeout retry: same HTTP response, no second charge.
	code, out = post(`{"order_id":"o1","product_id":"p1","qty":1}`)
	if code != http.StatusOK || out["charge"] != "ch-1" {
		t.Fatalf("retry POST = %d %v (want replay ch-1)", code, out)
	}
	if got := queryTestInt(t, dbPath, `SELECT stock FROM products WHERE id='p1'`); got != 4 {
		t.Fatalf("p1 stock = %d, want 4", got)
	}
	if got := queryTestString(t, dbPath, `SELECT status || ':' || COALESCE(charge_id,'') FROM orders WHERE id='o1'`); got != "settled:ch-1" {
		t.Fatalf("o1 = %q, want settled:ch-1", got)
	}

	// Concurrent burst for o2 through the router: exactly one charge.
	const n = 10
	var wg sync.WaitGroup
	codes := make([]int, n)
	chargeVals := make([]any, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			code, out := post(`{"order_id":"o2","product_id":"p2","qty":1}`)
			codes[i] = code
			chargeVals[i] = out["charge"]
		}(i)
	}
	close(start)
	wg.Wait()
	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("burst request %d status=%d (only 200 expected with wait/replay)", i, c)
		}
		if chargeVals[i] != "ch-2" {
			t.Fatalf("burst request %d charge=%v, want ch-2", i, chargeVals[i])
		}
	}
	if got := queryTestInt(t, dbPath, `SELECT stock FROM products WHERE id='p2'`); got != 9 {
		t.Fatalf("p2 stock = %d, want 9 (one deduction)", got)
	}
	if got := queryTestString(t, dbPath, `SELECT status || ':' || COALESCE(charge_id,'') FROM orders WHERE id='o2'`); got != "settled:ch-2" {
		t.Fatalf("o2 = %q, want settled:ch-2", got)
	}
	if gwState.chargeCount() != 2 {
		t.Fatalf("gateway distinct charges = %d, want 2 (o1 + o2 burst leader)", gwState.chargeCount())
	}
}

func queryTestInt(t *testing.T, dbPath, query string, args ...any) int {
	t.Helper()
	db, err := openSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func queryTestString(t *testing.T, dbPath, query string, args ...any) string {
	t.Helper()
	db, err := openSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var s string
	if err := db.QueryRow(query, args...).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}
