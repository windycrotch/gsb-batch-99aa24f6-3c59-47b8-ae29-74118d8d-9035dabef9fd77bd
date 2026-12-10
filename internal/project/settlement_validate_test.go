package project

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/attisvalentin/supacraft/internal/tenant"
)

// settlementConfig is a complete, valid checkout built on the settlement
// step: reads and the payment call in the attempt body, all writes in one
// atomic commit, a receipt in after.
const settlementConfig = `{
  "name": "settle-shop",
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
        {"type": "settlement", "key": "{{request.order_id}}", "lease": 30, "wait": 5, "deadline": 10,
         "status_code": 200,
         "result": {"ok": true, "order": "{{request.order_id}}", "charge": "{{charge.id}}"},
         "steps": [
           {"type": "db.select", "table": "products", "where": {"id": "{{request.product_id}}"}, "single": true, "assign": "product"},
           {"type": "if", "condition": "{{product.stock}} < {{request.qty}}", "then": [
             {"type": "fail", "status_code": 409, "message": "out of stock"}]},
           {"type": "http.request", "url": "https://pay.example.com/charge", "method": "POST",
            "timeout": 2, "retries": 2, "retry_delay": 1,
            "headers": {"Idempotency-Key": "{{request.order_id}}"},
            "body": {"order": "{{request.order_id}}", "amount": "{{request.qty}}"}, "assign": "charge"},
           {"type": "transform.math", "expression": "{{product.stock}} - {{request.qty}}", "assign": "left"}
         ],
         "commit": [
           {"type": "db.update", "table": "orders", "where": {"id": "{{request.order_id}}"},
            "data": {"status": "settled", "charge_id": "{{charge.id}}"}},
           {"type": "db.update", "table": "products", "where": {"id": "{{request.product_id}}"},
            "data": {"stock": "{{left}}"}},
           {"type": "db.insert", "table": "settlement_records",
            "data": {"id": "rec-{{request.order_id}}", "order_id": "{{request.order_id}}", "charge_id": "{{charge.id}}"}}
         ],
         "after": [
           {"type": "email.send", "mode": "raw", "to": ["buyer@example.com"], "subject": "Receipt",
            "text": "Order {{request.order_id}} paid as {{charge.id}}"}
         ]}
      ]}
  }
}`

func TestValidate_SettlementStepValid(t *testing.T) {
	p := load(t, settlementConfig)
	if issues := p.Validate(); HasErrors(issues) {
		for _, i := range issues {
			t.Logf("%s %s: %s", i.Severity, i.Path, i.Message)
		}
		t.Fatalf("valid settlement config rejected with errors")
	}

	// Compile must carry the new step fields through into the tenant config
	// the runtime reads.
	c, err := p.Compile()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(c.Payload)
	if err != nil {
		t.Fatal(err)
	}
	var cfg tenant.TenantConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	fn, ok := cfg.Functions["checkout"]
	if !ok {
		t.Fatal("compiled config missing checkout function")
	}
	if len(fn.Steps) != 1 || fn.Steps[0].Type != "settlement" {
		t.Fatalf("checkout steps = %#v", fn.Steps)
	}
	s := fn.Steps[0]
	if s.Key != "{{request.order_id}}" || s.Lease.(float64) != 30 || s.Wait.(float64) != 5 || s.Deadline.(float64) != 10 {
		t.Fatalf("settlement timing/key not decoded: key=%q lease=%v wait=%v deadline=%v", s.Key, s.Lease, s.Wait, s.Deadline)
	}
	if len(s.SubSteps) != 4 {
		t.Fatalf("attempt body steps = %d, want 4", len(s.SubSteps))
	}
	httpStep := s.SubSteps[2]
	if httpStep.Type != "http.request" || httpStep.Assign != "charge" {
		t.Fatalf("body http step wrong: %#v", httpStep)
	}
	if httpStep.Timeout.(float64) != 2 || httpStep.Retries.(float64) != 2 || httpStep.RetryDelay.(float64) != 1 {
		t.Fatalf("http resilience fields not decoded: %#v", httpStep)
	}
	if httpStep.Headers["Idempotency-Key"] != "{{request.order_id}}" {
		t.Fatalf("idempotency header not decoded: %#v", httpStep.Headers)
	}
	if len(s.Commit) != 3 {
		t.Fatalf("commit steps = %d, want 3", len(s.Commit))
	}
	if len(s.After) != 1 || s.After[0].Type != "email.send" {
		t.Fatalf("after steps = %#v", s.After)
	}
	if s.Result["charge"] != "{{charge.id}}" {
		t.Fatalf("result not decoded: %#v", s.Result)
	}
}

func TestValidate_SettlementRejectsUnsafeShapes(t *testing.T) {
	cases := map[string]string{
		"write in attempt body": strings.Replace(settlementConfig,
			`{"type": "transform.math", "expression": "{{product.stock}} - {{request.qty}}", "assign": "left"}`,
			`{"type": "db.update", "table": "products", "where": {"id": "{{request.product_id}}"}, "data": {"stock": 1}}`, 1),
		"response in attempt body": strings.Replace(settlementConfig,
			`{"type": "transform.math", "expression": "{{product.stock}} - {{request.qty}}", "assign": "left"}`,
			`{"type": "response", "status_code": 200, "data": {}}`, 1),
		"missing key": strings.Replace(settlementConfig,
			`"type": "settlement", "key": "{{request.order_id}}",`,
			`"type": "settlement",`, 1),
		"bad lease": strings.Replace(settlementConfig,
			`"lease": 30, "wait": 5, "deadline": 10,`,
			`"lease": 0, "wait": 5, "deadline": 10,`, 1),
		"retries too high": strings.Replace(settlementConfig,
			`"timeout": 2, "retries": 2, "retry_delay": 1,`,
			`"timeout": 2, "retries": 9, "retry_delay": 1,`, 1),
		"settlement inside transaction": `{
		  "name": "x",
		  "schema": {"tables": [{"name": "orders", "columns": [
		    {"name": "id", "type": "uuid", "primary": true},
		    {"name": "status", "type": "varchar"}]}]},
		  "functions": {"f": {"route": {"path": "/fn/f", "method": "POST"}, "steps": [
		    {"type": "transaction", "steps": [
		      {"type": "settlement", "key": "{{request.id}}", "steps": [
		        {"type": "http.request", "url": "https://pay.example.com/x", "method": "POST"}
		      ], "commit": [
		        {"type": "db.update", "table": "orders", "where": {"id": "{{request.id}}"}, "data": {"status": "paid"}}
		      ]}
		    ]}
		  ]}}
		}`,
		"nested settlement": strings.Replace(settlementConfig,
			`{"type": "db.select", "table": "products", "where": {"id": "{{request.product_id}}"}, "single": true, "assign": "product"},`,
			`{"type": "settlement", "key": "{{request.order_id}}", "steps": [
		       {"type": "http.request", "url": "https://pay.example.com/x", "method": "POST"}
		     ], "commit": []},`, 1),
	}
	wantPathPart := map[string]string{
		"write in attempt body":         "attempt body",
		"response in attempt body":      "attempt body",
		"missing key":                   ".key",
		"bad lease":                     ".lease",
		"retries too high":              ".retries",
		"settlement inside transaction": "cannot run inside a transaction step",
		"nested settlement":             "nested inside another settlement",
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			p := load(t, cfg)
			issues := p.Validate()
			if !HasErrors(issues) {
				t.Fatalf("expected validation errors for %s, got none", name)
			}
			joined := ""
			for _, i := range issues {
				if i.Severity == "error" {
					joined += i.Path + " " + i.Message + "\n"
				}
			}
			if !strings.Contains(joined, wantPathPart[name]) {
				t.Fatalf("expected an error containing %q for %s; got:\n%s", wantPathPart[name], name, joined)
			}
		})
	}
}
