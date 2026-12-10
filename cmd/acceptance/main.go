// Command acceptance is the offline verification harness for the
// crash-consistent user-key window join. It needs no Kafka cluster: it drives
// pkg/join with an in-memory broker and sink and exercises the exact
// acceptance scenarios from the task:
//
//	go run ./cmd/acceptance selftest   # correctness / recovery / shutdown checks
//	go run ./cmd/acceptance bench      # 50k-event P95/P99 + memory overhead
//	go run ./cmd/acceptance lifecycle  # health HTTP + signal-style stop (manual)
//
// It exits non-zero if any acceptance check fails.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	rest := os.Args[2:]

	var err error
	switch cmd {
	case "selftest":
		err = runSelfTest(rest)
	case "bench":
		err = runBench(rest)
	case "lifecycle":
		err = runLifecycle(rest)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ACCEPTANCE FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("ACCEPTANCE OK")
}

func usage() {
	fmt.Println(`usage: go run ./cmd/acceptance <selftest|bench|lifecycle> [flags]

  selftest   run crash/restart, duplicate, fault-recovery and shutdown checks
  bench      run the 50k-event stress and report P95/P99 + memory ratio
             flags: -events 50000 -users 10000 -report artifacts/bench.json
  lifecycle  start health server + in-memory runner until SIGINT/SIGTERM
             flags: -addr 127.0.0.1:18080 -dir <state dir>`)
}

// check is a tiny labelled assertion helper for the scripted self-test.
type check struct {
	name   string
	ok     bool
	detail string
}

func (c *check) fail(format string, args ...any) {
	c.ok = false
	c.detail = fmt.Sprintf(format, args...)
}

func runSelfTest(_ []string) error {
	results := []check{}
	add := func(name string, fn func() (string, error)) {
		c := check{name: name, ok: true}
		detail, err := fn()
		if err != nil {
			c.ok = false
			c.detail = err.Error()
		} else {
			c.detail = detail
		}
		results = append(results, c)
		if c.ok {
			fmt.Printf("  PASS  %-44s %s\n", name, c.detail)
		} else {
			fmt.Printf("  FAIL  %-44s %s\n", name, c.detail)
		}
	}

	root, err := os.MkdirTemp("", "kaflow-accept-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)

	// 1) Basic two-topic join + deterministic identity.
	add("two-topic join (both arrival orders)", func() (string, error) {
		plan := join.SamplePlan()
		j := join.NewJoiner(plan)
		j.Apply(join.Event{Topic: join.SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
			Data: map[string]any{"user_id": "u1", "name": "A", "plan": "pro"}})
		res, _ := j.Apply(join.Event{Topic: join.SampleEventsTopic, Partition: 0, Offset: 1, Time: time.Now(),
			Data: map[string]any{"user_id": "u1", "event_type": "click"}})
		if len(res) != 1 {
			return "", fmt.Errorf("got %d results want 1", len(res))
		}
		if res[0].ID != "rj:"+join.SampleJoinClauseID+":user_events/0/1::user_profiles/0/0" {
			return "", fmt.Errorf("unexpected id %s", res[0].ID)
		}
		return "1 result, stable id", nil
	})

	// 2) Duplicate coordinate delivery -> no duplicate output.
	add("duplicate delivery is idempotent", func() (string, error) {
		j := join.NewJoiner(join.SamplePlan())
		p := join.Event{Topic: join.SampleProfilesTopic, Partition: 0, Offset: 0,
			Data: map[string]any{"user_id": "u2", "name": "B", "plan": "free"}}
		e := join.Event{Topic: join.SampleEventsTopic, Partition: 0, Offset: 1,
			Data: map[string]any{"user_id": "u2", "event_type": "view"}}
		j.Apply(p)
		r1, _ := j.Apply(e)
		r2, _ := j.Apply(e)
		r3, _ := j.Apply(p)
		if len(r1) != 1 || len(r2) != 0 || len(r3) != 0 {
			return "", fmt.Errorf("r1=%d r2=%d r3=%d", len(r1), len(r2), len(r3))
		}
		return "first=1, replays=0", nil
	})

	// 3) Hard-kill + restart with WAL replay and a shared downstream sink.
	add("hard-kill restart completes all pairs exactly once", func() (string, error) {
		ds := join.NewSampleDataset(join.SampleConfig{Users: 400, EventsPerUser: 4, ProfileRatio: 0.5, Seed: 99})
		wal := filepath.Join(root, "crash", "join.wal")
		sink := join.NewMemorySink()
		ctx := context.Background()

		rt1, err := join.NewRuntime(join.Config{Plan: ds.Plan, WALPath: wal, Sink: sink})
		if err != nil {
			return "", err
		}
		pm := len(ds.Profiles) / 2
		em := len(ds.Events) / 2
		for _, batch := range chunkEvents(ds.Profiles[:pm], 32) {
			if _, err := rt1.ProcessBatch(ctx, batch); err != nil {
				return "", err
			}
		}
		for _, batch := range chunkEvents(ds.Events[:em], 64) {
			if _, err := rt1.ProcessBatch(ctx, batch); err != nil {
				return "", err
			}
		}
		phase1 := sink.Count()
		rt1 = nil // simulate SIGKILL: no Close/drain

		rt2, err := join.NewRuntime(join.Config{Plan: ds.Plan, WALPath: wal, Sink: sink})
		if err != nil {
			return "", err
		}
		defer rt2.Close()
		if err := rt2.FlushPending(ctx); err != nil {
			return "", err
		}
		// Re-deliver committed coordinates.
		for _, batch := range chunkEvents(ds.Events[:minInt(200, em)], 50) {
			if _, err := rt2.ProcessBatch(ctx, batch); err != nil {
				return "", err
			}
		}
		for _, batch := range chunkEvents(ds.Profiles[pm:], 32) {
			if _, err := rt2.ProcessBatch(ctx, batch); err != nil {
				return "", err
			}
		}
		for _, batch := range chunkEvents(ds.Events[em:], 64) {
			if _, err := rt2.ProcessBatch(ctx, batch); err != nil {
				return "", err
			}
		}
		if sink.Count() != ds.ExpectedResults {
			return "", fmt.Errorf("distinct=%d want %d (phase1=%d)", sink.Count(), ds.ExpectedResults, phase1)
		}
		if sink.Attempts() != int64(ds.ExpectedResults) {
			return "", fmt.Errorf("publish attempts=%d want %d", sink.Attempts(), ds.ExpectedResults)
		}
		return fmt.Sprintf("%d results / %d attempts across restart (phase1=%d)",
			sink.Count(), sink.Attempts(), phase1), nil
	})

	// 4) Persisted key re-produces after restart within 30s.
	add("persisted join key re-emits after recovery (<30s)", func() (string, error) {
		wal := filepath.Join(root, "recover-key", "join.wal")
		sink := join.NewMemorySink()
		ctx := context.Background()
		rt1, err := join.NewRuntime(join.Config{Plan: join.SamplePlan(), WALPath: wal, Sink: sink})
		if err != nil {
			return "", err
		}
		if _, err := rt1.ProcessBatch(ctx, []join.Event{{
			Topic: join.SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
			Data: map[string]any{"user_id": "u-persist", "plan": "pro", "name": "P"},
		}}); err != nil {
			return "", err
		}
		rt1 = nil
		t0 := time.Now()
		rt2, err := join.NewRuntime(join.Config{Plan: join.SamplePlan(), WALPath: wal, Sink: sink})
		if err != nil {
			return "", err
		}
		defer rt2.Close()
		if _, err := rt2.ProcessBatch(ctx, []join.Event{{
			Topic: join.SampleEventsTopic, Partition: 0, Offset: 1, Time: time.Now(),
			Data: map[string]any{"user_id": "u-persist", "event_type": "click"},
		}}); err != nil {
			return "", err
		}
		d := time.Since(t0)
		if sink.Count() != 1 || d > 30*time.Second {
			return "", fmt.Errorf("count=%d recovery=%v", sink.Count(), d)
		}
		return "reproduced in " + d.String(), nil
	})

	// 5) Shutdown ordering + health transition budget.
	add("drain sequence flips health and stops < 5s", func() (string, error) {
		broker := join.NewBroker()
		broker.CreateTopic(join.SampleEventsTopic, 1)
		wal := filepath.Join(root, "shutdown", "join.wal")
		sink := join.NewMemorySink()
		rt, err := join.NewRuntime(join.Config{Plan: join.SamplePlan(), WALPath: wal, Sink: sink})
		if err != nil {
			return "", err
		}
		rt.MarkHealthy()
		mux := healthMux(rt)
		srv := newHealthServer(mux)
		defer srv.Close()
		if code := httpGet(srv.URL + "/healthz"); code != 200 {
			return "", fmt.Errorf("healthy probe=%d", code)
		}
		src := join.NewBrokerSource(broker, join.SampleEventsTopic, 0, 0)
		runner := join.NewRunner(rt, src, join.WithBatchSize(32), join.WithBatchWait(2*time.Millisecond))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() { _ = runner.Run(ctx) }()
		if _, err := rt.ProcessBatch(context.Background(), []join.Event{{
			Topic: join.SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
			Data: map[string]any{"user_id": "u-stop", "plan": "pro"},
		}}); err != nil {
			return "", err
		}
		for i := 0; i < 500; i++ {
			broker.ProducePartition(join.SampleEventsTopic, 0, "u-stop",
				map[string]any{"user_id": "u-stop", "i": i}, time.Now())
		}
		deadline := time.Now().Add(5 * time.Second)
		for sink.Count() < 500 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if sink.Count() != 500 {
			return "", fmt.Errorf("load drain count=%d want 500", sink.Count())
		}
		sig := time.Now()
		rt.BeginDrain()
		if code := httpGet(srv.URL + "/healthz"); code != 503 {
			return "", fmt.Errorf("post-signal probe=%d want 503", code)
		}
		cancel()
		dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dcancel()
		if err := runner.Drain(dctx); err != nil {
			return "", err
		}
		_ = rt.Close()
		elapsed := time.Since(sig)
		if elapsed > 5*time.Second {
			return "", fmt.Errorf("stop took %v > 5s", elapsed)
		}
		return fmt.Sprintf("500 outputs drained; unhealthy immediate; stop=%v", elapsed), nil
	})

	failed := 0
	for _, r := range results {
		if !r.ok {
			failed++
		}
	}
	report, _ := json.MarshalIndent(map[string]any{
		"suite": "selftest", "checks": len(results), "failed": failed,
		"results": results, "at": time.Now().UTC(),
	}, "", "  ")
	_ = os.WriteFile(filepath.Join(root, "selftest-report.json"), report, 0o644)
	if failed > 0 {
		return fmt.Errorf("%d/%d checks failed", failed, len(results))
	}
	fmt.Printf("\n%d/%d self-test checks passed\n", len(results), len(results))
	return nil
}

func chunkEvents(in []join.Event, size int) [][]join.Event {
	var out [][]join.Event
	for i := 0; i < len(in); i += size {
		end := minInt(i+size, len(in))
		out = append(out, in[i:end])
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
