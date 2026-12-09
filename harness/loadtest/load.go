package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// QuerySamples holds latency samples (milliseconds) and error counts per
// query kind for one workload run.
type QuerySamples struct {
	mu       sync.Mutex
	samples  map[string][]float64
	errCount map[string]int64
	errMsgs  []string
}

func newQuerySamples() *QuerySamples {
	return &QuerySamples{
		samples:  make(map[string][]float64),
		errCount: make(map[string]int64),
	}
}

func (q *QuerySamples) record(kind string, d time.Duration, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err != nil {
		q.errCount[kind]++
		if len(q.errMsgs) < 20 {
			q.errMsgs = append(q.errMsgs, fmt.Sprintf("%s: %v", kind, err))
		}
		return
	}
	q.samples[kind] = append(q.samples[kind], float64(d.Microseconds())/1000.0)
}

// Percentiles returns p50/p95/p99/max in milliseconds for a kind.
func (q *QuerySamples) Percentiles(kind string) (p50, p95, p99, max float64, n int, errs int64) {
	q.mu.Lock()
	s := append([]float64(nil), q.samples[kind]...)
	errs = q.errCount[kind]
	msgs := append([]string(nil), q.errMsgs...)
	q.mu.Unlock()
	n = len(s)
	if n == 0 {
		return 0, 0, 0, 0, 0, errs
	}
	sort.Float64s(s)
	p50 = percentile(s, 0.50)
	p95 = percentile(s, 0.95)
	p99 = percentile(s, 0.99)
	max = s[len(s)-1]
	_ = msgs
	return
}

func (q *QuerySamples) TotalErrors() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	var t int64
	for _, v := range q.errCount {
		t += v
	}
	return t
}

// WorkloadReport is the JSON-serializable result of a mixed workload run.
type WorkloadReport struct {
	Clients      int                 `json:"clients"`
	Iterations   int                 `json:"iterations"`
	DurationMS   float64             `json:"duration_ms"`
	TotalQueries int64               `json:"total_queries"`
	Errors       int64               `json:"errors"`
	ByKind       map[string]KindStat `json:"by_kind"`
	All          KindStat            `json:"all"`
	ErrorSamples []string            `json:"error_samples,omitempty"`
}

type KindStat struct {
	Count  int     `json:"count"`
	Errors int64   `json:"errors"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// MixedConfig configures the canonical acceptance workload: each client runs
// iterations of BEGIN / write / COMMIT followed by a read-only SELECT.
type MixedConfig struct {
	ProxyAddr string
	Clients   int
	Iters     int
	QueryTO   time.Duration
	// Stagger, if >0, staggers client starts by this interval (default 0 =
	// barrier release for maximum concurrency).
	Stagger time.Duration
}

// runMixedWorkload executes the workload and returns the report. It dials
// exactly Clients persistent connections to the proxy.
func runMixedWorkload(cfg MixedConfig) (*WorkloadReport, error) {
	qs := newQuerySamples()
	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	var dialErrors atomic.Int64
	var dialErrMsgs sync.Map // client idx -> error string (first)

	runStart := time.Now()
	for i := 0; i < cfg.Clients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if cfg.Stagger > 0 {
				time.Sleep(time.Duration(idx) * cfg.Stagger)
			}
			<-startBarrier

			cl, err := dialPG(cfg.ProxyAddr, 10*time.Second)
			if err != nil {
				dialErrors.Add(1)
				dialErrMsgs.Store(idx, err.Error())
				return
			}
			defer cl.Close()

			for it := 0; it < cfg.Iters; it++ {
				// 1. BEGIN
				d, err := cl.Query("BEGIN", cfg.QueryTO)
				qs.record("begin", d, err)
				if err != nil {
					return // connection is likely unusable; stop this client
				}
				// 2. write inside the transaction
				writeSQL := fmt.Sprintf("INSERT INTO loadtest.t (id, pad) VALUES (%d, 'x')", idx*cfg.Iters+it)
				d, err = cl.Query(writeSQL, cfg.QueryTO)
				qs.record("write", d, err)
				if err != nil {
					return
				}
				// 3. COMMIT
				d, err = cl.Query("COMMIT", cfg.QueryTO)
				qs.record("commit", d, err)
				if err != nil {
					return
				}
				// 4. read-only query after the transaction ended
				readSQL := fmt.Sprintf("SELECT id FROM loadtest.t WHERE id = %d", idx*cfg.Iters+it)
				d, err = cl.Query(readSQL, cfg.QueryTO)
				qs.record("read", d, err)
				if err != nil {
					return
				}
			}
		}(i)
	}

	// Release all clients simultaneously.
	close(startBarrier)
	wg.Wait()
	wall := time.Since(runStart)

	if de := dialErrors.Load(); de > 0 {
		msgs := []string{}
		dialErrMsgs.Range(func(_, v any) bool {
			if len(msgs) < 10 {
				msgs = append(msgs, v.(string))
			}
			return true
		})
		fmt.Fprintf(os.Stderr, "WARNING: %d clients failed to connect: %v\n", de, msgs)
	}

	rep := &WorkloadReport{
		Clients:    cfg.Clients,
		Iterations: cfg.Iters,
		DurationMS: float64(wall.Microseconds()) / 1000.0,
		ByKind:     make(map[string]KindStat),
	}

	allSamples := []float64{}
	for _, kind := range []string{"begin", "write", "commit", "read"} {
		p50, p95, p99, max, n, errs := qs.Percentiles(kind)
		rep.ByKind[kind] = KindStat{Count: n, Errors: errs, P50MS: p50, P95MS: p95, P99MS: p99, MaxMS: max}
		rep.TotalQueries += int64(n) + errs
		rep.Errors += errs
		qs.mu.Lock()
		allSamples = append(allSamples, qs.samples[kind]...)
		if len(qs.errMsgs) > 0 && len(rep.ErrorSamples) < 20 {
			rep.ErrorSamples = append(rep.ErrorSamples, qs.errMsgs...)
		}
		qs.mu.Unlock()
	}
	if len(allSamples) > 0 {
		sort.Float64s(allSamples)
		rep.All = KindStat{
			Count: len(allSamples),
			P50MS: percentile(allSamples, 0.50),
			P95MS: percentile(allSamples, 0.95),
			P99MS: percentile(allSamples, 0.99),
			MaxMS: allSamples[len(allSamples)-1],
		}
	}
	rep.Errors += dialErrors.Load()
	return rep, nil
}

// FloodReport summarizes a continuous read-only flood used during kill and
// recovery tests.
type FloodReport struct {
	DurationS    float64       `json:"duration_s"`
	Queries      int64         `json:"queries"`
	Errors       int64         `json:"errors"`
	P95MS        float64       `json:"p95_ms"`
	P99MS        float64       `json:"p99_ms"`
	ErrorEventsS []float64     `json:"error_events_s,omitempty"`
	ErrorsBySec  map[int]int64 `json:"errors_by_sec,omitempty"`
}

// runReadFlood runs clients continuous SELECT queries for dur. The start
// barrier is released immediately; t0 is returned as the time the flood
// actually started (after barrier close).
func runReadFlood(addr string, clients int, dur, queryTO time.Duration) (*FloodReport, time.Time) {
	qs := newQuerySamples()
	errEvents := &eventLog{}
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	deadline := time.Now().Add(dur)
	t0 := time.Now()

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			cl, err := dialPG(addr, 10*time.Second)
			if err != nil {
				errEvents.add(0, err)
				return
			}
			defer cl.Close()
			q := "SELECT 1"
			for time.Now().Before(deadline) {
				d, err := cl.Query(q, queryTO)
				qs.record("read", d, err)
				if err != nil {
					errEvents.add(time.Since(t0).Seconds(), err)
					// Brief reconnect attempt so subsequent queries can
					// recover after a session-level failure.
					_ = cl.Close()
					if cl2, err := dialPG(addr, 2*time.Second); err == nil {
						cl = cl2
					} else {
						time.Sleep(20 * time.Millisecond)
					}
				}
			}
		}()
	}
	close(barrier)
	wg.Wait()

	_, p95, p99, _, n, errs := qs.Percentiles("read")
	evs := errEvents.snapshot()
	bySec := make(map[int]int64)
	for _, t := range evs {
		bySec[int(t)]++
	}
	return &FloodReport{
		DurationS:    dur.Seconds(),
		Queries:      int64(n),
		Errors:       errs,
		P95MS:        p95,
		P99MS:        p99,
		ErrorEventsS: evs,
		ErrorsBySec:  bySec,
	}, t0
}

type eventLog struct {
	mu     sync.Mutex
	events []float64
}

func (e *eventLog) add(at float64, _ error) {
	e.mu.Lock()
	e.events = append(e.events, at)
	e.mu.Unlock()
}

func (e *eventLog) snapshot() []float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]float64, len(e.events))
	copy(out, e.events)
	sort.Float64s(out)
	return out
}

func runLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	proxy := fs.String("proxy", "127.0.0.1:5432", "PgGate listen address")
	clients := fs.Int("clients", 200, "concurrent client connections")
	iters := fs.Int("iters", 500, "rounds per client")
	timeout := fs.Duration("query-timeout", 10*time.Second, "per-query timeout")
	out := fs.String("out", "", "write JSON report to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rep, err := runMixedWorkload(MixedConfig{
		ProxyAddr: *proxy, Clients: *clients, Iters: *iters, QueryTO: *timeout,
	})
	if err != nil {
		return err
	}
	printReport(rep)
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return err
		}
		fmt.Printf("report written to %s\n", *out)
	}
	return nil
}

func printReport(r *WorkloadReport) {
	fmt.Printf("\n=== Mixed workload: %d clients x %d rounds (%.0f ms) ===\n", r.Clients, r.Iterations, r.DurationMS)
	fmt.Printf("%-8s %10s %8s %8s %8s %8s %8s\n", "kind", "count", "errors", "p50ms", "p95ms", "p99ms", "maxms")
	for _, k := range []string{"begin", "write", "commit", "read"} {
		s := r.ByKind[k]
		fmt.Printf("%-8s %10d %8d %8.3f %8.3f %8.3f %8.3f\n", k, s.Count, s.Errors, s.P50MS, s.P95MS, s.P99MS, s.MaxMS)
	}
	fmt.Printf("%-8s %10d %8d %8.3f %8.3f %8.3f %8.3f\n", "ALL", r.All.Count, r.Errors, r.All.P50MS, r.All.P95MS, r.All.P99MS, r.All.MaxMS)
	if len(r.ErrorSamples) > 0 {
		fmt.Println("sample errors:")
		for _, e := range r.ErrorSamples {
			fmt.Println("  -", e)
		}
	}
}
