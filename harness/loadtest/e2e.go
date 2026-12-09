package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/user/pggate/internal/testpg"
)

type e2eResult struct {
	StartedAt       time.Time        `json:"started_at"`
	Repo            string           `json:"repo"`
	Config          string           `json:"config"`
	ProxyLog        string           `json:"proxy_log"`
	Topology        string           `json:"topology"`
	Steady          *WorkloadReport  `json:"steady"`
	MockStatsSteady map[string]Stats `json:"mock_stats_steady"`
	RoutingRatio    float64          `json:"replica_read_ratio"`
	Leak            leakResult       `json:"leak"`
	Kill            killResult       `json:"kill_convergence"`
	Recovery        recoveryResult   `json:"recovery"`
	Pinning         pinningResult    `json:"pinning"`
	Thresholds      thresholds       `json:"thresholds"`
	Verdict         string           `json:"verdict"`
	FailedChecks    []string         `json:"failed_checks,omitempty"`
}

type Stats = testpg.Stats

type leakResult struct {
	SettledWithin5s  bool    `json:"settled_within_5s"`
	ProxyActiveAfter float64 `json:"proxy_active_checked_out"`
	MockActiveAfter  int64   `json:"mock_active_conns"`
	PoolCapacity     int     `json:"pool_capacity"`
	SettleSeconds    float64 `json:"settle_seconds"`
}

type killResult struct {
	KilledAddr            string       `json:"killed_addr"`
	HealthUnhealthyAfterS float64      `json:"health_unhealthy_after_s"`
	ConvergedWithin3s     bool         `json:"converged_within_3s"`
	QueriesToKilledAfter3 int64        `json:"queries_to_killed_after_convergence"`
	NoRoutingAfter3s      bool         `json:"no_routing_after_3s"`
	PostBurstErrors       int64        `json:"post_convergence_burst_errors"`
	Flood                 *FloodReport `json:"flood"`
	PrimaryReadDelta      int64        `json:"primary_read_delta"`
	SurvivorReadDelta     int64        `json:"survivor_read_delta"`
	KilledReadAtKill      int64        `json:"killed_read_at_kill"`
	KilledReadAtEnd       int64        `json:"killed_read_at_end"`
}

type recoveryResult struct {
	RevivedHealthyAfterS float64 `json:"revived_healthy_after_s"`
	RecoveredWithin10s   bool    `json:"recovered_within_10s"`
	ReplicaReadDelta     int64   `json:"replica_read_delta_after_revive"`
	ReceivesTraffic      bool    `json:"receives_traffic"`
}

type pinningResult struct {
	SetOnPrimary             bool  `json:"set_routed_primary"`
	PinnedReadsOnPrimary     int64 `json:"pinned_selects_on_primary"`
	PinnedReadsOnReplica     int64 `json:"pinned_selects_on_replica"`
	ResetOnPrimary           bool  `json:"reset_routed_primary"`
	AfterResetReadsOnReplica int64 `json:"after_reset_selects_on_replica"`
	TxnReadOnPrimary         int64 `json:"txn_inner_selects_on_primary"`
	PostCommitReadOnReplica  int64 `json:"post_commit_selects_on_replica"`
	TxnSameConn              bool  `json:"transaction_statements_same_conn"`
}

type thresholds struct {
	MinReplicaRatio  float64 `json:"min_replica_ratio"`
	MaxP95MS         float64 `json:"max_p95_ms"`
	MaxP99MS         float64 `json:"max_p99_ms"`
	MaxKillConvergeS float64 `json:"max_kill_converge_s"`
	MaxLeakS         float64 `json:"max_leak_settle_s"`
}

func runE2E(args []string) error {
	fs := flag.NewFlagSet("e2e", flag.ExitOnError)
	clients := fs.Int("clients", 200, "concurrent clients")
	iters := fs.Int("iters", 500, "rounds per client")
	replicaCount := fs.Int("replicas", 1, "number of mock replicas")
	repoFlag := fs.String("repo", "", "repository root (default: auto-detect from cwd)")
	binaryFlag := fs.String("binary", "", "use an existing pggate binary instead of building")
	out := fs.String("out", "loadtest-result.json", "write JSON result here")
	keep := fs.Bool("keep", false, "keep temporary config/log directory")
	poolPrimary := fs.Int("primary-size", 10, "primary pool size in generated config")
	poolReplica := fs.Int("replica-size", 20, "replica pool size in generated config")
	if err := fs.Parse(args); err != nil {
		return err
	}

	repo := *repoFlag
	if repo == "" {
		var err error
		repo, err = findRepoRoot()
		if err != nil {
			return err
		}
	}
	repo, _ = filepath.Abs(repo)

	workdir, err := os.MkdirTemp("", "pggate-e2e-*")
	if err != nil {
		return err
	}
	if *keep {
		fmt.Println("keeping workdir:", workdir)
	} else {
		defer os.RemoveAll(workdir)
	}

	res := &e2eResult{
		StartedAt: time.Now(),
		Repo:      repo,
		Topology:  fmt.Sprintf("primary + %d replica(s); clients=%d iters=%d", *replicaCount, *clients, *iters),
		Thresholds: thresholds{
			MinReplicaRatio: 0.90, MaxP95MS: 200, MaxP99MS: 500,
			MaxKillConvergeS: 3, MaxLeakS: 5,
		},
	}

	// --- Start mock backends (in-process) ---
	primary, err := testpg.New("primary", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("start mock primary: %w", err)
	}
	defer primary.Close()
	var replicas []*testpg.Server
	for i := 0; i < *replicaCount; i++ {
		r, err := testpg.New(fmt.Sprintf("replica-%d", i+1), "127.0.0.1:0")
		if err != nil {
			return fmt.Errorf("start mock replica %d: %w", i+1, err)
		}
		defer r.Close()
		replicas = append(replicas, r)
	}

	proxyAddr := freeAddr()
	metricsAddr := freeAddr()
	cfgPath := filepath.Join(workdir, "config.yaml")
	res.Config = cfgPath
	logPath := filepath.Join(workdir, "pggate.log")
	res.ProxyLog = logPath

	cfgYAML := buildE2EConfig(proxyAddr, metricsAddr, primary.Addr(), replicaAddrs(replicas), *poolPrimary, *poolReplica)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o644); err != nil {
		return err
	}

	// --- Build (or locate) the real pggate binary ---
	binPath := *binaryFlag
	if binPath == "" {
		binName := "pggate"
		if runtime.GOOS == "windows" {
			binName = "pggate.exe"
		}
		binPath = filepath.Join(workdir, binName)
		fmt.Println("building pggate from", repo)
		buildCmd := exec.Command("go", "build", "-o", binPath, "./cmd/pggate")
		buildCmd.Dir = repo
		buildCmd.Env = goBuildEnv()
		var buildOut strings.Builder
		buildCmd.Stdout = &buildOut
		buildCmd.Stderr = &buildOut
		if err := buildCmd.Run(); err != nil {
			return fmt.Errorf("go build pggate failed: %w\n%s", err, buildOut.String())
		}
	}

	// --- Launch the proxy ---
	logf, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer logf.Close()
	pgCmd := exec.Command(binPath, "-config", cfgPath)
	pgCmd.Dir = repo
	pgCmd.Stdout = logf
	pgCmd.Stderr = logf
	if err := pgCmd.Start(); err != nil {
		return fmt.Errorf("start pggate: %w", err)
	}
	defer func() {
		_ = pgCmd.Process.Kill()
		_, _ = pgCmd.Process.Wait()
	}()

	if err := waitMetricsUp(metricsAddr, 30*time.Second); err != nil {
		tail, _ := os.ReadFile(logPath)
		return fmt.Errorf("%w\n--- proxy log tail ---\n%s", err, tailTail(string(tail), 3000))
	}
	if err := waitTCP(proxyAddr, 10*time.Second); err != nil {
		return err
	}
	fmt.Println("pggate is up:", proxyAddr, "metrics:", metricsAddr)

	// ================= Phase 1: steady mixed load =================
	fmt.Printf("\n[phase1] steady workload %d clients x %d rounds ...\n", *clients, *iters)
	steady, err := runMixedWorkload(MixedConfig{
		ProxyAddr: proxyAddr, Clients: *clients, Iters: *iters, QueryTO: 15 * time.Second,
	})
	if err != nil {
		return err
	}
	res.Steady = steady

	// Give the proxy a moment to flush metrics/release.
	time.Sleep(500 * time.Millisecond)
	pStats := primary.Stats()
	rStats := make([]testpg.Stats, len(replicas))
	for i, r := range replicas {
		rStats[i] = r.Stats()
	}
	res.MockStatsSteady = map[string]Stats{primary.Name(): pStats}
	for i, st := range rStats {
		res.MockStatsSteady[replicas[i].Name()] = st
	}
	var totalReads, replicaReads int64
	totalReads += pStats.Read
	for _, st := range rStats {
		totalReads += st.Read
		replicaReads += st.Read
	}
	if totalReads > 0 {
		res.RoutingRatio = float64(replicaReads) / float64(totalReads)
	}
	fmt.Printf("[phase1] SELECTs: total=%d on replicas=%d ratio=%.4f (primary reads=%d)\n",
		totalReads, replicaReads, res.RoutingRatio, pStats.Read)
	fmt.Printf("[phase1] ALL p50=%.3f p95=%.3f p99=%.3f max=%.3f ms errors=%d\n",
		steady.All.P50MS, steady.All.P95MS, steady.All.P99MS, steady.All.MaxMS, steady.Errors)

	// ================= Leak check (within 5s) =================
	res.Leak = checkLeak(metricsAddr, primary, replicas, *poolPrimary, *poolReplica)
	fmt.Printf("[leak] settled=%v after=%.2fs proxy_active=%.0f mock_active=%d capacity=%d\n",
		res.Leak.SettledWithin5s, res.Leak.SettleSeconds, res.Leak.ProxyActiveAfter,
		res.Leak.MockActiveAfter, res.Leak.PoolCapacity)

	// ================= Phase 2: replica kill convergence =================
	killed := replicas[0]
	killedAddr := killed.Addr()
	kill := killPhase(metricsAddr, proxyAddr, primary, replicas, killed)
	res.Kill = kill
	fmt.Printf("[kill] replica %s unhealthy gauge after %.3fs (limit 3s); converged=%v\n",
		killedAddr, kill.HealthUnhealthyAfterS, kill.ConvergedWithin3s)
	if kill.Flood != nil {
		fmt.Printf("[kill] flood queries=%d errors=%d p95=%.3f p99=%.3f; primaryReadDelta=%d survivorReadDelta=%d\n",
			kill.Flood.Queries, kill.Flood.Errors, kill.Flood.P95MS, kill.Flood.P99MS,
			kill.PrimaryReadDelta, kill.SurvivorReadDelta)
	}
	fmt.Printf("[kill] dispatches to killed replica in window 3-6s after kill: %d (noRouting=%v)\n",
		kill.QueriesToKilledAfter3, kill.NoRoutingAfter3s)

	// ================= Phase 3: recovery =================
	rec := recoveryPhase(metricsAddr, proxyAddr, killed)
	res.Recovery = rec
	fmt.Printf("[recovery] revived healthy after %.3fs (limit 10s); traffic delta=%d receives=%v\n",
		rec.RevivedHealthyAfterS, rec.ReplicaReadDelta, rec.ReceivesTraffic)

	// ================= Phase 4: pinning semantics =================
	res.Pinning = pinningPhase(proxyAddr, primary, replicas)
	fmt.Printf("[pin] SET->primary=%v pinned reads primary=%d replica=%d; RESET->primary=%v post-reset replica=%d\n",
		res.Pinning.SetOnPrimary, res.Pinning.PinnedReadsOnPrimary, res.Pinning.PinnedReadsOnReplica,
		res.Pinning.ResetOnPrimary, res.Pinning.AfterResetReadsOnReplica)
	fmt.Printf("[pin] in-txn SELECT on primary=%d; post-commit SELECT on replica=%d; txn same-conn=%v\n",
		res.Pinning.TxnReadOnPrimary, res.Pinning.PostCommitReadOnReplica, res.Pinning.TxnSameConn)

	// ================= Verdict =================
	if res.RoutingRatio < res.Thresholds.MinReplicaRatio {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("replica read ratio %.4f < %.2f", res.RoutingRatio, res.Thresholds.MinReplicaRatio))
	}
	if steady.All.P95MS > res.Thresholds.MaxP95MS {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("P95 %.2fms > %.0fms", steady.All.P95MS, res.Thresholds.MaxP95MS))
	}
	if steady.All.P99MS > res.Thresholds.MaxP99MS {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("P99 %.2fms > %.0fms", steady.All.P99MS, res.Thresholds.MaxP99MS))
	}
	if steady.Errors > 0 {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("steady workload had %d client-visible errors", steady.Errors))
	}
	if !res.Leak.SettledWithin5s {
		res.FailedChecks = append(res.FailedChecks, "connections did not settle within pool capacity within 5s")
	}
	if !res.Kill.ConvergedWithin3s {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("killed replica still routable/healthy after 3s (%.3fs)", res.Kill.HealthUnhealthyAfterS))
	}
	if !res.Kill.NoRoutingAfter3s {
		res.FailedChecks = append(res.FailedChecks, "requests still dispatched to killed replica after the 3s convergence window")
	}
	if res.Kill.PostBurstErrors > 0 {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("post-convergence read burst had %d errors", res.Kill.PostBurstErrors))
	}
	if kill.Flood != nil && kill.Flood.Errors > int64(*clients)*2 {
		res.FailedChecks = append(res.FailedChecks, fmt.Sprintf("failover flood saw %d errors", kill.Flood.Errors))
	}
	if !res.Recovery.RecoveredWithin10s || !res.Recovery.ReceivesTraffic {
		res.FailedChecks = append(res.FailedChecks, "replica did not recover and resume traffic within 10s")
	}
	if !res.Pinning.SetOnPrimary || res.Pinning.PinnedReadsOnReplica > 0 {
		res.FailedChecks = append(res.FailedChecks, "session variables did not pin reads to primary")
	}
	if res.Pinning.AfterResetReadsOnReplica < 10 {
		res.FailedChecks = append(res.FailedChecks, "reads did not return to replica after RESET")
	}
	if res.Pinning.TxnReadOnPrimary < 1 || !res.Pinning.TxnSameConn {
		res.FailedChecks = append(res.FailedChecks, "transaction statements were not kept on one primary connection")
	}

	if len(res.FailedChecks) == 0 {
		res.Verdict = "PASS"
	} else {
		res.Verdict = "FAIL"
	}

	b, _ := json.MarshalIndent(res, "", "  ")
	if err := os.WriteFile(*out, b, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "write result:", err)
	}
	fmt.Printf("\n================ VERDICT: %s ================\n", res.Verdict)
	if len(res.FailedChecks) > 0 {
		for _, f := range res.FailedChecks {
			fmt.Println("  FAIL:", f)
		}
		fmt.Printf("full report: %s\n", *out)
		return fmt.Errorf("acceptance checks failed: %d", len(res.FailedChecks))
	}
	fmt.Printf("all acceptance thresholds met. report: %s\n", *out)
	return nil
}

func replicaAddrs(rs []*testpg.Server) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Addr()
	}
	return out
}

func buildE2EConfig(proxyAddr, metricsAddr, primaryAddr string, replicaAddrs []string, primarySize, replicaSize int) string {
	var b strings.Builder
	fmt.Fprintf(&b, `# Generated by harness/loadtest e2e — do not edit.
listener:
  address: %q
  max_connections: 1000
  read_timeout: 60s
  write_timeout: 60s

backend:
  primary:
    address: %q
  replicas:
`, proxyAddr, primaryAddr)
	for _, a := range replicaAddrs {
		fmt.Fprintf(&b, "    - address: %q\n", a)
	}
	fmt.Fprintf(&b, `
pool:
  primary_size: %d
  replica_size: %d
  idle_timeout: 10s
  cleanup_interval: 1s
  query_timeout: 15s
  acquire_timeout: 5s
  health_check_interval: 1s
  health_check_timeout: 1s
  max_replica_lag: 0

tls:
  enabled: false

metrics:
  address: %q

logging:
  level: "warn"
  format: "text"

rate_limit:
  enabled: false
`, primarySize, replicaSize, metricsAddr)
	return b.String()
}

func freeAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func waitTCP(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return nil
		}
		last = err
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("tcp %s not reachable: %w", addr, last)
}

func listenTCP(addr string) (net.Listener, error) {
	return net.Listen("tcp", addr)
}

func findRepoRoot() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := wd
	for {
		if data, err := os.ReadFile(filepath.Join(dir, "go.mod")); err == nil && strings.Contains(string(data), "module github.com/user/pggate") {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("could not find pggate repo root from %s", wd)
}

// goBuildEnv returns the current environment plus a usable module cache when
// the harness runs under a redirected/empty USERPROFILE (as the evaluation
// workbench does). It probes the default location and any Windows user
// profile that already has the required modules cached.
func goBuildEnv() []string {
	env := os.Environ()
	if _, ok := os.LookupEnv("GOMODCACHE"); ok {
		return env
	}
	candidates := []string{defaultGoModCache()}
	if runtime.GOOS == "windows" {
		if matches, err := filepath.Glob(`C:\Users\*\go\pkg\mod`); err == nil {
			candidates = append(candidates, matches...)
		}
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(c, "github.com", "pganalyze")); err == nil {
			env = append(env, "GOMODCACHE="+c, "GOPROXY=off")
			return env
		}
	}
	return env
}

func defaultGoModCache() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, "go", "pkg", "mod")
}

func tailTail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
