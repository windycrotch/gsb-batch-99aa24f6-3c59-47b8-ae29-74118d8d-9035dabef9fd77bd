package server

// Acceptance tests for the pm supervisor reliability contract (task UID
// 79083, checks A1-A9). Every scenario launches REAL child processes: the
// helper modes re-execute this test binary (the standard Go "real subprocess"
// pattern), while the large process pools use the platform's native long-sleep
// command. The isolator is a no-op here because process-group / job-object
// control is the production code under test and is exercised for real; cgroup
// / systemd isolation is covered by the pre-existing child_test.go suite.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fastcat.org/go/gdev/addons/pm/api"
	"fastcat.org/go/gdev/lib/sys"
)

const (
	gsbHelperModeEnv    = "GSB_PM_HELPER_MODE"
	gsbHelperGateEnv    = "GSB_PM_HELPER_GATE"
	gsbHelperPidfileEnv = "GSB_PM_HELPER_PIDFILE"
	gsbHelperRunRegex   = "^TestGsbAcceptanceHelper$"
)

// noopIsolator keeps these tests independent of cgroups/systemd availability.
type noopIsolator struct{}

func (noopIsolator) Isolate(context.Context, string, int) (string, error) {
	return "", nil
}
func (noopIsolator) Cleanup(context.Context, string) error { return nil }
func (noopIsolator) EnableUsage(context.Context) error     { return nil }
func (noopIsolator) Usage(context.Context, string) (sys.IsolateUsage, error) {
	return sys.IsolateUsage{}, nil
}

// TestGsbAcceptanceHelper is the real child-process entry point. When re-exec'd
// with GSB_PM_HELPER_MODE set it behaves according to the mode; under a normal
// `go test` invocation (no env) it is a no-op.
func TestGsbAcceptanceHelper(t *testing.T) {
	mode := os.Getenv(gsbHelperModeEnv)
	if mode == "" {
		return
	}
	switch mode {
	case "exit0":
		os.Exit(0)
	case "exit1":
		os.Exit(1)
	case "sleep":
		if pf := os.Getenv(gsbHelperPidfileEnv); pf != "" {
			_ = os.WriteFile(pf, []byte(strconv.Itoa(os.Getpid())), 0o644)
		}
		time.Sleep(time.Hour)
	case "gate":
		if _, err := os.Stat(os.Getenv(gsbHelperGateEnv)); err == nil {
			time.Sleep(time.Hour)
		}
		os.Exit(1)
	case "tree":
		// Spawn a real grandchild in sleep mode; process-group / job cleanup
		// must take both down.
		grandEnv := gsbEnvWithoutGsbKeys()
		grandEnv = append(grandEnv,
			gsbHelperModeEnv+"=sleep",
			gsbHelperPidfileEnv+"="+os.Getenv(gsbHelperPidfileEnv),
		)
		cmd := exec.Command(os.Args[0], "-test.run="+gsbHelperRunRegex, "-test.count=1")
		cmd.Env = grandEnv
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			os.Exit(2)
		}
		_ = cmd.Wait()
		time.Sleep(time.Hour)
	default:
		os.Exit(3)
	}
}

func gsbEnvWithoutGsbKeys() []string {
	out := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GSB_PM_HELPER_") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// gsbHelperExec builds an Exec that runs this test binary in helper mode.
func gsbHelperExec(mode string, extra map[string]string, logfile string) api.Exec {
	env := map[string]string{gsbHelperModeEnv: mode}
	for k, v := range extra {
		env[k] = v
	}
	return api.Exec{
		Cmd:     os.Args[0],
		Args:    []string{"-test.run=" + gsbHelperRunRegex, "-test.count=1"},
		Env:     env,
		Logfile: logfile,
	}
}

// gsbLongSleepExec is a lightweight, platform-native long-running process for
// the large process pools.
func gsbLongSleepExec(logfile string) api.Exec {
	if runtime.GOOS == "windows" {
		return api.Exec{
			Cmd:     "ping",
			Args:    []string{"-n", "3600", "127.0.0.1"},
			Logfile: logfile,
		}
	}
	return api.Exec{Cmd: "sleep", Args: []string{"3600"}, Logfile: logfile}
}

func gsbNewDaemon(t *testing.T) *daemon {
	t.Helper()
	d := &daemon{
		children: make(map[string]*child),
		isolator: noopIsolator{},
		termDone: make(chan struct{}),
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		_ = d.Terminate(ctx)
	})
	return d
}

func gsbNewHTTPServer(t *testing.T, d *daemon) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(NewHTTPMux(d))
	t.Cleanup(srv.Close)
	return srv
}

func gsbWaitUntil(t *testing.T, timeout, interval time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(interval)
	}
	require.True(t, fn(), "condition not met within %s: %s", timeout, msg)
}

func gsbHTTPDo(t *testing.T, client *http.Client, method, url string, body any) (int, []byte, error) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func gsbHTTPRequest(t *testing.T, client *http.Client, method, url string, body any) (int, []byte) {
	t.Helper()
	code, data, err := gsbHTTPDo(t, client, method, url, body)
	require.NoError(t, err)
	return code, data
}

func gsbDecodeChild(t *testing.T, data []byte) api.ChildWithStatus {
	t.Helper()
	var cs api.ChildWithStatus
	require.NoError(t, json.Unmarshal(data, &cs))
	return cs
}

func gsbGetStatus(t *testing.T, client *http.Client, base, name string) api.ChildStatus {
	t.Helper()
	code, data := gsbHTTPRequest(t, client, http.MethodGet,
		base+"/child/"+name, nil)
	require.Equal(t, http.StatusOK, code, "GET /child/%s: %s", name, string(data))
	return gsbDecodeChild(t, data).Status
}

func gsbPutChild(t *testing.T, client *http.Client, base string, ch api.Child) {
	t.Helper()
	code, data := gsbHTTPRequest(t, client, http.MethodPut, base+"/child", ch)
	require.Equal(t, http.StatusOK, code, "PUT /child %s: %s", ch.Name, string(data))
}

func gsbStartHTTP(t *testing.T, client *http.Client, base, name string) api.ChildStatus {
	t.Helper()
	code, data := gsbHTTPRequest(t, client, http.MethodPost,
		base+"/child/"+name+"/start", nil)
	require.Equal(t, http.StatusOK, code, "start %s: %s", name, string(data))
	return gsbDecodeChild(t, data).Status
}

func gsbStopHTTP(t *testing.T, client *http.Client, base, name string) (int, api.ChildStatus, time.Duration) {
	t.Helper()
	start := time.Now()
	code, data := gsbHTTPRequest(t, client, http.MethodPost,
		base+"/child/"+name+"/stop", nil)
	elapsed := time.Since(start)
	var st api.ChildStatus
	if code == http.StatusOK {
		st = gsbDecodeChild(t, data).Status
	}
	return code, st, elapsed
}

func gsbWaitState(t *testing.T, c *child, want func(api.ChildStatus) bool, timeout time.Duration, msg string) api.ChildStatus {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var s api.ChildStatus
	for time.Now().Before(deadline) {
		s = c.Status()
		if want(s) {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	require.True(t, want(c.Status()), "state condition not met: %s; last=%+v", msg, c.Status())
	return c.Status()
}

func gsbP95(d []time.Duration) time.Duration { return gsbPercentile(d, 0.95) }
func gsbP99(d []time.Duration) time.Duration { return gsbPercentile(d, 0.99) }

func gsbPercentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sorted := slices.Clone(d)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// gsbStartActor runs the manager and drives the initial ping/start handshake
// exactly like the existing white-box tests.
func gsbStartActor(t *testing.T, c *child) {
	t.Helper()
	go c.run()
	c.cmds <- childPing
	c.cmds <- childStart
	c.cmds <- childPing
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = c.stopAndWait(ctx)
		_ = c.deleteAndWait(ctx)
	})
}

// A1: a child that keeps failing reaches the cap and stays in a terminal
// error state with no further restarts.
func TestGsbAcceptanceA1_RestartCapTerminal(t *testing.T) {
	dir := t.TempDir()
	def := api.Child{
		Name: "gsb-a1-crash",
		Main: gsbHelperExec("exit1", nil, filepath.Join(dir, "a1.log")),
	}
	c := newChild(def, noopIsolator{})
	c.restartDelay = 5 * time.Millisecond
	c.maxRestarts = 3
	c.stableRunDelay = time.Hour // never reset in this crash loop
	gsbStartActor(t, c)

	s := gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.RestartExhausted },
		5*time.Second, "restart exhausted")
	assert.Equal(t, api.ChildError, s.State)
	assert.Equal(t, 3, s.RestartCount)
	assert.Equal(t, 3, s.RestartLimit)
	assert.False(t, s.Restarting)
	assert.Contains(t, s.Reason, "restart limit reached")

	// Well past several restart intervals, the terminal state and counter must
	// be stable and no new restart must happen.
	time.Sleep(300 * time.Millisecond)
	s2 := c.Status()
	assert.True(t, s2.RestartExhausted)
	assert.Equal(t, api.ChildError, s2.State)
	assert.Equal(t, s.RestartCount, s2.RestartCount, "counter must not advance after cap")
	assert.False(t, s2.Restarting)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stopped, err := c.stopAndWait(ctx)
	require.NoError(t, err)
	assert.Equal(t, api.ChildStopped, stopped.State)
	require.NoError(t, c.deleteAndWait(ctx))
}

// A1 over the real HTTP API with the JSON tuning knobs.
func TestGsbAcceptanceA1_HTTPRestartCap(t *testing.T) {
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()

	gsbPutChild(t, client, base, api.Child{
		Name:           "gsb-a1-http",
		Main:           gsbHelperExec("exit1", nil, filepath.Join(dir, "a1-http.log")),
		RestartLimit:   3,
		RestartDelayMs: 5,
	})
	gsbStartHTTP(t, client, base, "gsb-a1-http")

	gsbWaitUntil(t, 5*time.Second, 2*time.Millisecond, func() bool {
		return gsbGetStatus(t, client, base, "gsb-a1-http").RestartExhausted
	}, "http restart exhausted")
	s := gsbGetStatus(t, client, base, "gsb-a1-http")
	assert.Equal(t, api.ChildError, s.State)
	assert.Equal(t, 3, s.RestartCount)

	time.Sleep(200 * time.Millisecond)
	s2 := gsbGetStatus(t, client, base, "gsb-a1-http")
	assert.Equal(t, 3, s2.RestartCount)
	assert.True(t, s2.RestartExhausted)
}

// A2: an explicit Start from the terminal state resets the count and the
// child runs through the cap again.
func TestGsbAcceptanceA2_ExplicitStartResetsCount(t *testing.T) {
	dir := t.TempDir()
	def := api.Child{
		Name: "gsb-a2",
		Main: gsbHelperExec("exit1", nil, filepath.Join(dir, "a2.log")),
	}
	c := newChild(def, noopIsolator{})
	c.restartDelay = 100 * time.Millisecond
	c.maxRestarts = 2
	c.stableRunDelay = time.Hour
	gsbStartActor(t, c)

	gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.RestartExhausted },
		5*time.Second, "first exhaustion")
	require.Equal(t, 2, c.Status().RestartCount)

	// Explicit start from the terminal state.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.True(t, c.sendCmd(ctx, childStart))
	require.True(t, c.sendCmd(ctx, childPing))

	// First failure of the new streak must be observed in the waiting window
	// with a reset counter.
	s := gsbWaitState(t, c, func(s api.ChildStatus) bool {
		return s.Restarting && s.RestartCount == 1 && !s.RestartExhausted
	}, 3*time.Second, "new streak after explicit start")
	assert.Equal(t, 2, s.RestartLimit)

	// The new streak reaches the cap again.
	gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.RestartExhausted },
		5*time.Second, "second exhaustion")
	assert.Equal(t, 2, c.Status().RestartCount)

	_, err := c.stopAndWait(ctx)
	require.NoError(t, err)
	_ = c.deleteAndWait(ctx)
}

// A3: a stop arriving inside the restart-wait window cancels the pending
// restart and the child stays stopped even after the old delay elapses.
func TestGsbAcceptanceA3_StopDuringRestartWait(t *testing.T) {
	dir := t.TempDir()
	def := api.Child{
		Name: "gsb-a3",
		Main: gsbHelperExec("exit1", nil, filepath.Join(dir, "a3.log")),
	}
	c := newChild(def, noopIsolator{})
	c.restartDelay = 2 * time.Second
	c.maxRestarts = 10
	c.stableRunDelay = time.Hour
	gsbStartActor(t, c)

	s := gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.Restarting },
		5*time.Second, "restart wait window")
	assert.Equal(t, api.ChildError, s.State)
	assert.Equal(t, 1, s.RestartCount)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stopStart := time.Now()
	stopped, err := c.stopAndWait(ctx)
	stopLatency := time.Since(stopStart)
	require.NoError(t, err)
	assert.Equal(t, api.ChildStopped, stopped.State)
	assert.Less(t, stopLatency, 2*time.Second, "white-box stop latency")

	// Wait out the full pending restart delay plus margin. The old code would
	// have fired the stale restart here and resurrected the child.
	time.Sleep(2300 * time.Millisecond)
	final := c.Status()
	assert.Equal(t, api.ChildStopped, final.State, "must not be resurrected after stop")
	assert.False(t, final.Restarting)
	assert.False(t, final.RestartExhausted)

	require.NoError(t, c.deleteAndWait(ctx))
}

// A4: concurrent duplicate stops and stop/delete races are idempotent, return
// no 5xx, and leave no live process.
func TestGsbAcceptanceA4_ConcurrentStopDeleteIdempotent(t *testing.T) {
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()

	gsbPutChild(t, client, base, api.Child{
		Name: "gsb-a4",
		Main: gsbHelperExec("sleep", nil, filepath.Join(dir, "a4.log")),
	})
	gsbStartHTTP(t, client, base, "gsb-a4")
	gsbWaitUntil(t, 5*time.Second, 2*time.Millisecond, func() bool {
		return gsbGetStatus(t, client, base, "gsb-a4").State == api.ChildRunning
	}, "a4 running")
	rootPid := gsbGetStatus(t, client, base, "gsb-a4").Main.Pid
	require.Greater(t, rootPid, 0)
	require.True(t, processAlive(rootPid))

	var wg sync.WaitGroup
	var mu sync.Mutex
	var codes []int
	var reqErrs []error
	record := func(code int, err error) {
		mu.Lock()
		defer mu.Unlock()
		codes = append(codes, code)
		if err != nil {
			reqErrs = append(reqErrs, err)
		}
	}
	stopOnce := func() {
		defer wg.Done()
		code, _, err := gsbHTTPDo(t, client, http.MethodPost, base+"/child/gsb-a4/stop", nil)
		record(code, err)
	}
	deleteOnce := func() {
		defer wg.Done()
		code, _, err := gsbHTTPDo(t, client, http.MethodDelete, base+"/child/gsb-a4", nil)
		record(code, err)
	}
	// 8 concurrent stops
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go stopOnce()
	}
	// 6 concurrent deletes
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go deleteOnce()
	}
	// 4 more stops racing the deletes
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go stopOnce()
	}
	wg.Wait()

	assert.Empty(t, reqErrs)
	for _, code := range codes {
		assert.Less(t, code, http.StatusInternalServerError, "concurrent op returned 5xx: %d", code)
	}

	// The child definition is gone (idempotent delete converged).
	gsbWaitUntil(t, 5*time.Second, 5*time.Millisecond, func() bool {
		code, _ := gsbHTTPRequest(t, client, http.MethodGet, base+"/child/gsb-a4", nil)
		return code == http.StatusNotFound
	}, "a4 removed")

	// No residual process.
	gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool {
		return !processAlive(rootPid)
	}, "a4 root pid exited")
}

// A4 duplicate-stop variant: many concurrent stops on one running child all
// succeed and converge on stopped.
func TestGsbAcceptanceA4_DuplicateStops(t *testing.T) {
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()
	name := "gsb-a4-dup"

	gsbPutChild(t, client, base, api.Child{
		Name: name,
		Main: gsbHelperExec("sleep", nil, filepath.Join(dir, name+".log")),
	})
	gsbStartHTTP(t, client, base, name)
	gsbWaitUntil(t, 5*time.Second, 2*time.Millisecond, func() bool {
		return gsbGetStatus(t, client, base, name).State == api.ChildRunning
	}, "dup running")
	pid := gsbGetStatus(t, client, base, name).Main.Pid

	var wg sync.WaitGroup
	codes := make(chan int, 16)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _ := gsbHTTPRequest(t, client, http.MethodPost, base+"/child/"+name+"/stop", nil)
			codes <- code
		}()
	}
	wg.Wait()
	close(codes)
	for code := range codes {
		assert.Equal(t, http.StatusOK, code)
	}
	st := gsbGetStatus(t, client, base, name)
	assert.Equal(t, api.ChildStopped, st.State)
	gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool { return !processAlive(pid) }, "dup pid dead")

	code, _ := gsbHTTPRequest(t, client, http.MethodDelete, base+"/child/"+name, nil)
	assert.Equal(t, http.StatusOK, code)
}

// Tree cleanup: stopping a child takes down a spawned grandchild too
// (process group on Unix, job object on Windows).
func TestGsbAcceptance_TreeCleanup(t *testing.T) {
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()
	grandPidfile := filepath.Join(dir, "grand.pid")
	name := "gsb-tree"

	gsbPutChild(t, client, base, api.Child{
		Name: name,
		Main: gsbHelperExec("tree", map[string]string{
			gsbHelperPidfileEnv: grandPidfile,
		}, filepath.Join(dir, "tree.log")),
	})
	gsbStartHTTP(t, client, base, name)

	var grandPid int
	gsbWaitUntil(t, 5*time.Second, 5*time.Millisecond, func() bool {
		b, err := os.ReadFile(grandPidfile)
		if err != nil {
			return false
		}
		grandPid, _ = strconv.Atoi(strings.TrimSpace(string(b)))
		return grandPid > 0
	}, "grandchild pidfile")
	rootPid := gsbGetStatus(t, client, base, name).Main.Pid
	require.Greater(t, rootPid, 0)
	require.Greater(t, grandPid, 0)
	require.True(t, processAlive(rootPid))
	require.True(t, processAlive(grandPid))

	code, st, _ := gsbStopHTTP(t, client, base, name)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, api.ChildStopped, st.State)

	gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool {
		return !processAlive(rootPid) && !processAlive(grandPid)
	}, "whole tree exited")

	delCode, _ := gsbHTTPRequest(t, client, http.MethodDelete, base+"/child/"+name, nil)
	assert.Equal(t, http.StatusOK, delCode)
}

// A5: 50 registered processes, 50 concurrent pollers of single-child status;
// P95 must be <= 50ms.
func TestGsbAcceptanceA5_StatusQueryP95(t *testing.T) {
	if testing.Short() {
		t.Skip("performance scenario")
	}
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()

	const n = 50
	for i := 0; i < n; i++ {
		name := fmtName("gsb-a5", i)
		gsbPutChild(t, client, base, api.Child{
			Name: name,
			Main: gsbLongSleepExec(filepath.Join(dir, name+".log")),
		})
		gsbStartHTTP(t, client, base, name)
	}
	gsbWaitUntil(t, 15*time.Second, 10*time.Millisecond, func() bool {
		summary, err := d.Summary(context.Background())
		require.NoError(t, err)
		running := 0
		for _, cs := range summary {
			if strings.HasPrefix(cs.Name, "gsb-a5-") && cs.State == api.ChildRunning {
				running++
			}
		}
		return running == n
	}, "all 50 running")

	names := make([]string, n)
	pids := make([]int, n)
	for i := range names {
		names[i] = fmtName("gsb-a5", i)
		pids[i] = gsbGetStatus(t, client, base, names[i]).Main.Pid
	}

	// warmup
	for i := 0; i < n; i++ {
		gsbGetStatus(t, client, base, names[i])
	}

	const rounds = 20
	var wg sync.WaitGroup
	var latMu sync.Mutex
	all := make([]time.Duration, 0, n*rounds)
	barrier := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-barrier
			samples := make([]time.Duration, 0, rounds)
			url := base + "/child/" + names[idx]
			for r := 0; r < rounds; r++ {
				start := time.Now()
				code, _, err := gsbHTTPDo(t, client, http.MethodGet, url, nil)
				samples = append(samples, time.Since(start))
				if err != nil || code != http.StatusOK {
					t.Errorf("poll %s round %d code=%d err=%v", names[idx], r, code, err)
					return
				}
			}
			latMu.Lock()
			all = append(all, samples...)
			latMu.Unlock()
		}(i)
	}
	close(barrier)
	wg.Wait()

	require.Len(t, all, n*rounds)
	p50 := gsbPercentile(all, 0.50)
	p95 := gsbP95(all)
	p99 := gsbP99(all)
	max := gsbPercentile(all, 1.0)
	t.Logf("A5 status query latencies: p50=%v p95=%v p99=%v max=%v (samples=%d)", p50, p95, p99, max, len(all))
	assert.LessOrEqual(t, p95, 50*time.Millisecond, "P95 status query budget")

	// Bulk shutdown cleans up the pool; then verify no pid survives.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, d.Terminate(ctx))
	for i, pid := range pids {
		gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool { return !processAlive(pid) },
			"a5 pid "+names[i])
	}
	d.mu.Lock()
	assert.Empty(t, d.children)
	d.mu.Unlock()
}

// A6: repeated stop of a process in its restart-wait window; P99 of the
// request-to-stopped latency must be <= 2s.
func TestGsbAcceptanceA6_StopDuringRestartP99(t *testing.T) {
	if testing.Short() {
		t.Skip("performance scenario")
	}
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()
	name := "gsb-a6"

	gsbPutChild(t, client, base, api.Child{
		Name:           name,
		Main:           gsbHelperExec("exit1", nil, filepath.Join(dir, name+".log")),
		RestartLimit:   100,
		RestartDelayMs: 1500,
	})

	const samples = 25
	latencies := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		gsbStartHTTP(t, client, base, name)
		gsbWaitUntil(t, 5*time.Second, 2*time.Millisecond, func() bool {
			return gsbGetStatus(t, client, base, name).Restarting
		}, "a6 restart window sample "+strconv.Itoa(i))

		code, st, elapsed := gsbStopHTTP(t, client, base, name)
		require.Equal(t, http.StatusOK, code, "sample %d", i)
		require.Equal(t, api.ChildStopped, st.State, "sample %d state", i)
		latencies = append(latencies, elapsed)
		assert.Less(t, elapsed, 2*time.Second, "sample %d stop latency %v", i, elapsed)
	}

	p99 := gsbP99(latencies)
	max := gsbPercentile(latencies, 1.0)
	t.Logf("A6 stop-during-restart latencies: p99=%v max=%v (samples=%d)", p99, max, samples)
	assert.LessOrEqual(t, p99, 2*time.Second, "P99 stop latency budget")

	// After the final canceled window, wait out a full delay and confirm no
	// resurrection.
	time.Sleep(1700 * time.Millisecond)
	st := gsbGetStatus(t, client, base, name)
	assert.Equal(t, api.ChildStopped, st.State)
	code, _ := gsbHTTPRequest(t, client, http.MethodDelete, base+"/child/"+name, nil)
	assert.Equal(t, http.StatusOK, code)
}

// A7: the real HTTP.Run shutdown path terminates all children (including ones
// mid-restart-wait) within 10s and the server/daemon exits.
func TestGsbAcceptanceA7_DaemonTerminateBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("stability scenario")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	d := gsbNewDaemon(t)
	h := &HTTP{
		Server:   &http.Server{Handler: NewHTTPMux(d)},
		Listener: l,
		daemon:   d,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- h.Run(ctx) }()

	base := "http://" + l.Addr().String()
	client := &http.Client{Timeout: 20 * time.Second}
	gsbWaitUntil(t, 5*time.Second, 5*time.Millisecond, func() bool {
		code, _ := gsbHTTPRequest(t, client, http.MethodGet, base+api.PathPing, nil)
		return code == http.StatusNoContent
	}, "pm http ready")

	dir := t.TempDir()
	const sleepers = 8
	sleeperPids := make([]int, 0, sleepers)
	for i := 0; i < sleepers; i++ {
		name := fmtName("gsb-a7-sleep", i)
		gsbPutChild(t, client, base, api.Child{
			Name: name,
			Main: gsbLongSleepExec(filepath.Join(dir, name+".log")),
		})
		gsbStartHTTP(t, client, base, name)
	}
	const crashers = 4
	for i := 0; i < crashers; i++ {
		name := fmtName("gsb-a7-crash", i)
		gsbPutChild(t, client, base, api.Child{
			Name:           name,
			Main:           gsbHelperExec("exit1", nil, filepath.Join(dir, name+".log")),
			RestartLimit:   100,
			RestartDelayMs: 2000,
		})
		gsbStartHTTP(t, client, base, name)
	}

	gsbWaitUntil(t, 15*time.Second, 10*time.Millisecond, func() bool {
		running, waiting := 0, 0
		for i := 0; i < sleepers; i++ {
			if gsbGetStatus(t, client, base, fmtName("gsb-a7-sleep", i)).State == api.ChildRunning {
				running++
			}
		}
		for i := 0; i < crashers; i++ {
			if gsbGetStatus(t, client, base, fmtName("gsb-a7-crash", i)).Restarting {
				waiting++
			}
		}
		return running == sleepers && waiting == crashers
	}, "a7 children ready")

	// collect sleeper pids properly
	sleeperPids = sleeperPids[:0]
	for i := 0; i < sleepers; i++ {
		sleeperPids = append(sleeperPids, gsbGetStatus(t, client, base, fmtName("gsb-a7-sleep", i)).Main.Pid)
	}

	terminateStart := time.Now()
	code, _ := gsbHTTPRequest(t, client, http.MethodPost, base+api.PathTerminate, nil)
	terminateLatency := time.Since(terminateStart)
	require.Equal(t, http.StatusNoContent, code)
	assert.LessOrEqual(t, terminateLatency, 10*time.Second, "daemon shutdown budget")
	t.Logf("A7 terminate latency=%v", terminateLatency)

	select {
	case err := <-runErr:
		require.NoError(t, err)
	case <-time.After(12 * time.Second):
		t.Fatal("HTTP.Run did not return after terminate")
	}

	for _, pid := range sleeperPids {
		gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool { return !processAlive(pid) },
			"a7 sleeper pid "+strconv.Itoa(pid))
	}

	// listener is closed
	_, err = net.DialTimeout("tcp", l.Addr().String(), time.Second)
	assert.Error(t, err, "listener should be closed after Run")
}

// A8: start/add requests after shutdown begins are rejected with 503 and no
// new child is created or survives.
func TestGsbAcceptanceA8_StartRejectedDuringShutdown(t *testing.T) {
	d := gsbNewDaemon(t)
	srv := gsbNewHTTPServer(t, d)
	client := srv.Client()
	base := srv.URL
	dir := t.TempDir()

	gsbPutChild(t, client, base, api.Child{
		Name: "gsb-a8-running",
		Main: gsbHelperExec("sleep", nil, filepath.Join(dir, "a8.log")),
	})
	gsbStartHTTP(t, client, base, "gsb-a8-running")
	gsbWaitUntil(t, 5*time.Second, 2*time.Millisecond, func() bool {
		return gsbGetStatus(t, client, base, "gsb-a8-running").State == api.ChildRunning
	}, "a8 running")
	runningPid := gsbGetStatus(t, client, base, "gsb-a8-running").Main.Pid

	termDone := make(chan struct{})
	go func() {
		_ = d.Terminate(context.Background())
		close(termDone)
	}()

	// Hammer start/add while shutdown is in flight; nothing may 5xx.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				code, _, err := gsbHTTPDo(t, client, http.MethodPost,
					base+"/child/gsb-a8-running/start", nil)
				if err != nil {
					t.Errorf("concurrent start request error: %v", err)
					return
				}
				assert.NotEqual(t, http.StatusInternalServerError, code)
			} else {
				code, _, err := gsbHTTPDo(t, client, http.MethodPut, base+"/child", api.Child{
					Name: fmtName("gsb-a8-new", i),
					Main: gsbHelperExec("sleep", nil, filepath.Join(dir, fmtName("a8-new", i)+".log")),
				})
				if err != nil {
					t.Errorf("concurrent put request error: %v", err)
					return
				}
				assert.NotEqual(t, http.StatusInternalServerError, code)
			}
		}(i)
	}
	wg.Wait()
	select {
	case <-termDone:
	case <-time.After(10 * time.Second):
		t.Fatal("terminate did not finish")
	}

	// After shutdown has fully begun/finished, the gate is definitively closed.
	code, data := gsbHTTPRequest(t, client, http.MethodPost,
		base+"/child/gsb-a8-running/start", nil)
	assert.Equal(t, http.StatusServiceUnavailable, code, "start after shutdown: %s", string(data))
	code, data = gsbHTTPRequest(t, client, http.MethodPut, base+"/child", api.Child{
		Name: "gsb-a8-after",
		Main: gsbHelperExec("sleep", nil, filepath.Join(dir, "a8-after.log")),
	})
	assert.Equal(t, http.StatusServiceUnavailable, code, "put after shutdown: %s", string(data))

	gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool { return !processAlive(runningPid) },
		"a8 running pid dead")
	d.mu.Lock()
	assert.Empty(t, d.children)
	d.mu.Unlock()
}

// A9: a child that fails once and then recovers into a stable run resets the
// failure streak and keeps running.
func TestGsbAcceptanceA9_RecoverResetsCount(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(dir, "gate")
	logf := filepath.Join(dir, "a9.log")
	def := api.Child{
		Name: "gsb-a9",
		Main: gsbHelperExec("gate", map[string]string{gsbHelperGateEnv: gate}, logf),
	}
	c := newChild(def, noopIsolator{})
	c.restartDelay = 5 * time.Millisecond
	c.maxRestarts = 10
	c.stableRunDelay = 50 * time.Millisecond
	gsbStartActor(t, c)

	// First attempt fails because the gate file is absent; wait for the streak.
	gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.RestartCount >= 1 },
		5*time.Second, "first gate failure")

	// "Recover": create the gate so the next restarted helper stays alive.
	require.NoError(t, os.WriteFile(gate, []byte("go"), 0o644))

	s := gsbWaitState(t, c, func(s api.ChildStatus) bool {
		return s.State == api.ChildRunning && s.Main.Pid > 0
	}, 5*time.Second, "recovered running")
	recoveredPid := s.Main.Pid

	// After the stability window the consecutive-failure count is reset.
	gsbWaitState(t, c, func(s api.ChildStatus) bool { return s.RestartCount == 0 },
		3*time.Second, "streak reset after stable run")
	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, api.ChildRunning, c.Status().State)
	assert.True(t, processAlive(recoveredPid))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stopped, err := c.stopAndWait(ctx)
	require.NoError(t, err)
	assert.Equal(t, api.ChildStopped, stopped.State)
	gsbWaitUntil(t, 3*time.Second, 5*time.Millisecond, func() bool { return !processAlive(recoveredPid) },
		"a9 pid dead")
	_ = c.deleteAndWait(ctx)
}

func fmtName(prefix string, i int) string {
	return prefix + "-" + strconv.Itoa(i)
}
