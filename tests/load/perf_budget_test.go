// Package load_test 提供可重复执行的本地压测样例，用于验证性能预算：
//
//	200 并发持续压测下：
//	  /collect P95 <= 20ms、P99 <= 50ms
//	  /qps     P95 <= 10ms
//	  1 秒窗口内 /qps 与提交总量偏差 <= 2%
//
// 默认跳过，通过环境变量 QPS_RUN_LOAD=1 启用，便于纳入常规 go test 之外的演练流程：
//
//	QPS_RUN_LOAD=1 go test ./tests/load/... -run TestCollectLatencyBudget -v -count=1
//
// 可调参数（均有默认值，满足预算口径）：
//
//	QPS_LOAD_CONCURRENCY 并发数（默认 200）
//	QPS_LOAD_DURATION    持续时长（默认 3s）
//	QPS_P95_LIMIT_MS     /collect P95 门限 ms（默认 20）
//	QPS_P99_LIMIT_MS     /collect P99 门限 ms（默认 50）
//	QPS_QPS_P95_LIMIT_MS /qps P95 门限 ms（默认 10）
package load_test

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mant7s/qps-counter/internal/api"
	"github.com/mant7s/qps-counter/internal/config"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/mant7s/qps-counter/internal/logger"
	"github.com/mant7s/qps-counter/internal/metrics"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

func init() {
	// 关闭流程与限流切换会写日志，测试包内需先初始化全局 logger
	logger.Init(config.LoggerConfig{Level: "error", Format: "console"})
}

func loadEnabled() bool { return os.Getenv("QPS_RUN_LOAD") == "1" }

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// drillEnv 组装一套与生产一致的 fasthttp 内存监听栈，避免端口与网络抖动干扰。
type drillEnv struct {
	counter counter.Counter
	gs      *counter.EnhancedGracefulShutdown
	rl      *limiter.RateLimiter
	ln      *fasthttputil.InmemoryListener
	srv     *fasthttp.Server
	client  *fasthttp.Client
}

func newDrillEnv(t *testing.T, limiterRate, burst int64) *drillEnv {
	t.Helper()
	cfg := &config.CounterConfig{
		Type:       "lockfree",
		WindowSize: time.Second,
		SlotNum:    32,
		Precision:  50 * time.Millisecond,
	}
	c := counter.NewCounter(cfg)
	t.Cleanup(c.Stop)

	gs := counter.NewEnhancedGracefulShutdown(5*time.Second, 10*time.Second)
	rl := limiter.NewRateLimiter(limiterRate, burst, false)
	mc := metrics.NewMetrics(c)
	router := api.NewFastHTTPRouter(c, gs, rl, mc, "", false)

	ln := fasthttputil.NewInmemoryListener()
	srv := &fasthttp.Server{
		Name:               "load-drill",
		Handler:            router.Handler(),
		MaxRequestBodySize: 1 << 20,
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown() })

	client := &fasthttp.Client{
		Dial:                          func(_ string) (net.Conn, error) { return ln.Dial() },
		MaxConnsPerHost:               256,
		ReadTimeout:                   5 * time.Second,
		WriteTimeout:                  5 * time.Second,
		MaxIdleConnDuration:           30 * time.Second,
		DisableHeaderNamesNormalizing: true,
	}
	return &drillEnv{counter: c, gs: gs, rl: rl, ln: ln, srv: srv, client: client}
}

func (e *drillEnv) do(method, path, body string) (int, []byte, time.Duration) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod(method)
	req.SetRequestURI("http://load-drill" + path)
	req.Header.SetContentType("application/json")
	if body != "" {
		req.SetBodyString(body)
	}
	start := time.Now()
	err := e.client.Do(req, resp)
	latency := time.Since(start)
	if err != nil {
		return -1, []byte(err.Error()), latency
	}
	return resp.StatusCode(), append([]byte(nil), resp.Body()...), latency
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// TestCollectLatencyBudget 200 并发持续压测 /collect，校验 P95/P99 延迟预算。
func TestCollectLatencyBudget(t *testing.T) {
	if !loadEnabled() {
		t.Skip("压测默认跳过；设置 QPS_RUN_LOAD=1 启用")
	}

	concurrency := envInt("QPS_LOAD_CONCURRENCY", 200)
	duration := envDuration("QPS_LOAD_DURATION", 3*time.Second)
	p95Limit := time.Duration(envInt("QPS_P95_LIMIT_MS", 20)) * time.Millisecond
	p99Limit := time.Duration(envInt("QPS_P99_LIMIT_MS", 50)) * time.Millisecond

	// 限流阈值远高于压测量，排除限流对延迟样本的干扰
	env := newDrillEnv(t, 1_000_000_000, 1_000_000)

	var (
		latencies = make([][]time.Duration, concurrency)
		ok202     atomic.Int64
		non202    atomic.Int64
	)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(concurrency)
	deadline := time.Now().Add(duration)

	for i := 0; i < concurrency; i++ {
		latencies[i] = make([]time.Duration, 0, 4096)
		go func(idx int) {
			defer wg.Done()
			local := latencies[idx][:0]
			for time.Now().Before(deadline) {
				select {
				case <-stop:
					latencies[idx] = local
					return
				default:
				}
				code, _, lat := env.do("POST", "/collect", `{"count":1}`)
				local = append(local, lat)
				if code == 202 {
					ok202.Add(1)
				} else {
					non202.Add(1)
				}
			}
			latencies[idx] = local
		}(i)
	}
	wg.Wait()

	all := make([]time.Duration, 0, ok202.Load())
	for _, l := range latencies {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	p50, p95, p99 := percentile(all, 0.50), percentile(all, 0.95), percentile(all, 0.99)
	t.Logf("/collect 样本=%d 202=%d 非202=%d | P50=%s P95=%s P99=%s",
		len(all), ok202.Load(), non202.Load(), p50, p95, p99)

	assertLatencyBudget(t, "/collect P95", p95, p95Limit)
	assertLatencyBudget(t, "/collect P99", p99, p99Limit)
	if non202.Load() != 0 {
		t.Fatalf("压测期间出现非 202 响应，次数=%d", non202.Load())
	}
	if ok202.Load() == 0 {
		t.Fatal("未采集到任何 202 样本")
	}
}

// TestQueryLatencyBudget 高并发写入背景下校验 /qps 的 P95 查询延迟。
func TestQueryLatencyBudget(t *testing.T) {
	if !loadEnabled() {
		t.Skip("压测默认跳过；设置 QPS_RUN_LOAD=1 启用")
	}

	concurrency := envInt("QPS_LOAD_CONCURRENCY", 200)
	duration := envDuration("QPS_LOAD_DURATION", 3*time.Second)
	qpsP95Limit := time.Duration(envInt("QPS_QPS_P95_LIMIT_MS", 10)) * time.Millisecond

	env := newDrillEnv(t, 1_000_000_000, 1_000_000)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	// 200 个写入 worker 制造持续背景压力
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				env.do("POST", "/collect", `{"count":1}`)
			}
		}()
	}

	// 单 worker 持续查询并采样延迟
	var queryLat []time.Duration
	queryDone := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				close(queryDone)
				return
			default:
			}
			code, _, lat := env.do("GET", "/qps", "")
			if code == 200 {
				queryLat = append(queryLat, lat)
			}
		}
	}()

	time.Sleep(duration)
	close(stop)
	wg.Wait()
	<-queryDone

	sort.Slice(queryLat, func(i, j int) bool { return queryLat[i] < queryLat[j] })
	p95 := percentile(queryLat, 0.95)
	t.Logf("/qps 样本=%d P95=%s（预算 %s）", len(queryLat), p95, qpsP95Limit)
	assertLatencyBudget(t, "/qps P95", p95, qpsP95Limit)
}

// TestCollectQPSAccuracyWithin2Percent 校验大 count 提交后，
// 1 秒窗口内 /qps 读数与提交总量偏差不超过 2%（实现上应为精确相等）。
func TestCollectQPSAccuracyWithin2Percent(t *testing.T) {
	if !loadEnabled() {
		t.Skip("压测默认跳过；设置 QPS_RUN_LOAD=1 启用")
	}

	env := newDrillEnv(t, 1_000_000_000, 1_000_000)

	cases := []int64{1, 100, 10_000, 1_000_000, 5_000_000}
	var submitted int64
	for _, n := range cases {
		code, _, _ := env.do("POST", "/collect", fmt.Sprintf(`{"count":%d}`, n))
		if code != 202 {
			t.Fatalf("count=%d 提交失败，状态码 %d", n, code)
		}
		submitted += n
	}

	// 所有提交在同一 1 秒窗口内完成，立即读数
	code, body, _ := env.do("GET", "/qps", "")
	if code != 200 {
		t.Fatalf("/qps 查询失败：%d", code)
	}
	var resp struct {
		QPS int64 `json:"qps"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("解析 /qps 响应失败：%v, body=%s", err, body)
	}

	deviation := float64(resp.QPS-submitted) / float64(submitted)
	if deviation < 0 {
		deviation = -deviation
	}
	t.Logf("提交总量=%d /qps 读数=%d 偏差=%.4f%%（预算 2%%）",
		submitted, resp.QPS, deviation*100)
	if deviation > 0.02 {
		t.Fatalf("偏差 %.4f%% 超过 2%% 预算：提交=%d 读数=%d", deviation*100, submitted, resp.QPS)
	}
}

func assertLatencyBudget(t *testing.T, name string, got, limit time.Duration) {
	t.Helper()
	if got > limit {
		t.Fatalf("%s=%s 超过预算 %s", name, got, limit)
	}
}
