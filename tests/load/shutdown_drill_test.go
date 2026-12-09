package load_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mant7s/qps-counter/internal/api"
	"github.com/mant7s/qps-counter/internal/config"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/mant7s/qps-counter/internal/metrics"
	"github.com/valyala/fasthttp"
)

// totalCounter 由两种窗口实现共同满足，用于读取单调累计计数，
// 规避 1 秒滑动窗口在演练期间自然滚动带来的读数变化。
type totalCounter interface {
	TotalCount() int64
}

// TestShutdownDrill 真实 TCP 监听下的停机演练，复刻生产停机序列：
//
//	BeginShutdown() -> srv.ShutdownWithContext() -> gs.Wait()
//
// 验证：
//  1. 停机开始后 /healthz 在很短时间内翻转为 503；
//  2. 停机后的 /collect 统一 503，且单调累计计数不再变化；
//  3. 所有 202 请求与累计计数一一对应（不丢不重）；
//  4. 在途请求在软超时内排空，活跃请求数归零，状态为 graceful_shutdown_complete。
func TestShutdownDrill(t *testing.T) {
	if !loadEnabled() {
		t.Skip("停机演练默认跳过；设置 QPS_RUN_LOAD=1 启用")
	}

	concurrency := envInt("QPS_LOAD_CONCURRENCY", 200)
	softTimeout := envDuration("QPS_DRAIN_TIMEOUT", 3*time.Second)

	// ---- 组装真实 TCP 服务 ----
	cfg := &config.CounterConfig{
		Type:       "lockfree",
		WindowSize: time.Second,
		SlotNum:    32,
		Precision:  50 * time.Millisecond,
	}
	c := counter.NewCounter(cfg)
	t.Cleanup(c.Stop)

	gs := counter.NewEnhancedGracefulShutdown(softTimeout, softTimeout*2)
	rl := limiter.NewRateLimiter(1_000_000_000, 1_000_000, false)
	mc := metrics.NewMetrics(c)
	router := api.NewFastHTTPRouter(c, gs, rl, mc, "", false)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听失败：%v", err)
	}
	addr := ln.Addr().String()
	srv := &fasthttp.Server{Name: "shutdown-drill", Handler: router.Handler()}
	go func() { _ = srv.Serve(ln) }()

	newClient := func() *fasthttp.Client {
		return &fasthttp.Client{
			MaxConnsPerHost:     8,
			ReadTimeout:         5 * time.Second,
			WriteTimeout:        5 * time.Second,
			MaxIdleConnDuration: 10 * time.Second,
		}
	}
	request := func(client *fasthttp.Client, method, path, body string) int {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.Header.SetMethod(method)
		req.SetRequestURI("http://" + addr + path)
		req.Header.SetContentType("application/json")
		if body != "" {
			req.SetBodyString(body)
		}
		if err := client.Do(req, resp); err != nil {
			return -1 // 监听关闭后的连接错误属于预期
		}
		return resp.StatusCode()
	}

	// ---- Phase 1：持续背景流量 ----
	const batch int64 = 50
	var accepted202 atomic.Int64
	var rejected503 atomic.Int64
	var otherCode atomic.Int64

	loadStop := make(chan struct{})
	var loadWg sync.WaitGroup
	loadWg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer loadWg.Done()
			client := newClient()
			for {
				select {
				case <-loadStop:
					return
				default:
				}
				switch request(client, "POST", "/collect", `{"count":50}`) {
				case 202:
					accepted202.Add(1)
				case 503:
					rejected503.Add(1)
				case -1:
					// 服务关闭后的连接错误，演练末尾预期出现
				default:
					otherCode.Add(1)
				}
			}
		}()
	}

	time.Sleep(200 * time.Millisecond) // 让流量稳定

	// ---- Phase 2：触发停机序列（与 cmd/server/main.go 一致）----
	shutdownStart := time.Now()
	gs.BeginShutdown()

	// /healthz 必须“立即”反映不可接收状态
	probeClient := newClient()
	var healthFlip time.Duration
	deadline := time.Now().Add(time.Second)
	for {
		if code := request(probeClient, "GET", "/healthz", ""); code == 503 {
			healthFlip = time.Since(shutdownStart)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/healthz 在停机后 1s 内未翻转为 503")
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Logf("/healthz 翻转 503 耗时：%s", healthFlip)
	if healthFlip > 500*time.Millisecond {
		t.Fatalf("健康检查翻转过慢：%s", healthFlip)
	}

	// 停机后的 /collect 必须被统一拒绝，且计数不得变化
	tc := c.(totalCounter)
	before := tc.TotalCount()
	probe503 := 0
	for i := 0; i < 50; i++ {
		if code := request(probeClient, "POST", "/collect", `{"count":999}`); code == 503 {
			probe503++
		}
	}
	if probe503 == 0 {
		t.Fatalf("停机后未观测到任何 503 响应")
	}
	if tc.TotalCount() != before {
		t.Fatalf("被 503 拒绝的请求改动了计数：before=%d after=%d", before, tc.TotalCount())
	}
	t.Logf("停机后探针 503 次数=%d，累计计数保持=%d", probe503, before)

	// ---- Phase 3：关闭监听器并排空在途请求 ----
	ctx, cancel := context.WithTimeout(context.Background(), softTimeout)
	defer cancel()
	if err := srv.ShutdownWithContext(ctx); err != nil {
		t.Fatalf("HTTP 服务关闭失败：%v", err)
	}
	if err := gs.Wait(ctx); err != nil {
		t.Fatalf("请求排空失败：%v", err)
	}
	close(loadStop)
	loadWg.Wait()

	// ---- Phase 4：终态校验 ----
	if gs.ActiveRequests() != 0 {
		t.Fatalf("排空后活跃请求数未归零：%d", gs.ActiveRequests())
	}
	if gs.Status() != "graceful_shutdown_complete" {
		t.Fatalf("期望 graceful_shutdown_complete，实际 %s", gs.Status())
	}
	if otherCode.Load() != 0 {
		t.Fatalf("出现预期外的响应码，次数=%d", otherCode.Load())
	}

	// 不丢不重：每个 202 恰好计入 batch 个事件，503 与连接错误均不计数
	want := accepted202.Load() * batch
	if got := tc.TotalCount(); got != want {
		t.Fatalf("计数不一致（丢失或重复）：202 请求=%d 期望计数=%d 实际计数=%d",
			accepted202.Load(), want, got)
	}
	t.Logf("演练完成：202=%d 503=%d 累计计数=%d 活跃请求=%d 状态=%s",
		accepted202.Load(), rejected503.Load(), tc.TotalCount(), gs.ActiveRequests(), gs.Status())
}

// TestLimiterToggleDrill 真实流量下限流开关演练：
// 关闭期间请求全量放行且不耗令牌，重开后立即按 rate/burst 生效。
func TestLimiterToggleDrill(t *testing.T) {
	if !loadEnabled() {
		t.Skip("停机演练默认跳过；设置 QPS_RUN_LOAD=1 启用")
	}

	cfg := &config.CounterConfig{
		Type:       "lockfree",
		WindowSize: time.Second,
		SlotNum:    16,
		Precision:  100 * time.Millisecond,
	}
	c := counter.NewCounter(cfg)
	t.Cleanup(c.Stop)
	gs := counter.NewEnhancedGracefulShutdown(5*time.Second, 10*time.Second)
	// 小速率小突发：重开后行为可精确判定
	const rate, burst int64 = 50, 5
	rl := limiter.NewRateLimiter(rate, burst, false)
	mc := metrics.NewMetrics(c)
	router := api.NewFastHTTPRouter(c, gs, rl, mc, "", false)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听失败：%v", err)
	}
	srv := &fasthttp.Server{Handler: router.Handler()}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown() })
	addr := ln.Addr().String()

	post := func(path, body string) int {
		client := &fasthttp.Client{}
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)
		req.Header.SetMethod("POST")
		req.SetRequestURI("http://" + addr + path)
		req.Header.SetContentType("application/json")
		req.SetBodyString(body)
		if err := client.Do(req, resp); err != nil {
			return -1
		}
		return resp.StatusCode()
	}

	// 消耗初始突发
	pass := 0
	for i := int64(0); i < burst+5; i++ {
		if post("/collect", `{"count":1}`) == 202 {
			pass++
		}
	}
	if pass != int(burst) {
		t.Fatalf("初始突发放行数=%d，期望=%d", pass, burst)
	}

	// 关闭限流：全部放行
	if post("/limiter/toggle", `{"enabled":false}`) != 200 {
		t.Fatal("关闭限流失败")
	}
	for i := 0; i < 100; i++ {
		if code := post("/collect", `{"count":1}`); code != 202 {
			t.Fatalf("限流关闭期间出现非 202 响应：%d", code)
		}
	}

	// 重开：只允许 burst 个立即通过，随后 429
	if post("/limiter/toggle", `{"enabled":true}`) != 200 {
		t.Fatal("开启限流失败")
	}
	pass = 0
	for i := int64(0); i < burst+10; i++ {
		if post("/collect", `{"count":1}`) == 202 {
			pass++
		}
	}
	if pass != int(burst) {
		t.Fatalf("重开后放行数=%d，期望严格等于突发容量=%d（疑似关闭期间令牌泄漏）", pass, burst)
	}
	t.Logf("限流开关演练通过：重开后放行=%d（=burst=%d）", pass, burst)
}
