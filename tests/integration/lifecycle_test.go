package integration_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mant7s/qps-counter/internal/api"
	"github.com/mant7s/qps-counter/internal/config"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/mant7s/qps-counter/internal/logger"
	"github.com/mant7s/qps-counter/internal/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

func init() {
	// 包级初始化全局 logger，避免测试顺序变化导致关闭流程写日志时空指针
	logger.Init(config.LoggerConfig{Level: "error", Format: "console"})
}

func newTestDeps(t *testing.T, limiterRate, burst int64) (*config.CounterConfig, counter.Counter, *counter.EnhancedGracefulShutdown, *limiter.RateLimiter) {
	t.Helper()
	cfg := &config.CounterConfig{
		Type:       "lockfree",
		WindowSize: 1 * time.Second,
		SlotNum:    16,
		Precision:  100 * time.Millisecond,
	}
	c := counter.NewCounter(cfg)
	t.Cleanup(c.Stop)

	gs := counter.NewEnhancedGracefulShutdown(2*time.Second, 4*time.Second)
	rl := limiter.NewRateLimiter(limiterRate, burst, false)
	return cfg, c, gs, rl
}

// TestGinLifecycleEndToEnd Gin 栈端到端：健康检查翻转、停机统一 503、
// 停机后计数不变、在途请求排空归零。
func TestGinLifecycleEndToEnd(t *testing.T) {
	gin.SetMode(gin.TestMode)
	_, c, gs, rl := newTestDeps(t, 1_000_000, 100_000)
	mc := metrics.NewMetrics(c)
	router := api.NewRouter(c, gs, rl, mc, "", false)

	serve := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		var reader io.Reader
		if body != "" {
			reader = strings.NewReader(body)
		}
		req, _ := http.NewRequest(method, path, reader)
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(w, req)
		return w
	}

	// 运行态：健康检查 200，计数可用
	assert.Equal(t, http.StatusOK, serve(http.MethodGet, "/healthz", "").Code)
	assert.Equal(t, http.StatusAccepted, serve(http.MethodPost, "/collect", `{"count":1000}`).Code)
	assert.Equal(t, int64(1000), c.CurrentQPS())

	// 模拟一个在途请求：登记后暂不结束
	assert.True(t, gs.StartRequest())
	assert.Equal(t, int64(1), gs.ActiveRequests())

	// 停机开始：健康检查立即翻转，新请求统一 503
	gs.BeginShutdown()
	health := serve(http.MethodGet, "/healthz", "")
	assert.Equal(t, http.StatusServiceUnavailable, health.Code)
	assert.Equal(t, "shutting down", health.Body.String())

	collectResp := serve(http.MethodPost, "/collect", `{"count":5000}`)
	assert.Equal(t, http.StatusServiceUnavailable, collectResp.Code, "停机后 /collect 必须统一 503")
	assert.Equal(t, int64(1000), c.CurrentQPS(), "被拒绝的请求不得改动计数")

	// 在途请求完成，活跃数归零
	gs.EndRequest()
	assert.Eventually(t, func() bool { return gs.ActiveRequests() == 0 }, time.Second, time.Millisecond)

	// 健康检查持续不可用
	assert.Equal(t, http.StatusServiceUnavailable, serve(http.MethodGet, "/healthz", "").Code)
}

// TestFastHTTPLifecycleEndToEnd fasthttp 栈通过内存监听器做同样的端到端验证。
func TestFastHTTPLifecycleEndToEnd(t *testing.T) {
	_, c, gs, rl := newTestDeps(t, 1_000_000, 100_000)
	mc := metrics.NewMetrics(c)
	router := api.NewFastHTTPRouter(c, gs, rl, mc, "", false)

	ln := fasthttputil.NewInmemoryListener()
	srv := &fasthttp.Server{Handler: router.Handler()}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown() })

	client := &fasthttp.Client{
		Dial: func(_ string) (net.Conn, error) { return ln.Dial() },
	}
	do := func(method, path, body string) (int, string) {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		defer fasthttp.ReleaseRequest(req)
		defer fasthttp.ReleaseResponse(resp)

		req.Header.SetMethod(method)
		req.SetRequestURI("http://inmemory" + path)
		req.Header.SetContentType("application/json")
		if body != "" {
			req.SetBodyString(body)
		}
		if err := client.Do(req, resp); err != nil {
			return -1, err.Error()
		}
		return resp.StatusCode(), string(resp.Body())
	}

	code, body := do(http.MethodGet, "/healthz", "")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ok", body)

	code, _ = do(http.MethodPost, "/collect", `{"count":2000}`)
	assert.Equal(t, http.StatusAccepted, code)
	assert.Equal(t, int64(2000), c.CurrentQPS())

	// 大 count 批量计入必须精确
	code, _ = do(http.MethodPost, "/collect", `{"count":498000}`)
	assert.Equal(t, http.StatusAccepted, code)
	assert.Equal(t, int64(500000), c.CurrentQPS())

	// 非法 count 返回 400
	code, _ = do(http.MethodPost, "/collect", `{"count":-3}`)
	assert.Equal(t, http.StatusBadRequest, code)

	gs.BeginShutdown()

	code, body = do(http.MethodGet, "/healthz", "")
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Equal(t, "shutting down", body)

	code, _ = do(http.MethodPost, "/collect", `{"count":999}`)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.Equal(t, int64(500000), c.CurrentQPS(), "停机后的请求不得计数")
}

// TestLimiterToggleOverHTTP 通过 HTTP 端点验证限流开关语义：
// 关闭期间不耗令牌，重开后只按突发容量放行。
func TestLimiterToggleOverHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	_, c, gs, rl := newTestDeps(t, 1, 1) // rate=1/s, burst=1，便于精确判定
	mc := metrics.NewMetrics(c)
	router := api.NewRouter(c, gs, rl, mc, "", false)

	serve := func(path, body string) int {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(w, req)
		return w.Code
	}
	collect := func() int {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodPost, "/collect", strings.NewReader(`{"count":1}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(w, req)
		return w.Code
	}

	// burst=1：首个请求通过，第二个立即被限流
	assert.Equal(t, http.StatusAccepted, collect())
	assert.Equal(t, http.StatusTooManyRequests, collect())

	// 关闭限流，所有请求放行，且不触碰令牌桶
	assert.Equal(t, http.StatusOK, serve("/limiter/toggle", `{"enabled":false}`))
	for i := 0; i < 50; i++ {
		assert.Equal(t, http.StatusAccepted, collect())
	}

	// 重开后令牌桶重置为 burst=1：立即只有一个请求能通过
	assert.Equal(t, http.StatusOK, serve("/limiter/toggle", `{"enabled":true}`))
	assert.Equal(t, http.StatusAccepted, collect(), "重开后首个请求应在突发容量内放行")
	assert.Equal(t, http.StatusTooManyRequests, collect(), "重开后不得大量放行")
}

// TestShutdownNoLostOrDuplicatedCount 停机并发压测下，
// 所有被接受（202）的请求计数之和必须与窗口读数一致，不丢不重。
func TestShutdownNoLostOrDuplicatedCount(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, c, gs, rl := newTestDeps(t, 1_000_000, 100_000)
	mc := metrics.NewMetrics(c)
	router := api.NewRouter(c, gs, rl, mc, "", false)
	ts := httptest.NewServer(router)
	defer ts.Close()

	var accepted202 atomic.Int64
	var rejected503 atomic.Int64
	const workers = 32
	const batch int64 = 100

	stop := make(chan struct{})
	done := make(chan struct{})
	for i := 0; i < workers; i++ {
		go func() {
			client := &http.Client{Timeout: 2 * time.Second}
			for {
				select {
				case <-stop:
					done <- struct{}{}
					return
				default:
				}
				resp, err := client.Post(ts.URL+"/collect", "application/json",
					strings.NewReader(`{"count":100}`))
				if err != nil {
					continue
				}
				switch resp.StatusCode {
				case http.StatusAccepted:
					accepted202.Add(1)
				case http.StatusServiceUnavailable:
					rejected503.Add(1)
				}
				resp.Body.Close()
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	gs.BeginShutdown()

	deadline := time.Now().Add(time.Second)
	for rejected503.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	for i := 0; i < workers; i++ {
		<-done
	}

	expected := accepted202.Load() * batch
	assert.Greater(t, rejected503.Load(), int64(0), "停机后必须出现 503")
	assert.Eventually(t, func() bool { return gs.ActiveRequests() == 0 },
		2*time.Second, time.Millisecond, "活跃请求数必须归零")
	// 窗口（1s）内读数与被接受请求的计数总量完全一致
	assert.Equal(t, expected, c.CurrentQPS(),
		"停机排空阶段出现计数丢失或重复；cfg=%+v", cfg)
}
