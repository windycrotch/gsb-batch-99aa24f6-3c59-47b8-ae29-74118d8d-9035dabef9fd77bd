package api

import (
	"encoding/json"
	"net/http"

	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/valyala/fasthttp"
)

type FastHTTPHandler struct {
	counter          counter.Counter
	gracefulShutdown *counter.EnhancedGracefulShutdown
	rateLimiter      *limiter.RateLimiter
}

func NewFastHTTPHandler(c counter.Counter, gs *counter.EnhancedGracefulShutdown, rl *limiter.RateLimiter) *FastHTTPHandler {
	return &FastHTTPHandler{
		counter:          c,
		gracefulShutdown: gs,
		rateLimiter:      rl,
	}
}

func (h *FastHTTPHandler) Collect(ctx *fasthttp.RequestCtx) {
	// 1. 关闭检查在一切副作用之前：停机后统一 503，不消耗令牌、不改动计数
	if !h.gracefulShutdown.StartRequest() {
		ctx.SetStatusCode(http.StatusServiceUnavailable)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "服务正在关闭中"})
		return
	}
	defer h.gracefulShutdown.EndRequest()

	// 2. 限流检查
	if !h.rateLimiter.Allow() {
		ctx.SetStatusCode(http.StatusTooManyRequests)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "请求被限流"})
		return
	}

	// 3. 解析并校验请求体
	var req collectRequest
	if err := json.Unmarshal(ctx.PostBody(), &req); err != nil {
		ctx.SetStatusCode(http.StatusBadRequest)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": err.Error()})
		return
	}
	if req.Count == 0 {
		req.Count = 1
	}
	if req.Count < 0 {
		ctx.SetStatusCode(http.StatusBadRequest)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "count 必须为正整数"})
		return
	}

	// 4. 一次性完整计入窗口
	h.counter.IncrBy(req.Count)

	ctx.SetStatusCode(http.StatusAccepted)
}

func (h *FastHTTPHandler) Query(ctx *fasthttp.RequestCtx) {
	qps := h.counter.CurrentQPS()
	ctx.SetStatusCode(http.StatusOK)
	_ = json.NewEncoder(ctx).Encode(map[string]interface{}{"qps": qps})
}

func (h *FastHTTPHandler) GetStats(ctx *fasthttp.RequestCtx) {
	qps := h.counter.CurrentQPS()
	limiterStats := h.rateLimiter.GetStats()
	shutdownStatus := h.gracefulShutdown.Status()
	shutdownActiveRequests := h.gracefulShutdown.ActiveRequests()

	ctx.SetStatusCode(http.StatusOK)
	_ = json.NewEncoder(ctx).Encode(map[string]interface{}{
		"qps":     qps,
		"limiter": limiterStats,
		"shutdown": map[string]interface{}{
			"status":          shutdownStatus,
			"active_requests": shutdownActiveRequests,
		},
	})
}

func (h *FastHTTPHandler) SetLimiterRate(ctx *fasthttp.RequestCtx) {
	var req struct {
		Rate int64 `json:"rate"`
	}

	if err := json.Unmarshal(ctx.PostBody(), &req); err != nil {
		ctx.SetStatusCode(http.StatusBadRequest)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "无效的速率参数"})
		return
	}

	if req.Rate <= 0 {
		ctx.SetStatusCode(http.StatusBadRequest)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "速率必须大于0"})
		return
	}

	h.rateLimiter.SetRate(req.Rate)
	ctx.SetStatusCode(http.StatusOK)
	_ = json.NewEncoder(ctx).Encode(map[string]interface{}{
		"message":  "限流速率已更新",
		"new_rate": req.Rate,
	})
}

func (h *FastHTTPHandler) ToggleLimiter(ctx *fasthttp.RequestCtx) {
	var req struct {
		Enabled bool `json:"enabled"`
	}

	if err := json.Unmarshal(ctx.PostBody(), &req); err != nil {
		ctx.SetStatusCode(http.StatusBadRequest)
		_ = json.NewEncoder(ctx).Encode(map[string]string{"error": "无效的参数"})
		return
	}

	h.rateLimiter.SetEnabled(req.Enabled)
	ctx.SetStatusCode(http.StatusOK)
	_ = json.NewEncoder(ctx).Encode(map[string]interface{}{
		"message": "限流器状态已更新",
		"enabled": req.Enabled,
	})
}

// HealthCheck 健康检查：运行中返回 200/ok，停机开始后立即返回 503。
func (h *FastHTTPHandler) HealthCheck(ctx *fasthttp.RequestCtx) {
	if h.gracefulShutdown.IsShuttingDown() {
		ctx.SetStatusCode(http.StatusServiceUnavailable)
		ctx.SetBodyString("shutting down")
		return
	}
	ctx.SetStatusCode(http.StatusOK)
	ctx.SetBodyString("ok")
}
