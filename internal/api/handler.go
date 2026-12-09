package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
)

type QPSHandler struct {
	counter          counter.Counter
	gracefulShutdown *counter.EnhancedGracefulShutdown
	rateLimiter      *limiter.RateLimiter
}

func NewHandler(c counter.Counter, gs *counter.EnhancedGracefulShutdown, rl *limiter.RateLimiter) *QPSHandler {
	return &QPSHandler{
		counter:          c,
		gracefulShutdown: gs,
		rateLimiter:      rl,
	}
}

// collectRequest 计数请求体。Count 缺省为 1（见 API 文档）。
type collectRequest struct {
	Count int64 `json:"count"`
}

func (handler *QPSHandler) Collect(c *gin.Context) {
	// 1. 关闭检查必须在一切副作用之前：停机后统一 503，不消耗令牌、不改动计数
	if !handler.gracefulShutdown.StartRequest() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "服务正在关闭中"})
		return
	}
	defer handler.gracefulShutdown.EndRequest()

	// 2. 限流检查（关闭限流时 Allow 内部无锁放行且不触碰令牌桶）
	if !handler.rateLimiter.Allow() {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "请求被限流"})
		return
	}

	// 3. 解析并校验请求体（仅对被接受的请求做 JSON 解析）
	var req collectRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.Count == 0 {
		req.Count = 1
	}
	if req.Count < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "count 必须为正整数"})
		return
	}

	// 4. 一次性完整计入窗口，杜绝逐条累加带来的计数丢失
	handler.counter.IncrBy(req.Count)

	c.Status(http.StatusAccepted)
}

func (handler *QPSHandler) Query(c *gin.Context) {
	qps := handler.counter.CurrentQPS()
	c.JSON(http.StatusOK, gin.H{"qps": qps})
}

// GetStats 获取系统状态信息
func (handler *QPSHandler) GetStats(c *gin.Context) {
	qps := handler.counter.CurrentQPS()
	limiterStats := handler.rateLimiter.GetStats()
	shutdownStatus := handler.gracefulShutdown.Status()
	shutdownActiveRequests := handler.gracefulShutdown.ActiveRequests()

	c.JSON(http.StatusOK, gin.H{
		"qps":     qps,
		"limiter": limiterStats,
		"shutdown": map[string]interface{}{
			"status":          shutdownStatus,
			"active_requests": shutdownActiveRequests,
		},
	})
}

// SetLimiterRate 设置限流器速率
func (handler *QPSHandler) SetLimiterRate(c *gin.Context) {
	var req struct {
		Rate int64 `json:"rate" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "无效的速率参数"})
		return
	}

	if req.Rate <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "速率必须大于0"})
		return
	}

	handler.rateLimiter.SetRate(req.Rate)
	c.JSON(http.StatusOK, gin.H{"message": "限流速率已更新", "new_rate": req.Rate})
}

// ToggleLimiter 启用或禁用限流器
func (handler *QPSHandler) ToggleLimiter(c *gin.Context) {
	var req struct {
		Enabled bool `json:"enabled"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "无效的参数"})
		return
	}

	handler.rateLimiter.SetEnabled(req.Enabled)
	c.JSON(http.StatusOK, gin.H{"message": "限流器状态已更新", "enabled": req.Enabled})
}

// HealthCheck 健康检查：运行中返回 200/ok，停机开始后立即返回 503，
// 使负载均衡器能够第一时间摘除实例。
func (handler *QPSHandler) HealthCheck(c *gin.Context) {
	if handler.gracefulShutdown.IsShuttingDown() {
		c.String(http.StatusServiceUnavailable, "shutting down")
		return
	}
	c.String(http.StatusOK, "ok")
}
