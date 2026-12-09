package api

import (
	"github.com/gin-gonic/gin"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/mant7s/qps-counter/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func NewRouter(counter counter.Counter, gracefulShutdown *counter.EnhancedGracefulShutdown, rateLimiter *limiter.RateLimiter, metricsCollector *metrics.Metrics, metricsEndpoint string, metricsEnabled bool) *gin.Engine {
	router := gin.New()
	router.Use(gin.Recovery())

	handler := NewHandler(counter, gracefulShutdown, rateLimiter)
	router.POST("/collect", handler.Collect)
	router.GET("/qps", handler.Query)
	router.GET("/stats", handler.GetStats)
	router.POST("/limiter/rate", handler.SetLimiterRate)
	router.POST("/limiter/toggle", handler.ToggleLimiter)
	// 健康检查与关闭状态联动：停机开始后立即返回 503
	router.GET("/healthz", handler.HealthCheck)

	// 添加Prometheus指标暴露端点
	if metricsCollector != nil && metricsEnabled {
		if metricsEndpoint == "" {
			metricsEndpoint = "/metrics"
		}
		router.GET(metricsEndpoint, gin.WrapH(promhttp.HandlerFor(metricsCollector.Registry(), promhttp.HandlerOpts{})))
	}

	return router
}
