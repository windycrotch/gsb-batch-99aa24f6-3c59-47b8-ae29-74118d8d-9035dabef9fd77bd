package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"github.com/valyala/fasthttp"

	"github.com/mant7s/qps-counter/internal/api"
	"github.com/mant7s/qps-counter/internal/config"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/mant7s/qps-counter/internal/logger"
	"github.com/mant7s/qps-counter/internal/metrics"
	"go.uber.org/zap"
)

func main() {
	configPath := flag.String("config", "", "配置文件路径（留空则按默认路径查找 config.yaml）")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal("Failed to load config:", err)
	}

	logger.Init(cfg.Logger)
	defer func() {
		err := logger.Sync()
		if err != nil {
			log.Fatal("Failed to sync logger:", err)
		}
	}()

	// 创建增强的优雅关闭管理器，使用配置的超时时间
	gracefulShutdown := counter.NewEnhancedGracefulShutdown(cfg.Shutdown.Timeout, cfg.Shutdown.MaxWait)

	qpsCounter := counter.NewCounter(&cfg.Counter)
	defer qpsCounter.Stop()

	// 创建自适应分片管理器，设置最小分片数为CPU核心数，最大分片数为CPU核心数的8倍
	minShards := runtime.NumCPU()
	maxShards := runtime.NumCPU() * 8
	adaptiveManager := counter.NewAdaptiveShardingManager(qpsCounter, &cfg.Counter, minShards, maxShards)
	defer adaptiveManager.Stop()

	// 创建限流器，使用配置的参数
	rateLimiter := limiter.NewRateLimiter(cfg.Limiter.Rate, cfg.Limiter.Burst, cfg.Limiter.Adaptive)
	// 根据配置决定是否启用限流器
	rateLimiter.SetEnabled(cfg.Limiter.Enabled)

	// 初始化指标收集器
	metricsCollector := metrics.NewMetrics(qpsCounter)
	// 根据配置决定是否启用指标收集
	if cfg.Metrics.Enabled {
		metricsCollector.Start(cfg.Metrics.Interval)
		defer metricsCollector.Stop()
	}

	// 根据配置选择服务器类型
	// 根据配置选择服务器类型
	type Server interface {
		ListenAndServe() error
		Shutdown(ctx context.Context) error
	}

	var srv Server

	switch cfg.Server.ServerType {
	case "fasthttp":
		// 使用FastHTTP路由器
		router := api.NewFastHTTPRouter(qpsCounter, gracefulShutdown, rateLimiter, metricsCollector, cfg.Metrics.Endpoint, cfg.Metrics.Enabled)
		// 配置FastHTTP服务器
		fastSrv := &fasthttp.Server{
			Name:               fmt.Sprintf(":%d", cfg.Server.Port),
			Handler:            router.Handler(),
			ReadTimeout:        cfg.Server.ReadTimeout,
			WriteTimeout:       cfg.Server.WriteTimeout,
			MaxRequestBodySize: 1024 * 1024, // 1MB
			GetOnly:            false,
			DisableKeepalive:   false,
		}
		// 包装FastHTTP服务器以实现Server接口
		srv = &FastHTTPServerWrapper{server: fastSrv}
	default: // 默认使用Gin
		// 使用Gin路由器
		router := api.NewRouter(qpsCounter, gracefulShutdown, rateLimiter, metricsCollector, cfg.Metrics.Endpoint, cfg.Metrics.Enabled)
		// 配置Gin服务器
		ginServer := &http.Server{
			Addr:           fmt.Sprintf(":%d", cfg.Server.Port),
			Handler:        router,
			ReadTimeout:    cfg.Server.ReadTimeout,
			WriteTimeout:   cfg.Server.WriteTimeout,
			MaxHeaderBytes: 1 << 20, // 1MB
		}
		srv = ginServer
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("Server start failed", zap.Error(err))
		}
	}()

	logger.Info("服务已启动", zap.Int("port", cfg.Server.Port), zap.String("metrics", "/metrics"))

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	// 停机时序（关键）：
	// 1) 先原子翻转关闭状态——/healthz 立即返回 503，/collect 统一拒绝且不再计数；
	// 2) 再关闭 HTTP 监听器，停止接收新连接（在途请求继续处理）；
	// 3) 最后在配置的软超时（shutdown.timeout）内排空在途请求，
	//    活跃请求数归零后进程才退出。
	// 旧实现先等待排空再关监听器，导致排空期间新连接仍被接受，出现 503 与接受混杂。
	gracefulShutdown.BeginShutdown()

	// HTTP 监听器关闭与请求排空使用各自独立的截止时间，
	// 避免父级上下文把 shutdown.max_wait 截短。
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), cfg.Shutdown.Timeout)
	defer cancelHTTP()

	if err := srv.Shutdown(httpCtx); err != nil {
		logger.Error("Server shutdown error", zap.Error(err))
	}

	// 等待所有已接受的请求在配置的软超时内完成（内部再区分 timeout/max_wait）
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), cfg.Shutdown.MaxWait)
	defer cancelDrain()
	if err := gracefulShutdown.Wait(drainCtx); err != nil {
		logger.Error("Graceful shutdown error", zap.Error(err))
	}

	logger.Info("服务已停止",
		zap.Int64("active_requests", gracefulShutdown.ActiveRequests()),
		zap.String("status", gracefulShutdown.Status()))
}
