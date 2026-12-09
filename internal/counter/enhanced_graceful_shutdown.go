package counter

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mant7s/qps-counter/internal/logger"
	"go.uber.org/zap"
)

// EnhancedGracefulShutdown 增强的优雅关闭管理器。
//
// 生命周期状态机：running -> shutting_down ->
//
//	graceful_shutdown_complete / delayed_shutdown_complete / force_shutdown。
//
// 关键不变量：
//  1. BeginShutdown 与 StartRequest 通过同一把互斥锁串行化，
//     一旦进入 shutting_down，任何后续 StartRequest 都必然返回 false，
//     不存在“关闭标志已置位但请求仍被接受”的窗口；
//  2. 每个返回 true 的 StartRequest 都严格配对一次 EndRequest，
//     WaitGroup 不会出现关闭后的 Add，活跃请求计数最终必然归零；
//  3. BeginShutdown 只翻转状态并通知，不等待；Wait 负责在软超时内排空，
//     使 HTTP 层可以立刻停止接收新连接，再进行排空。
type EnhancedGracefulShutdown struct {
	*BaseComponent
	shutdownTimeout time.Duration
	doneChan        chan struct{}

	wg              sync.WaitGroup
	beginOnce       sync.Once
	waitOnce        sync.Once
	shutdownStarted atomic.Bool
	stateMu         sync.Mutex // 串行化 StartRequest 与 BeginShutdown 的状态判定
	activeRequests  atomic.Int64
	maxWaitTime     time.Duration
	shutdownTime    atomic.Int64
	forceShutdown   atomic.Bool
	shutdownStatus  string
	statusLock      sync.RWMutex
	reportStop      chan struct{}
}

// NewEnhancedGracefulShutdown 创建一个新的增强优雅关闭管理器
func NewEnhancedGracefulShutdown(timeout, maxWait time.Duration) *EnhancedGracefulShutdown {
	if maxWait <= 0 {
		maxWait = timeout * 2 // 默认最大等待时间为超时时间的两倍
	}

	return &EnhancedGracefulShutdown{
		BaseComponent:   NewBaseComponent(),
		shutdownTimeout: timeout,
		maxWaitTime:     maxWait,
		doneChan:        make(chan struct{}),
		reportStop:      make(chan struct{}),
		shutdownStatus:  "running",
	}
}

// StartRequest 尝试登记一个新请求。
// 返回 true 表示请求被接受，调用方最终必须调用一次 EndRequest；
// 返回 false 表示关闭已经开始，请求必须被拒绝（HTTP 503），且不会改动任何计数。
func (gs *EnhancedGracefulShutdown) StartRequest() bool {
	// 快速路径：无锁检查，覆盖绝大多数稳态流量
	if gs.shutdownStarted.Load() {
		return false
	}

	gs.stateMu.Lock()
	defer gs.stateMu.Unlock()

	// 持锁二次检查：与 BeginShutdown 互斥，彻底消除 TOCTOU 竞态
	if gs.shutdownStarted.Load() {
		return false
	}

	gs.wg.Add(1)
	gs.activeRequests.Add(1)
	return true
}

// EndRequest 与成功的 StartRequest 严格配对，标记请求处理完成。
func (gs *EnhancedGracefulShutdown) EndRequest() {
	gs.activeRequests.Add(-1)
	gs.wg.Done()
}

// ActiveRequests 返回当前活跃的请求数
func (gs *EnhancedGracefulShutdown) ActiveRequests() int64 {
	return gs.activeRequests.Load()
}

// IsShuttingDown 返回是否已经开始关闭（/healthz 与 /collect 共用此判定）。
func (gs *EnhancedGracefulShutdown) IsShuttingDown() bool {
	return gs.shutdownStarted.Load()
}

// SetStatus 设置关闭状态
func (gs *EnhancedGracefulShutdown) SetStatus(status string) {
	gs.statusLock.Lock()
	defer gs.statusLock.Unlock()
	gs.shutdownStatus = status
	logger.Info("优雅关闭状态变更", zap.String("status", status))
}

// Status 获取当前关闭状态
func (gs *EnhancedGracefulShutdown) Status() string {
	gs.statusLock.RLock()
	defer gs.statusLock.RUnlock()
	return gs.shutdownStatus
}

// BeginShutdown 原子地翻转到 shutting_down 状态并广播停止信号。
// 幂等且立即返回，不等待请求排空；排空由 Wait 负责。
func (gs *EnhancedGracefulShutdown) BeginShutdown() {
	gs.beginOnce.Do(func() {
		gs.stateMu.Lock()
		gs.shutdownStarted.Store(true)
		gs.stateMu.Unlock()

		gs.shutdownTime.Store(time.Now().Unix())
		gs.SetStatus("shutting_down")
		logger.Info("开始优雅关闭服务...",
			zap.Int64("active_requests", gs.ActiveRequests()),
			zap.Duration("timeout", gs.shutdownTimeout),
			zap.Duration("max_wait", gs.maxWaitTime))

		// 通知所有监听 ShutdownChan 的组件：不再接收新请求
		gs.Stop()
	})
}

// Wait 在软超时内等待所有已接受的请求处理完成。
// 超过 shutdownTimeout 仍未排空时继续等到 maxWaitTime；
// 达到 maxWaitTime 则标记强制关闭。幂等，可安全多次调用。
func (gs *EnhancedGracefulShutdown) Wait(ctx context.Context) error {
	var waitErr error
	gs.waitOnce.Do(func() {
		shutdownCtx, cancel := context.WithTimeout(ctx, gs.shutdownTimeout)
		defer cancel()

		maxWaitCtx, maxWaitCancel := context.WithTimeout(ctx, gs.maxWaitTime)
		defer maxWaitCancel()

		done := make(chan struct{})
		go func() {
			gs.wg.Wait()
			close(done)
		}()

		go gs.reportActiveRequests(done)

		select {
		case <-done:
			gs.SetStatus("graceful_shutdown_complete")
			logger.Info("所有请求已处理完成，服务正常关闭")
		case <-shutdownCtx.Done():
			gs.SetStatus("timeout_waiting")
			logger.Warn("软超时到达，等待剩余请求处理完成",
				zap.Int64("remaining_requests", gs.ActiveRequests()))
			select {
			case <-done:
				gs.SetStatus("delayed_shutdown_complete")
				logger.Info("所有请求已处理完成，服务延迟关闭")
			case <-maxWaitCtx.Done():
				gs.forceShutdown.Store(true)
				gs.SetStatus("force_shutdown")
				waitErr = context.DeadlineExceeded
				logger.Error("达到最大等待时间，强制关闭服务",
					zap.Int64("abandoned_requests", gs.ActiveRequests()))
			}
		}

		close(gs.reportStop)
		close(gs.doneChan)
	})
	return waitErr
}

// Shutdown 兼容旧调用方：开始关闭并等待排空（BeginShutdown + Wait）。
func (gs *EnhancedGracefulShutdown) Shutdown(ctx context.Context) error {
	gs.BeginShutdown()
	return gs.Wait(ctx)
}

// reportActiveRequests 定期报告活跃请求数，直到排空完成或 Wait 结束
func (gs *EnhancedGracefulShutdown) reportActiveRequests(done <-chan struct{}) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if active := gs.ActiveRequests(); active > 0 {
				logger.Info("等待请求完成",
					zap.Int64("remaining", active),
					zap.Int64("shutdown_seconds", time.Now().Unix()-gs.shutdownTime.Load()))
			}
		case <-done:
			return
		case <-gs.reportStop:
			return
		}
	}
}

// ShutdownChan 返回一个通道，当开始关闭时会被关闭
func (gs *EnhancedGracefulShutdown) ShutdownChan() <-chan struct{} {
	return gs.StopChan()
}

// DoneChan 返回一个通道，当关闭完成时会被关闭
func (gs *EnhancedGracefulShutdown) DoneChan() <-chan struct{} {
	return gs.doneChan
}

// IsForceShutdown 返回是否是强制关闭
func (gs *EnhancedGracefulShutdown) IsForceShutdown() bool {
	return gs.forceShutdown.Load()
}

// ShutdownTime 返回关闭开始的时间戳
func (gs *EnhancedGracefulShutdown) ShutdownTime() int64 {
	return gs.shutdownTime.Load()
}
