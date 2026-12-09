package counter

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mant7s/qps-counter/internal/logger"
)

// GracefulShutdown 提供优雅关闭功能，确保所有请求都被处理完成。
// 与 EnhancedGracefulShutdown 相同，StartRequest 与 Shutdown 的状态判定
// 在同一把锁内完成，保证关闭开始后不会再接受任何新请求。
type GracefulShutdown struct {
	shutdownTimeout time.Duration
	shutdownChan    chan struct{}
	doneChan        chan struct{}
	wg              sync.WaitGroup
	shutdownOnce    sync.Once
	shutdownStarted atomic.Bool
	mu              sync.Mutex
}

// NewGracefulShutdown 创建一个新的优雅关闭管理器
func NewGracefulShutdown(timeout time.Duration) *GracefulShutdown {
	return &GracefulShutdown{
		shutdownTimeout: timeout,
		shutdownChan:    make(chan struct{}),
		doneChan:        make(chan struct{}),
	}
}

// StartRequest 标记一个新请求的开始；关闭开始后必然返回 false。
func (gs *GracefulShutdown) StartRequest() bool {
	if gs.shutdownStarted.Load() {
		return false
	}

	gs.mu.Lock()
	defer gs.mu.Unlock()
	if gs.shutdownStarted.Load() {
		return false
	}
	gs.wg.Add(1)
	return true
}

// EndRequest 标记一个请求的结束
func (gs *GracefulShutdown) EndRequest() {
	gs.wg.Done()
}

// IsShuttingDown 返回是否已经开始关闭
func (gs *GracefulShutdown) IsShuttingDown() bool {
	return gs.shutdownStarted.Load()
}

// Shutdown 开始优雅关闭过程
func (gs *GracefulShutdown) Shutdown(ctx context.Context) error {
	gs.shutdownOnce.Do(func() {
		gs.mu.Lock()
		gs.shutdownStarted.Store(true)
		gs.mu.Unlock()

		logger.Info("开始优雅关闭服务...")
		close(gs.shutdownChan)

		shutdownCtx, cancel := context.WithTimeout(ctx, gs.shutdownTimeout)
		defer cancel()

		done := make(chan struct{})
		go func() {
			gs.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			logger.Info("所有请求已处理完成，服务关闭")
		case <-shutdownCtx.Done():
			logger.Warn("关闭超时，强制关闭服务")
		}

		close(gs.doneChan)
	})

	return nil
}

// ShutdownChan 返回一个通道，当开始关闭时会被关闭
func (gs *GracefulShutdown) ShutdownChan() <-chan struct{} {
	return gs.shutdownChan
}

// DoneChan 返回一个通道，当关闭完成时会被关闭
func (gs *GracefulShutdown) DoneChan() <-chan struct{} {
	return gs.doneChan
}
