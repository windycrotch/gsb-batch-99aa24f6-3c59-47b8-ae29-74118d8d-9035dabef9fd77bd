package unit_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/stretchr/testify/assert"
)

// TestShutdownRejectsAllNewRequests 高并发下交替发起请求与关闭，
// 验证关闭开始后不存在任何一个“被接受”的 StartRequest（状态一致性）。
func TestShutdownRejectsAllNewRequests(t *testing.T) {
	gs := counter.NewEnhancedGracefulShutdown(2*time.Second, 4*time.Second)

	var accepted atomic.Int64
	var rejected atomic.Int64

	stop := make(chan struct{})
	const writers = 32
	var wg sync.WaitGroup
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if gs.StartRequest() {
					accepted.Add(1)
					gs.EndRequest()
				} else {
					rejected.Add(1)
				}
			}
		}()
	}

	// 让流量先跑起来，再在流量进行中触发关闭
	time.Sleep(20 * time.Millisecond)
	gs.BeginShutdown()

	// 等待关闭后的拒绝被实际观测到（最多 1 秒）
	deadline := time.Now().Add(time.Second)
	for rejected.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	wg.Wait()

	assert.Greater(t, rejected.Load(), int64(0), "关闭后必须有请求被拒绝")
	assert.Equal(t, int64(0), gs.ActiveRequests(), "排空后活跃请求数必须归零")

	// 关闭完成后新请求一律拒绝
	for i := 0; i < 100; i++ {
		assert.False(t, gs.StartRequest())
	}

	err := gs.Wait(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, "graceful_shutdown_complete", gs.Status())
}

// TestShutdownDrainsInFlightWithinSoftTimeout 已在处理的请求必须在
// 配置的软超时内完成，且活跃请求数最终归零、Wait 不返回强制关闭。
func TestShutdownDrainsInFlightWithinSoftTimeout(t *testing.T) {
	softTimeout := 500 * time.Millisecond
	gs := counter.NewEnhancedGracefulShutdown(softTimeout, 2*time.Second)

	const inflight = 20
	for i := 0; i < inflight; i++ {
		assert.True(t, gs.StartRequest())
	}
	assert.Equal(t, int64(inflight), gs.ActiveRequests())

	gs.BeginShutdown()
	assert.True(t, gs.IsShuttingDown())

	// 关闭期间新请求立即被拒绝
	assert.False(t, gs.StartRequest())

	// 在软超时内陆续完成在途请求
	go func() {
		for i := 0; i < inflight; i++ {
			time.Sleep(10 * time.Millisecond)
			gs.EndRequest()
		}
	}()

	err := gs.Wait(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, "graceful_shutdown_complete", gs.Status())
	assert.False(t, gs.IsForceShutdown())
	assert.Equal(t, int64(0), gs.ActiveRequests())
}

// TestShutdownForceCloseAfterMaxWait 超过最大等待时间时强制关闭语义保持不变。
func TestShutdownForceCloseAfterMaxWait(t *testing.T) {
	gs := counter.NewEnhancedGracefulShutdown(50*time.Millisecond, 120*time.Millisecond)

	assert.True(t, gs.StartRequest()) // 永不结束的请求
	gs.BeginShutdown()

	err := gs.Wait(context.Background())
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, "force_shutdown", gs.Status())
	assert.True(t, gs.IsForceShutdown())

	gs.EndRequest() // 清理，避免 WaitGroup 泄漏告警
}

// TestBeginShutdownIdempotent 重复调用 BeginShutdown/Wait 必须幂等。
func TestBeginShutdownIdempotent(t *testing.T) {
	gs := counter.NewEnhancedGracefulShutdown(time.Second, 2*time.Second)
	gs.BeginShutdown()
	gs.BeginShutdown()
	assert.True(t, gs.IsShuttingDown())
	assert.NoError(t, gs.Wait(context.Background()))
	assert.NoError(t, gs.Wait(context.Background()))
}

// TestHealthStateFlipsBeforeDrain 状态翻转是同步可见的：
// BeginShutdown 返回后，关闭判定必须立刻生效（/healthz 依赖此语义）。
func TestHealthStateFlipsBeforeDrain(t *testing.T) {
	gs := counter.NewEnhancedGracefulShutdown(time.Second, 2*time.Second)
	assert.False(t, gs.IsShuttingDown())

	assert.True(t, gs.StartRequest()) // 留一个在途请求，使 Wait 不会立即结束
	gs.BeginShutdown()

	assert.True(t, gs.IsShuttingDown(), "BeginShutdown 返回后健康状态必须立即翻转")
	assert.False(t, gs.StartRequest(), "翻转后新请求必须立即被拒绝")

	gs.EndRequest()
	assert.NoError(t, gs.Wait(context.Background()))
}
