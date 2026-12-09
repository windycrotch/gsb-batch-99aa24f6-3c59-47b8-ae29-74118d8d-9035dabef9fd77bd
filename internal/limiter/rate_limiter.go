package limiter

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/mant7s/qps-counter/internal/logger"
	"go.uber.org/zap"
)

// RateLimiter 提供基于令牌桶算法的限流功能。
//
// 开关语义（关键不变量）：
//   - 禁用（enabled=false）期间 Allow 直接放行，且完全不触碰令牌桶状态，
//     因此禁用期间到达的请求不会消耗、也不会积累任何令牌；
//   - 重新启用时令牌桶被重置为一个全新的桶（令牌数=burst、基准时间=启用时刻），
//     不会把禁用期间的时间折算成突发令牌，保证重开后立即按配置的 rate/burst 生效。
type RateLimiter struct {
	rate          int64       // 每秒允许的请求数
	burstSize     int64       // 突发请求容量
	tokens        float64     // 当前可用令牌数（浮点，避免亚秒补充被整数截断）
	lastRefill    time.Time   // 上次令牌计算的基准时间
	enabled       atomic.Bool // 是否启用限流；读路径无锁
	mu            sync.Mutex  // 保护令牌桶字段与开关切换
	adaptive      bool        // 是否启用自适应限流（保留配置语义）
	rejectedCount int64       // 被拒绝的请求计数
	totalCount    int64       // 总请求计数（仅统计真正经过限流判定的请求）
}

// NewRateLimiter 创建一个新的限流器，初始令牌桶被填满。
func NewRateLimiter(rate, burstSize int64, adaptive bool) *RateLimiter {
	rl := &RateLimiter{
		rate:       rate,
		burstSize:  burstSize,
		tokens:     float64(burstSize),
		lastRefill: time.Now(),
		adaptive:   adaptive,
	}
	rl.enabled.Store(true)
	return rl
}

// Allow 检查是否允许当前请求通过。
// 限流关闭时无锁直接放行，且不读取、不修改任何令牌桶状态。
func (rl *RateLimiter) Allow() bool {
	// 快速路径：无锁读取开关，禁用期间不得消耗令牌
	if !rl.enabled.Load() {
		return true
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()

	// 双重检查：拿到锁后可能刚好被禁用/重开，以桶内 enabled 状态为准
	if !rl.enabled.Load() {
		return true
	}

	rl.totalCount++

	now := time.Now()
	// 按真实流逝时间补充令牌，亚秒级补充不再被整数截断
	elapsed := now.Sub(rl.lastRefill).Seconds()
	if elapsed > 0 {
		rl.tokens += elapsed * float64(rl.rate)
		if rl.tokens > float64(rl.burstSize) {
			rl.tokens = float64(rl.burstSize)
		}
		rl.lastRefill = now
	}

	if rl.tokens >= 1 {
		rl.tokens--
		return true
	}

	rl.rejectedCount++
	if rl.rejectedCount%100 == 0 { // 每100次拒绝记录一次日志，避免日志过多
		logger.Warn("请求被限流器拒绝",
			zap.Int64("rejected_count", rl.rejectedCount),
			zap.Int64("total_count", rl.totalCount),
			zap.Float64("reject_rate", float64(rl.rejectedCount)/float64(rl.totalCount)),
		)
	}
	return false
}

// SetRate 动态调整限流速率。
// 不改变当前令牌数；若限流处于关闭状态，新速率会在下次启用时随新桶一起生效。
func (rl *RateLimiter) SetRate(newRate int64) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.rate = newRate
	logger.Info("限流器速率已调整", zap.Int64("new_rate", newRate))
}

// SetEnabled 启用或禁用限流器。
//
// false -> true（重新开启）时，令牌桶重置为全新状态，杜绝禁用期间
// 时间被折算成令牌导致的“重开即大量放行”。
// true -> false 时仅翻转标志，令牌桶冻结，且禁用期间 Allow 不会访问它。
func (rl *RateLimiter) SetEnabled(enabled bool) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	previous := rl.enabled.Load()
	rl.enabled.Store(enabled)

	if enabled && !previous {
		// 重新开启：全新令牌桶，立即按配置速率与突发容量生效
		rl.tokens = float64(rl.burstSize)
		rl.lastRefill = time.Now()
		logger.Info("限流器已重新启用，令牌桶已重置",
			zap.Int64("rate", rl.rate),
			zap.Int64("burst", rl.burstSize))
	}
	logger.Info("限流器状态已更改", zap.Bool("enabled", enabled))
}

// IsEnabled 返回限流器当前是否启用。
func (rl *RateLimiter) IsEnabled() bool {
	return rl.enabled.Load()
}

// GetStats 获取限流器统计信息。
func (rl *RateLimiter) GetStats() map[string]interface{} {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	return map[string]interface{}{
		"rate":           rl.rate,
		"burst_size":     rl.burstSize,
		"current_tokens": int64(rl.tokens),
		"enabled":        rl.enabled.Load(),
		"rejected_count": rl.rejectedCount,
		"total_count":    rl.totalCount,
		"reject_rate":    float64(rl.rejectedCount) / float64(max(rl.totalCount, 1)),
	}
}

// 辅助函数，返回两个int64中的较大值
func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// SetTokensForTest 设置当前可用令牌数，仅用于测试
func (rl *RateLimiter) SetTokensForTest(tokens int64) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.tokens = float64(tokens)
	rl.lastRefill = time.Now()
}
