package unit_test

import (
	"sync"
	"testing"
	"time"

	"github.com/mant7s/qps-counter/internal/limiter"
	"github.com/stretchr/testify/assert"
)

// TestRateLimiterToggleSemantics 验证限流开关的核心不变量：
//  1. 关闭期间到达的请求不消耗任何令牌（桶状态冻结）；
//  2. 重新开启后令牌桶被重置，立即按配置 rate/burst 生效，
//     不会把关闭期间的时间折算成突发令牌而大量放行。
func TestRateLimiterToggleSemantics(t *testing.T) {
	rate := int64(10)
	burst := int64(5)
	rl := limiter.NewRateLimiter(rate, burst, false)

	// 先把令牌消耗到 0
	for i := 0; i < int(burst); i++ {
		assert.True(t, rl.Allow())
	}
	assert.False(t, rl.Allow(), "令牌耗尽后应拒绝")

	// 关闭限流，期间任意请求都应放行
	rl.SetEnabled(false)
	for i := 0; i < 200; i++ {
		assert.True(t, rl.Allow(), "限流关闭期间必须放行")
	}

	// 关闭维持一段时间（大于一个补充周期），确认这段时间不会积累令牌
	time.Sleep(300 * time.Millisecond)
	stats := rl.GetStats()
	assert.Equal(t, false, stats["enabled"])
	// 关闭期间 total_count 不应增加（请求没有进入限流判定）
	assert.Equal(t, int64(burst+1), stats["total_count"], "关闭期间的请求不得计入限流统计")

	// 重新开启：新桶只含 burst 个令牌，而不是 burst + rate*关闭时长
	rl.SetEnabled(true)
	allowed := 0
	for i := 0; i < int(burst)+5; i++ {
		if rl.Allow() {
			allowed++
		}
	}
	assert.Equal(t, int(burst), allowed,
		"重开后应严格按突发容量 %d 放行，实际放行 %d（疑似关闭期间令牌泄漏）", burst, allowed)
}

// TestRateLimiterReEnableImmediateEffect 重开后短时间突发压测，
// 放行数量不得超过 burst + 极短时间内按 rate 补充的令牌。
func TestRateLimiterReEnableImmediateEffect(t *testing.T) {
	rate := int64(100)
	burst := int64(10)
	rl := limiter.NewRateLimiter(rate, burst, false)

	rl.SetEnabled(false)
	time.Sleep(200 * time.Millisecond) // 关闭一段时间
	rl.SetEnabled(true)

	// 重开后立刻并发冲击，全部判定在约几十毫秒内完成
	var wg sync.WaitGroup
	var allowed int64
	var mu sync.Mutex
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rl.Allow() {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	// 上界：burst 个初始令牌 + 判定耗时内补充的令牌。
	// 判定应在 50ms 内完成，补充不超过 rate/20=5 个；留 2 倍余量。
	upperBound := burst + 10
	assert.LessOrEqual(t, allowed, int64(upperBound),
		"重开后大量放行：%d 个请求通过，超过突发容量上界 %d", allowed, upperBound)
	assert.GreaterOrEqual(t, allowed, burst, "重开后至少应放行突发容量内的请求")
}

// TestRateLimiterSubSecondRefill 验证亚秒级令牌补充不再被整数截断。
func TestRateLimiterSubSecondRefill(t *testing.T) {
	rate := int64(100) // 100/s，10ms 可补充 1 个
	burst := int64(1)
	rl := limiter.NewRateLimiter(rate, burst, false)

	assert.True(t, rl.Allow()) // 用掉唯一的初始令牌
	assert.False(t, rl.Allow())

	time.Sleep(25 * time.Millisecond) // 应补充约 2.5 个令牌
	// 旧实现按 int64 截断秒，25ms 补充 0 个令牌；新实现应已补充
	assert.True(t, rl.Allow(), "亚秒级时间内应能补充令牌")
}
