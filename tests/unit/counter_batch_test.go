package unit_test

import (
	"sync"
	"testing"
	"time"

	"github.com/mant7s/qps-counter/internal/config"
	"github.com/mant7s/qps-counter/internal/counter"
	"github.com/stretchr/testify/assert"
)

// windowCfg 构造统一的 1 秒窗口测试配置：100ms 精度，共 16 个槽（2 的幂）。
func windowCfg() *config.CounterConfig {
	return &config.CounterConfig{
		WindowSize: 1 * time.Second,
		SlotNum:    16,
		Precision:  100 * time.Millisecond,
	}
}

// TestIncrByLargeCount 验证 /collect 一次提交较大 count 时，
// 计数必须完整进入窗口，CurrentQPS（1 秒窗口）与提交量完全一致。
func TestIncrByLargeCount(t *testing.T) {
	for _, cType := range []string{counter.ShardedType, counter.LockFreeType} {
		t.Run(cType, func(t *testing.T) {
			cfg := windowCfg()
			cfg.Type = cType
			c := counter.NewCounter(cfg)
			defer c.Stop()

			const batch int64 = 1_000_000
			c.IncrBy(batch)

			got := c.CurrentQPS()
			assert.Equal(t, batch, got,
				"%s: 大批量计入后窗口读数 %d 与提交量 %d 不一致", cType, got, batch)
		})
	}
}

// TestIncrByMixedBatches 验证批量与单条混合计入时总量精确。
func TestIncrByMixedBatches(t *testing.T) {
	for _, cType := range []string{counter.ShardedType, counter.LockFreeType} {
		t.Run(cType, func(t *testing.T) {
			cfg := windowCfg()
			cfg.Type = cType
			c := counter.NewCounter(cfg)
			defer c.Stop()

			var want int64
			batches := []int64{1, 500, 9999, 1, 123456, 7, 88888}
			for _, n := range batches {
				c.IncrBy(n)
				want += n
			}
			for i := 0; i < 100; i++ {
				c.Incr()
				want++
			}

			assert.Equal(t, want, c.CurrentQPS(), "%s: 混合计入读数与提交总量不一致", cType)
		})
	}
}

// TestWindowSlotReuseNoResidualCount 验证时间槽被新窗口复用时，
// 旧窗口的计数不得残留（旧 ShardedWindow 的重复计数缺陷回归测试）。
func TestWindowSlotReuseNoResidualCount(t *testing.T) {
	for _, cType := range []string{counter.ShardedType, counter.LockFreeType} {
		t.Run(cType, func(t *testing.T) {
			cfg := &config.CounterConfig{
				WindowSize: 200 * time.Millisecond,
				SlotNum:    4,
				Precision:  50 * time.Millisecond,
			}
			cfg.Type = cType
			c := counter.NewCounter(cfg)
			defer c.Stop()

			// 第一个窗口计入数据
			c.IncrBy(1000)
			assert.Equal(t, int64(1000), c.CurrentQPS()*int64(cfg.WindowSize)/int64(time.Second))

			// 等待超过整个窗口，旧数据全部过期
			time.Sleep(350 * time.Millisecond)
			assert.Equal(t, int64(0), c.CurrentQPS(), "旧窗口数据应已完全过期")

			// 再等一个窗口周期，强制环形槽位被复用
			time.Sleep(250 * time.Millisecond)

			// 新窗口只计入 10，读数不得包含任何历史残留
			c.IncrBy(10)
			got := c.CurrentQPS() * int64(cfg.WindowSize) / int64(time.Second)
			assert.Equal(t, int64(10), got,
				"%s: 槽位复用后存在历史计数残留，读数 %d", cType, got)
		})
	}
}

// TestIncrByConcurrentNoLossNoDup 并发批量计入：窗口总量必须精确等于提交总量，
// 不允许计数丢失或重复计数（停机排空阶段同样依赖这个不变量）。
func TestIncrByConcurrentNoLossNoDup(t *testing.T) {
	for _, cType := range []string{counter.ShardedType, counter.LockFreeType} {
		t.Run(cType, func(t *testing.T) {
			cfg := windowCfg()
			cfg.Type = cType
			c := counter.NewCounter(cfg)
			defer c.Stop()

			const workers = 50
			const perWorker = 200
			const batch = 100
			var want int64 = workers * perWorker * batch

			var wg sync.WaitGroup
			wg.Add(workers)
			for i := 0; i < workers; i++ {
				go func() {
					defer wg.Done()
					for j := 0; j < perWorker; j++ {
						c.IncrBy(batch)
					}
				}()
			}
			wg.Wait()

			assert.Equal(t, want, c.CurrentQPS(),
				"%s: 并发批量计入存在丢失或重复", cType)
		})
	}
}

// TestIncrByRejectsNonPositive 验证非正数计入被忽略，不会污染窗口。
func TestIncrByRejectsNonPositive(t *testing.T) {
	for _, cType := range []string{counter.ShardedType, counter.LockFreeType} {
		t.Run(cType, func(t *testing.T) {
			cfg := windowCfg()
			cfg.Type = cType
			c := counter.NewCounter(cfg)
			defer c.Stop()

			c.IncrBy(0)
			c.IncrBy(-100)
			assert.Equal(t, int64(0), c.CurrentQPS())
			c.IncrBy(5)
			assert.Equal(t, int64(5), c.CurrentQPS())
		})
	}
}
