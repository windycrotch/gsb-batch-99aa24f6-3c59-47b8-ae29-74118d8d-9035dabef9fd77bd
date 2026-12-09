package counter

import (
	"github.com/mant7s/qps-counter/internal/config"
)

// Counter 计数窗口抽象。
// IncrBy 一次性把 n（n>0）计入当前时间槽，保证大批量 /collect 请求
// 与单条请求走同一条原子路径，不会因为逐条累加而丢失或重复计数。
type Counter interface {
	// Incr 计入 1 个事件，等价于 IncrBy(1)。
	Incr()
	// IncrBy 一次性计入 n 个事件（n 必须为正数）。
	IncrBy(n int64)
	// CurrentQPS 返回最近一个统计窗口折算的每秒事件数。
	CurrentQPS() int64
	// Stop 释放后台资源。
	Stop()
}

type Type string

const (
	ShardedType  = "sharded"
	LockFreeType = "lockfree"
)

// NewCounter 配置驱动创建
func NewCounter(cfg *config.CounterConfig) Counter {
	switch cfg.Type {
	case LockFreeType:
		return NewLockFree(cfg)
	default:
		return NewSharded(cfg)
	}
}
