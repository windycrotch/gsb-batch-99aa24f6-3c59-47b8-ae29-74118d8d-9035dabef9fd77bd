package counter

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mant7s/qps-counter/internal/config"
)

// slot 是一个时间槽（按 precision 对齐）。当环形数组复用该位置时，
// 必须同时重置 start 与 count，旧窗口的计数不得残留到新窗口。
type slot struct {
	start int64 // 槽起始时间（UnixNano）
	count int64
}

type shard struct {
	mu    sync.Mutex
	slots []slot
}

// ShardedWindow 分片环形时间窗口计数器。
// 分片选择采用原子轮询（round-robin），保证高并发下各分片负载均匀，
// 避免旧实现中“同一时间桶的所有请求哈希到同一分片”的热点问题。
type ShardedWindow struct {
	config     *config.CounterConfig
	shards     []*shard
	precision  int64
	mask       int64 // 每个分片内槽位数为 2 的幂
	rr         atomic.Uint64
	stopOnce   sync.Once
	stopChan   chan struct{}
	totalCount atomic.Int64 // 进程生命周期内累计计入的事件总数
}

func NewSharded(cfg *config.CounterConfig) Counter {
	shardNum := runtime.NumCPU() * 4
	if shardNum < 1 {
		shardNum = 4
	}

	// 每个分片的槽位至少覆盖整个窗口并留 2 个冗余槽，
	// 保证窗口内不会发生槽位覆盖；向上取整到 2 的幂以便掩码取模。
	bucketsPerWindow := int(cfg.WindowSize/cfg.Precision) + 2
	size := cfg.SlotNum
	if size < bucketsPerWindow {
		size = bucketsPerWindow
	}
	slotPow2 := 1
	for slotPow2 < size {
		slotPow2 <<= 1
	}

	sw := &ShardedWindow{
		config:    cfg,
		shards:    make([]*shard, shardNum),
		precision: int64(cfg.Precision),
		mask:      int64(slotPow2 - 1),
		stopChan:  make(chan struct{}),
	}
	for i := range sw.shards {
		sw.shards[i] = &shard{slots: make([]slot, slotPow2)}
	}
	return sw
}

func (sw *ShardedWindow) Incr() {
	sw.IncrBy(1)
}

// IncrBy 一次性把 n 计入当前时间槽。
// 槽位被新时间桶复用时先清零，杜绝旧计数残留造成的重复统计。
func (sw *ShardedWindow) IncrBy(n int64) {
	if n <= 0 {
		return
	}

	now := time.Now().UnixNano()
	bucketStart := now - (now % sw.precision)
	slotIdx := (now / sw.precision) & sw.mask

	// 原子轮询选择分片，事件在分片中均匀分布
	shardID := sw.rr.Add(1) % uint64(len(sw.shards))
	s := sw.shards[shardID]

	s.mu.Lock()
	target := &s.slots[slotIdx]
	if target.start != bucketStart {
		// 环形复用：新时间桶，旧计数必须丢弃
		target.start = bucketStart
		target.count = 0
	}
	target.count += n
	s.mu.Unlock()

	sw.totalCount.Add(n)
}

func (sw *ShardedWindow) CurrentQPS() int64 {
	now := time.Now().UnixNano()
	windowStart := now - int64(sw.config.WindowSize)

	var total int64
	for _, s := range sw.shards {
		s.mu.Lock()
		for i := range s.slots {
			if s.slots[i].start >= windowStart {
				total += s.slots[i].count
			}
		}
		s.mu.Unlock()
	}

	return total * int64(time.Second) / int64(sw.config.WindowSize)
}

// TotalCount 返回进程生命周期内累计计入的事件总数（供测试与观测使用）。
func (sw *ShardedWindow) TotalCount() int64 {
	return sw.totalCount.Load()
}

func (sw *ShardedWindow) Stop() {
	sw.stopOnce.Do(func() { close(sw.stopChan) })
}
