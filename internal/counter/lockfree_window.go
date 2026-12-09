package counter

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mant7s/qps-counter/internal/config"
)

// atomicBucket 是某一时间槽（precision 对齐）的计数桶。
// 槽位翻转时整体替换 *bucket（通过 atomic.Pointer 的 CAS 发布），
// 新桶的 count 在发布前初始化，发布后只做 Add，从根本上避免
// “旧桶计数残留”与“先 Add 后 Store 覆盖”两类竞态。
type atomicBucket struct {
	start int64 // 桶起始时间（UnixNano，按 precision 对齐）
	count atomic.Int64
}

// LockFreeWindow 基于原子操作的环形时间窗口计数器。
type LockFreeWindow struct {
	config    *config.CounterConfig
	slots     []atomic.Pointer[atomicBucket]
	precision int64
	mask      int64 // len(slots)-1，槽位数保证为 2 的幂
	stopOnce  sync.Once
	stopChan  chan struct{}

	// 累计计入的事件总数（单调递增，不再周期性重置，避免与读路径竞争）
	totalCount atomic.Int64
}

func NewLockFree(cfg *config.CounterConfig) *LockFreeWindow {
	bucketsPerWindow := int(cfg.WindowSize/cfg.Precision) + 2
	// 槽位数量向上取整到 2 的幂，便于用掩码取模；
	// 至少覆盖整个窗口再加 2 个冗余槽，保证窗口内不会发生槽位覆盖。
	size := cfg.SlotNum
	if size < bucketsPerWindow {
		size = bucketsPerWindow
	}
	pow2 := 1
	for pow2 < size {
		pow2 <<= 1
	}

	w := &LockFreeWindow{
		config:    cfg,
		slots:     make([]atomic.Pointer[atomicBucket], pow2),
		precision: int64(cfg.Precision),
		mask:      int64(pow2 - 1),
		stopChan:  make(chan struct{}),
	}
	// 预分配空桶，避免读路径出现 nil 判空
	for i := range w.slots {
		w.slots[i].Store(&atomicBucket{})
	}
	return w
}

func (lfw *LockFreeWindow) Incr() {
	lfw.IncrBy(1)
}

// IncrBy 一次性把 n 计入当前时间槽。整个计入过程无锁，
// 大批量 /collect 与单条事件走同一条原子路径，不丢不重。
func (lfw *LockFreeWindow) IncrBy(n int64) {
	if n <= 0 {
		return
	}
	now := time.Now().UnixNano()
	bucketStart := now - (now % lfw.precision)
	idx := (now / lfw.precision) & lfw.mask
	slot := &lfw.slots[idx]

	// 仅在极端调度延迟（goroutine 被挂起超过一个窗口）下才可能进入
	// “槽位已被更晚的桶占据”分支，此时让步后重试，并设置上界保证必然终止。
	const maxYields = 128
	for yields := 0; ; yields++ {
		current := slot.Load()
		switch {
		case current.start == bucketStart:
			// 正常路径：桶已发布，仅做原子累加
			current.count.Add(n)
			lfw.totalCount.Add(n)
			return
		case current.start < bucketStart:
			// 空槽或过期桶：构造新桶并 CAS 发布。
			// 新桶 count 在发布前初始化，CAS 失败者下一轮走 Add 分支。
			newBucket := &atomicBucket{start: bucketStart}
			newBucket.count.Store(n)
			if slot.CompareAndSwap(current, newBucket) {
				lfw.totalCount.Add(n)
				return
			}
			// CAS 失败说明有并发写者，重新读取后重试
		default:
			// current.start > bucketStart：本 goroutine 的时间桶已落后于
			// 环形槽中现存的桶。让步等待；超过上界后为保证不丢计数，
			// 计入当前槽（仅在极端挂起场景发生，窗口统计不受常规流量影响）。
			if yields >= maxYields {
				slot.Load().count.Add(n)
				lfw.totalCount.Add(n)
				return
			}
			runtime.Gosched()
		}
	}
}

func (lfw *LockFreeWindow) CurrentQPS() int64 {
	now := time.Now().UnixNano()
	windowStart := now - int64(lfw.config.WindowSize)

	var total int64
	for i := range lfw.slots {
		b := lfw.slots[i].Load()
		if b.start >= windowStart {
			total += b.count.Load()
		}
	}

	// 折算为每秒事件数；窗口为 1s 时即窗口内总量
	return total * int64(time.Second) / int64(lfw.config.WindowSize)
}

// TotalCount 返回进程生命周期内累计计入的事件总数（供测试与观测使用）。
func (lfw *LockFreeWindow) TotalCount() int64 {
	return lfw.totalCount.Load()
}

func (lfw *LockFreeWindow) Stop() {
	lfw.stopOnce.Do(func() { close(lfw.stopChan) })
}
