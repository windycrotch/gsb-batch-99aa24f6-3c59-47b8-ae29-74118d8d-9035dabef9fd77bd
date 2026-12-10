package gateway

import (
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/joyparty/gokit"
	"github.com/joyparty/nodehub/proto/nh"
	"google.golang.org/grpc/metadata"
)

// errSessionClosed 会话已经关闭，关闭后的下行消息应被丢弃而不是报错
var errSessionClosed = errors.New("session closed")

// closeGracePeriod 关闭会话时等待“正在进行的写操作”结束的最长时间
//
// 弱网下底层Write可能长时间阻塞，关闭会话不能被它拖住；
// 超过这个时间就直接关闭底层连接，让阻塞中的写操作立刻失败，
// 保证同账号旧连接能在1秒内完成关闭。
const closeGracePeriod = 100 * time.Millisecond

// guardedSession 包装Session，保证会话关闭之后不会再有任何下行消息。
//
// 账号重复登录时，网关会把旧会话从会话集合中原子替换出来并关闭。
// 由于下行消息（包括multicast）可能在关闭的同时被并发投递，
// 这里用一个关闭标记 + 正在写操作计数来约束：
//   - 关闭标记置位后，不再允许发起新的写操作；
//   - 已经在进行中的写操作最多等待closeGracePeriod，超时后直接关闭底层连接。
type guardedSession struct {
	inner Session

	closed    atomic.Bool
	sending   atomic.Int32
	closeOnce sync.Once
}

func newGuardedSession(inner Session) *guardedSession {
	return &guardedSession{inner: inner}
}

// Closed 会话是否已经关闭
func (gs *guardedSession) Closed() bool {
	return gs.closed.Load()
}

func (gs *guardedSession) Type() string { return gs.inner.Type() }

func (gs *guardedSession) ID() string { return gs.inner.ID() }

func (gs *guardedSession) SetID(id string) { gs.inner.SetID(id) }

func (gs *guardedSession) SetMetadata(md metadata.MD) { gs.inner.SetMetadata(md) }

func (gs *guardedSession) MetadataCopy() metadata.MD { return gs.inner.MetadataCopy() }

func (gs *guardedSession) Recv(req *nh.Request) error { return gs.inner.Recv(req) }

func (gs *guardedSession) Send(reply *nh.Reply) error {
	if gs.closed.Load() {
		return errSessionClosed
	}

	gs.sending.Add(1)
	defer gs.sending.Add(-1)

	// 双重检查：登记写操作之前可能已经被关闭
	if gs.closed.Load() {
		return errSessionClosed
	}

	return gs.inner.Send(reply)
}

func (gs *guardedSession) LocalAddr() string { return gs.inner.LocalAddr() }

func (gs *guardedSession) RemoteAddr() string { return gs.inner.RemoteAddr() }

func (gs *guardedSession) LastRWTime() time.Time { return gs.inner.LastRWTime() }

func (gs *guardedSession) Close() error {
	var err error

	gs.closeOnce.Do(func() {
		// 先置关闭标记，之后不会再有新的写操作进入
		gs.closed.Store(true)

		// 给正在进行的写操作一点时间自然结束，超时后直接关闭底层连接，
		// 让阻塞中的写操作立刻失败，保证旧连接能在很短时间内关闭
		deadline := time.Now().Add(closeGracePeriod)
		for gs.sending.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}

		err = gs.inner.Close()
	})

	return err
}

func (gs *guardedSession) LogValue() slog.Value { return gs.inner.LogValue() }

// SessionHub 会话集合
//
// 一个账号最多只会保留一条有效会话。所有以账号ID为键的替换操作都是原子的，
// 因此200个并发重连最终只会留下最后一个完成替换的会话，其余旧会话都会被关闭。
type SessionHub struct {
	mu       sync.RWMutex
	sessions *gokit.MapOf[string, Session]
	closed   *atomic.Bool
}

func newSessionHub() *SessionHub {
	return &SessionHub{
		sessions: gokit.NewMapOf[string, Session](),
		closed:   &atomic.Bool{},
	}
}

// Store 存储会话
//
// 注意：Store不做关闭状态判断，保持与历史行为一致；
// 连接建立流程应使用Swap完成“原子替换+关闭检查”。
func (h *SessionHub) Store(sess Session) {
	h.sessions.Store(sess.ID(), sess)
}

// Swap 原子地以sess替换同ID会话，返回被替换下来的旧会话。
//
// 网关已经关闭时返回ok=false，调用者需要自行关闭sess。
func (h *SessionHub) Swap(sess Session) (prev Session, loaded bool, ok bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.closed.Load() {
		return nil, false, false
	}

	prev, loaded = h.sessions.Swap(sess.ID(), sess)
	return prev, loaded, true
}

// Load 根据ID加载会话
func (h *SessionHub) Load(id string) (Session, bool) {
	return h.sessions.Load(id)
}

// Delete 删除会话
//
// 使用CompareAndDelete语义：只有集合中当前对象就是sess时才删除，
// 避免一条被替换的旧连接断开时误删同账号的新连接。
func (h *SessionHub) Delete(sess Session) {
	h.sessions.CompareAndDelete(sess.ID(), sess)
}

// Range 遍历会话
func (h *SessionHub) Range(f func(s Session) bool) {
	h.sessions.Range(func(_ string, value Session) bool {
		return f(value)
	})
}

// Closed 会话集合是否已经关闭（网关正在/已经停止）
func (h *SessionHub) Closed() bool {
	return h.closed.Load()
}

// Close 关闭并清除所有会话，之后Swap会拒绝新会话。
//
// 所有会话并发关闭，避免单个会话的关闭耗时累加影响整体关停时间，
// 保证网关能在30秒内关闭全部会话。
func (h *SessionHub) Close() {
	h.mu.Lock()
	if h.closed.CompareAndSwap(false, true) {
		sessions := make([]Session, 0, 16)
		h.sessions.Range(func(id string, sess Session) bool {
			sessions = append(sessions, sess)
			h.sessions.Delete(id)
			return true
		})
		h.mu.Unlock()

		var wg sync.WaitGroup
		for _, sess := range sessions {
			wg.Add(1)
			go func(sess Session) {
				defer wg.Done()
				_ = sess.Close()
			}(sess)
		}
		wg.Wait()
		return
	}
	h.mu.Unlock()
}
