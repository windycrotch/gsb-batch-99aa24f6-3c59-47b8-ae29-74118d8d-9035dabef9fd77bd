package zero

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// shutdownGrace is the maximum time Stop waits for in-flight sessions,
// broadcasts and heartbeat goroutines to finish before returning.
const shutdownGrace = 3 * time.Second

// SocketService is a lightweight TCP long-connection service.
type SocketService struct {
	onMessage    func(*Session, *Message)
	onConnect    func(*Session)
	onDisconnect func(*Session, error)

	sessions  *sync.Map
	sessionWg sync.WaitGroup

	hbInterval time.Duration
	hbTimeout  time.Duration
	laddr      string
	status     int32 // one of ST*, accessed atomically
	listener   net.Listener

	stopMu     sync.Mutex
	stopCh     chan struct{}
	stopOnce   sync.Once
	stopReason error
	servExited chan struct{}
}

// NewSocketService create a new socket service
func NewSocketService(laddr string) (*SocketService, error) {
	l, err := net.Listen("tcp", laddr)
	if err != nil {
		return nil, err
	}

	s := &SocketService{
		sessions:   &sync.Map{},
		stopCh:     make(chan struct{}),
		servExited: make(chan struct{}),
		hbInterval: 0,
		hbTimeout:  0,
		laddr:      laddr,
		status:     STInited,
		listener:   l,
	}

	return s, nil
}

// RegMessageHandler register message handler
func (s *SocketService) RegMessageHandler(handler func(*Session, *Message)) {
	s.onMessage = handler
}

// RegConnectHandler register connect handler
func (s *SocketService) RegConnectHandler(handler func(*Session)) {
	s.onConnect = handler
}

// RegDisconnectHandler register disconnect handler
func (s *SocketService) RegDisconnectHandler(handler func(*Session, error)) {
	s.onDisconnect = handler
}

// Serv starts accepting and blocks until Stop is called. It returns the
// shutdown reason (nil for an orderly Stop).
func (s *SocketService) Serv() error {
	atomic.StoreInt32(&s.status, STRunning)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.acceptLoop(ctx)

	<-s.stopCh
	atomic.StoreInt32(&s.status, STStopping)

	// 1. Stop accepting new connections.
	_ = s.listener.Close()

	// 2. Close every live session. This unblocks the read/write loops and
	//    allows in-flight broadcasts to fail fast on those sessions.
	s.sessions.Range(func(k, v interface{}) bool {
		v.(*Session).GetConn().Close()
		return true
	})

	// 3. Wait for all per-connection goroutines (including heartbeat
	//    watchers) to finish their cleanup, bounded by the grace period.
	done := make(chan struct{})
	go func() {
		s.sessionWg.Wait()
		close(done)
	}()

	var waitErr error
	select {
	case <-done:
	case <-time.After(shutdownGrace):
		waitErr = errors.New("shutdown timed out waiting for sessions to terminate")
	}

	atomic.StoreInt32(&s.status, STStop)
	close(s.servExited)

	s.stopMu.Lock()
	reason := s.stopReason
	s.stopMu.Unlock()
	if reason != nil {
		return reason
	}
	return waitErr
}

func (s *SocketService) acceptLoop(ctx context.Context) {
	for {
		c, err := s.listener.Accept()
		if err != nil {
			// Listener closed by an orderly shutdown: stop quietly.
			if atomic.LoadInt32(&s.status) != STRunning {
				return
			}
			// Transient accept error: surface it as a shutdown trigger.
			s.Stop(err.Error())
			return
		}

		s.sessionWg.Add(1)
		go s.connectHandler(ctx, c)
	}
}

func (s *SocketService) connectHandler(ctx context.Context, c net.Conn) {
	defer s.sessionWg.Done()

	conn := NewConn(c, s.hbInterval, s.hbTimeout)
	session := NewSession(conn)
	s.sessions.Store(session.GetSessionID(), session)

	// Removal from the online set happens exactly once here, when the
	// connection's Done channel fires.
	go func() {
		<-conn.Done()
		s.sessions.Delete(session.GetSessionID())
	}()

	if s.onConnect != nil {
		s.onConnect(session)
	}

	// Dispatch decoded inbound business messages until the connection ends.
	go func() {
		ch := conn.MessageCh()
		for {
			select {
			case msg := <-ch:
				if s.onMessage != nil {
					s.onMessage(session, msg)
				}
			case <-conn.Done():
				return
			}
		}
	}()

	conn.serve(ctx, s.stopCh)

	// conn.serve only returns once the read/write loops have terminated and
	// the raw socket is closed. Fire the disconnect callback exactly once.
	if s.onDisconnect != nil {
		s.onDisconnect(session, conn.Err())
	}
}

// GetStatus get socket service status
func (s *SocketService) GetStatus() int {
	return int(atomic.LoadInt32(&s.status))
}

// Addr returns the address the service is listening on. Useful with port 0
// to discover the ephemeral port assigned by the OS.
func (s *SocketService) Addr() net.Addr {
	return s.listener.Addr()
}

// Stop requests an orderly shutdown. It is safe to call concurrently and
// multiple times; subsequent calls are no-ops.
func (s *SocketService) Stop(reason string) {
	s.stopOnce.Do(func() {
		s.stopMu.Lock()
		s.stopReason = errors.New(reason)
		s.stopMu.Unlock()
		close(s.stopCh)
	})
}

// WaitForStop blocks until Serv has completed its shutdown, or timeout.
// It returns true when the service has fully stopped within the timeout.
func (s *SocketService) WaitForStop(timeout time.Duration) bool {
	select {
	case <-s.servExited:
		return true
	case <-time.After(timeout):
		return false
	}
}

// SetHeartBeat set heart beat. hbInterval is the period of server->client
// heartbeat frames; hbTimeout is the idle timeout after which a connection
// receiving no data at all is declared offline.
func (s *SocketService) SetHeartBeat(hbInterval time.Duration, hbTimeout time.Duration) error {
	if atomic.LoadInt32(&s.status) == STRunning {
		return errors.New("can't set heart beat on service running")
	}

	s.hbInterval = hbInterval
	s.hbTimeout = hbTimeout

	return nil
}

// GetConnsCount get the number of currently online connections.
func (s *SocketService) GetConnsCount() int {
	var count int
	s.sessions.Range(func(k, v interface{}) bool {
		count++
		return true
	})
	return count
}

// Unicast sends a message to one session. It is safe against dead or
// dying sessions: an unknown session ID or a failed/closed connection simply
// returns an error instead of panicking or blocking.
func (s *SocketService) Unicast(sid string, msg *Message) error {
	v, ok := s.sessions.Load(sid)
	if !ok {
		return errSessionNotFound
	}
	session := v.(*Session)
	return session.GetConn().SendMessage(msg)
}

// Broadcast delivers one message to every session that is online at the
// moment of the call.
//
// Guarantees:
//   - each online session is offered the message exactly once (sync.Map
//     visits every key once, and a successful SendMessage enqueues exactly
//     one frame drained by the single writer);
//   - never blocks: SendMessage is non-blocking and a saturated/dead peer is
//     disconnected on the spot rather than stalling the range;
//   - the message is encoded once and shared immutably across sessions.
func (s *SocketService) Broadcast(msg *Message) error {
	pkg, err := Encode(msg)
	if err != nil {
		return err
	}

	var firstErr error
	s.sessions.Range(func(k, v interface{}) bool {
		session := v.(*Session)
		if err := session.GetConn().sendPacket(pkg); err != nil && firstErr == nil {
			firstErr = err
		}
		return true
	})
	return firstErr
}
