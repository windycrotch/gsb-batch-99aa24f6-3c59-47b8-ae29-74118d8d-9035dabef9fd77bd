// server.go defines Server and manages listener startup and shutdown.

package server

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// Server manages the self-hosted tunnel server.
// holds the state of the server and handles incoming connections.
type Server struct {
	domain            string
	controlPort       int           // port for client connections
	publicPort        int           // port for public http connections
	token             string        // auth token required for tunnel registry(optional)
	controlTimeout    time.Duration // after this duration of no client activity, connection is closed
	handshakeTimeout  time.Duration
	dataWaitTimeout   time.Duration // max time a public request waits for a parked data channel
	maxHandshakeBytes int
	tunnels           sync.Map // subdomain -> ClientConnection (current generation)

	// regMu serializes routing-table generation transitions (install / CAS
	// removal). It is separate from the per-generation lifecycle locks.
	regMu      sync.Mutex
	generation uint64 // monotonic registration generation counter

	conns           *connTracker // every accepted connection, for shutdown cleanup
	stopOnce        sync.Once
	stopped         chan struct{}
	controlListener net.Listener
	publicListener  net.Listener
	ready           chan struct{}
}

const (
	defaultDataConnBuffer   = 10
	defaultControlTimeout   = 60 * time.Second // after this duration of no client activity, connection is closed
	defaultHandshakeTimeout = 5 * time.Second
	defaultDataWaitTimeout  = 5 * time.Second // wait for a free data channel before 504
	maxHandshakeBytes       = 4 * 1024        // 4kb max handshake otherwise it can lead to buffer overflow
)

// ClientConnection represents one registered client generation for a
// subdomain. The dataConns channel is the tenant's bounded quota queue
// (capacity defaultDataConnBuffer). life carries the generation-scoped
// convergence state shared by copies of this value loaded from tunnels.
type ClientConnection struct {
	conn          net.Conn
	subdomain     string
	dataConns     chan net.Conn
	sessionSecret string

	generation uint64
	life       *sessionLife
}

// NewServer creates a new server.
func NewServer(domain string, controlPort, publicPort int) *Server {
	return &Server{
		domain:            domain, // e.g. localtunnel.me
		controlPort:       controlPort,
		publicPort:        publicPort,
		controlTimeout:    defaultControlTimeout,
		handshakeTimeout:  defaultHandshakeTimeout,
		dataWaitTimeout:   defaultDataWaitTimeout,
		maxHandshakeBytes: maxHandshakeBytes,
		conns:             newConnTracker(),
		stopped:           make(chan struct{}),
		ready:             make(chan struct{}), // Used by Listeners to signal readiness.
	}
}

func (s *Server) WithToken(token string) *Server {
	s.token = strings.TrimSpace(token)
	return s
}

// Start runs the server. It blocks until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {

	// 1. Bind the control listener
	ctrlAddr := fmt.Sprintf(":%d", s.controlPort)
	ctrlLn, err := net.Listen("tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("failed to bind control server to port %d: %w", s.controlPort, err)
	}
	s.controlListener = &trackedListener{Listener: ctrlLn, tracker: s.conns}

	// 2. Bind public listener
	pubAddr := fmt.Sprintf(":%d", s.publicPort)
	pubLn, err := net.Listen("tcp", pubAddr)

	if err != nil {
		_ = s.controlListener.Close()
		return fmt.Errorf("failed to bind public server to port %d: %w", s.publicPort, err)
	}
	s.publicListener = &trackedListener{Listener: pubLn, tracker: s.conns}

	// 3. Signal ready
	close(s.ready)

	// 4. Setup error channel to catch startup/runtime errors
	errChan := make(chan error, 2)

	// start control plane
	go func() {

		if err := s.startControlPlane(); err != nil {
			errChan <- err
		}
	}()

	// start public server
	go func() {
		if err := s.startPublicServer(); err != nil {
			errChan <- err
		}
	}()

	// Wait for either error or ctx to be done
	select {
	case err := <-errChan:
		_ = s.Stop()
		return err
	case <-ctx.Done():
		return s.Stop()
	}
}

// Ready returns a channel that is closed when the server is ready.
func (s *Server) Ready() <-chan struct{} {
	return s.ready
}

// Stop gracefully shuts down the server. It closes both listeners first so
// no new connections are accepted, then closes every tracked established
// connection (control sockets, parked data channels and in-flight visitor
// streams) so all handlers and copy goroutines unblock. It is safe to call
// more than once.
func (s *Server) Stop() error {
	s.stopOnce.Do(func() {
		if s.controlListener != nil {
			_ = s.controlListener.Close()
		}
		if s.publicListener != nil {
			_ = s.publicListener.Close()
		}
		s.conns.closeAll()
		close(s.stopped)
	})
	return nil
}

// Stopped returns a channel closed after Stop has completed its cleanup.
func (s *Server) Stopped() <-chan struct{} {
	return s.stopped
}

// ControlAddr returns the address of the control plane.
func (s *Server) ControlAddr() string {
	if s.controlListener == nil {
		return ""
	}
	return s.controlListener.Addr().String()
}

// PublicAddr returns the address of the public HTTP listener.
func (s *Server) PublicAddr() string {
	if s.publicListener == nil {
		return ""
	}
	return s.publicListener.Addr().String()
}

// SetControlTimeout sets the read deadline for the control connection.
func (s *Server) SetControlTimeout(d time.Duration) {
	s.controlTimeout = d
}

// SetHandshakeTimeout sets the handshake timeout.
func (s *Server) SetHandshakeTimeout(d time.Duration) {
	s.handshakeTimeout = d
}

// SetDataWaitTimeout sets how long a public request waits for a parked data
// channel before receiving a 504.
func (s *Server) SetDataWaitTimeout(d time.Duration) {
	s.dataWaitTimeout = d
}
