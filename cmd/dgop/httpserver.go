package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/duxlabs-dev/dux-go/log"
)

// maxHeaderBytes bounds the raw request line and headers the server parses.
// It is deliberately larger than gops.maxCursorEncodedBytes (1 MiB): an
// over-size, untrusted cursor must reach the handler, which discards it and
// answers with a fresh snapshot/cursor, rather than being rejected at the
// transport with a 431. Anything beyond this bound is rejected while parsing,
// bounding the memory a single hostile request can make the server buffer.
const maxHeaderBytes = 16 << 20

// apiServer is the app.Runner used by the REST server. It mirrors
// httpapi.Server but raises MaxHeaderBytes so untrusted, oversized cursors
// are handled in-process (discarded with a fresh cursor) instead of as a 431.
// Signal-driven shutdown is orchestrated by app.Serve, which cancels the
// context on SIGINT/SIGTERM and then calls Shutdown; Shutdown lets in-flight
// handlers finish (their responses are complete JSON) or the shutdown deadline
// expire, so no response is written half-way.
type apiServer struct {
	server   *http.Server
	listener net.Listener
}

func newAPIServer(addr string, handler http.Handler) *apiServer {
	return &apiServer{
		server: &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
			MaxHeaderBytes:    maxHeaderBytes,
			IdleTimeout:       120 * time.Second,
		},
	}
}

func (s *apiServer) Listen() error {
	listener, err := net.Listen("tcp", s.server.Addr)
	if err != nil {
		return err
	}
	s.listener = listener
	log.Infof("http listening on %s", listener.Addr())
	return nil
}

func (s *apiServer) Serve(ctx context.Context) error {
	if s.listener == nil {
		if err := s.Listen(); err != nil {
			return err
		}
	}

	errCh := make(chan error, 1)
	go func() {
		err := s.server.Serve(s.listener)
		if errors.Is(err, http.ErrServerClosed) {
			errCh <- nil
			return
		}
		errCh <- err
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return s.Shutdown(shutdownCtx)
	}
}

func (s *apiServer) Run(ctx context.Context) error { return s.Serve(ctx) }

func (s *apiServer) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}
