package core

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/restinthemiddle/restinthemiddle/pkg/core/bodycapture"
	config "github.com/restinthemiddle/restinthemiddle/pkg/core/config"
	proxy "github.com/restinthemiddle/restinthemiddle/pkg/core/proxy"
	"github.com/restinthemiddle/restinthemiddle/pkg/core/transport"
)

// ShutdownTimeout is the maximum time graceful shutdown waits for in-flight
// requests to complete before their connections are closed forcibly.
const ShutdownTimeout = 10 * time.Second

// GracefulServer is implemented by HTTP servers that support coordinated
// shutdown. The default production server implements it; lightweight test
// doubles do not have to.
type GracefulServer interface {
	Shutdown(ctx context.Context) error
}

var cfg *config.TranslatedConfig
var wrt Writer
var proxyServer *proxy.Server
var server HTTPServer

// Run starts the proxy server and blocks until a termination signal is
// received. On SIGINT/SIGTERM the server stops accepting new connections and
// waits up to ShutdownTimeout for in-flight requests to finish; requests
// already accepted keep being fully proxied and logged.
func Run(c *config.TranslatedConfig, w Writer, s HTTPServer) {
	cfg = c
	wrt = w
	server = s

	var err error
	proxyServer, err = proxy.NewServer(cfg)
	if err != nil {
		log.Fatalf("Failed to create proxy server: %v", err)
	}
	proxyServer.SetModifyResponse(logResponse)

	mux := http.NewServeMux()
	mux.HandleFunc("/", handleRequest)

	addr := fmt.Sprintf("%s:%s", cfg.ListenIP, cfg.ListenPort)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe(addr, mux)
	}()

	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serveErr:
		// The listener failed or returned on its own (for example the mock
		// server used in unit tests returns immediately).
		stop()
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("%v", err)
		}
	case <-signalCtx.Done():
		stop()
		shutdownGracefully(s)
	}
}

// shutdownGracefully asks the server to stop accepting new connections and
// waits for in-flight requests, forcibly closing them after ShutdownTimeout.
// It always returns so the process can exit with status zero.
func shutdownGracefully(s HTTPServer) {
	gs, ok := s.(GracefulServer)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()

	if err := gs.Shutdown(ctx); err != nil {
		// Shutdown returns context.DeadlineExceeded when some in-flight
		// requests did not finish in time; their connections are closed as
		// Shutdown returns. Still exit zero per contract.
		log.Printf("Graceful shutdown did not complete within %s: %v", ShutdownTimeout, err)
	}
}

func handleRequest(response http.ResponseWriter, request *http.Request) {
	proxyServer.ServeHTTP(response, request)
}

// logResponse is installed as the reverse proxy's ModifyResponse hook. It
// runs before any response byte is sent to the client. Every logged response
// gets a loggingBody so an entry is written when the body closes; the bounded
// response capture is attached only when response-body logging applies, so
// disabling that switch (or hitting its exclude regexp) leaves the field empty
// while forwarding every byte unchanged.
func logResponse(response *http.Response) error {
	if !cfg.LoggingEnabled {
		return nil
	}

	if cfg.ExcludeRegexp != nil && cfg.ExcludeRegexp.MatchString(response.Request.URL.Path) {
		return nil
	}

	if response.Body == nil {
		// No body to stream: nothing defers the log, so write it now.
		if err := wrt.LogResponse(response); err != nil {
			log.Printf("failed to write response log: %v", err)
		}
		return nil
	}

	if shouldCaptureResponseBody(response.Request.URL.Path) {
		capture := &bodycapture.CapturedBody{}
		ctx := context.WithValue(response.Request.Context(), transport.ResponseBodyCaptureKey, capture)
		response.Request = response.Request.WithContext(ctx)
		response.Body = newLoggingBody(response, capture)
	} else {
		// Response-body logging is off (or excluded): forward untouched, but
		// still write the rest of the structured entry when the body closes.
		response.Body = newLoggingBody(response, nil)
	}

	return nil
}

// shouldCaptureResponseBody mirrors the writer-side switches: the response
// body field stays empty when logging is disabled or the exclude regexp hits.
func shouldCaptureResponseBody(path string) bool {
	if !cfg.LogResponseBody {
		return false
	}
	if cfg.ExcludeResponseBodyRegexp != nil && cfg.ExcludeResponseBodyRegexp.MatchString(path) {
		return false
	}
	return true
}

// loggingBody forwards the upstream response body unchanged while retaining a
// bounded prefix. When the reverse proxy closes the body after streaming the
// full response to the client, it writes the structured log entry exactly
// once. Logging failures never affect the bytes the client receives.
type loggingBody struct {
	io.ReadCloser
	response *http.Response
	writer   Writer
	once     sync.Once
}

func newLoggingBody(response *http.Response, capture *bodycapture.CapturedBody) *loggingBody {
	return &loggingBody{
		ReadCloser: bodycapture.NewReader(response.Body, capture),
		response:   response,
		writer:     wrt,
	}
}

func (b *loggingBody) Close() error {
	closeErr := b.ReadCloser.Close()
	b.once.Do(func() {
		if err := b.writer.LogResponse(b.response); err != nil {
			log.Printf("failed to write response log: %v", err)
		}
	})
	return closeErr
}
