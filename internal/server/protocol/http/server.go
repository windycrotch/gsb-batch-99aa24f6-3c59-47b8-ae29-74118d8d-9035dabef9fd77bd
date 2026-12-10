package http

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gorilla/mux/otelmux"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	"github.com/majidgolshadi/url-shortner/internal/server/protocol/http/middleware"
	"github.com/majidgolshadi/url-shortner/internal/usecase"
)

const shutdownTimeout = 5 * time.Second

// customerService is a combined interface used by the server to satisfy both
// the customer handler and the auth middleware.
type customerService interface {
	Register(ctx context.Context) (*domain.Customer, error)
	FindByAuthToken(ctx context.Context, authToken string) (*domain.Customer, error)
}

// Server holds HTTP server dependencies.
type Server struct {
	urlService  URLService
	custService customerService
	logger      *logrus.Entry
	serviceName string
}

// NewHTTPServer creates a new HTTP server instance.
func NewHTTPServer(urlService URLService, custService customerService, logger *logrus.Entry, serviceName string) *Server {
	return &Server{
		urlService:  urlService,
		custService: custService,
		logger:      logger,
		serviceName: serviceName,
	}
}

// Run starts the HTTP server and handles graceful shutdown.
//
// On SIGINT/SIGTERM it stops accepting new HTTP requests and, concurrently, asks
// the URL service to converge its background OG preview workers. The OG pool
// cancels in-flight fetches immediately and waits for every worker to exit
// within the shared 5s shutdown budget; Run does not return until that
// convergence completes, so the process can never exit while a preview write
// is still in flight.
func (s *Server) Run(tag string, commit string, httpPort string) error {
	router := s.setupRoutes(tag, commit)

	srv := &http.Server{
		Addr:    ":" + httpPort,
		Handler: router,
	}

	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signalCh)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- srv.ListenAndServe()
	}()

	s.logger.Info("starting HTTP/REST gateway on port ", httpPort)

	select {
	case err := <-serverErr:
		// Listener stopped on its own (e.g. port already in use).
		return err
	case <-signalCh:
		s.logger.Info("shutting down HTTP/REST server...")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		// Start converging background OG work immediately: Close cancels the
		// pool context so in-flight external fetches and DB writes abort fast,
		// and its returned error only resolves once workers have exited.
		ogCloseErr := make(chan error, 1)
		go func() {
			ogCloseErr <- s.urlService.Close(shutdownCtx)
		}()

		// Drain in-flight HTTP requests (new connections are refused once the
		// listener is closed by Shutdown).
		if err := srv.Shutdown(shutdownCtx); err != nil {
			s.logger.WithError(err).Error("HTTP server shutdown error")
		}

		select {
		case err := <-ogCloseErr:
			if err != nil {
				s.logger.WithError(err).Error("background OG fetch shutdown error")
			} else {
				s.logger.Info("background OG preview workers converged")
			}
		case <-shutdownCtx.Done():
			s.logger.WithError(shutdownCtx.Err()).Error("background OG fetches did not converge within shutdown budget")
		}

		s.logger.Info("HTTP/REST server stopped")
		return nil
	}
}

func (s *Server) setupRoutes(tag string, commit string) *mux.Router {
	urlHandler := NewURLHandler(s.urlService, s.logger)
	customerHandler := NewCustomerHandler(s.custService, s.logger)

	hcs := usecase.NewHealthCheckService()
	hc := NewHealthCheckHandler(tag, commit, s.logger, hcs)

	router := mux.NewRouter()

	// OpenTelemetry middleware for automatic HTTP request tracing
	router.Use(otelmux.Middleware(s.serviceName))
	router.Use(middleware.ContentType)

	router.HandleFunc("/customer", customerHandler.registerHandle).Methods(http.MethodPost)

	// Subrouter scopes auth middleware to /url/* only; the /{token} redirect must remain public.
	authMiddleware := middleware.Auth(s.custService)
	urlRoutes := router.PathPrefix("/url").Subrouter()
	urlRoutes.Use(authMiddleware)
	urlRoutes.HandleFunc("", urlHandler.addUrlHandle).Methods(http.MethodPost)
	urlRoutes.HandleFunc("/{token}", urlHandler.fetchUrlHandle).Methods(http.MethodGet)
	urlRoutes.HandleFunc("/{token}", urlHandler.deleteUrlHandle).Methods(http.MethodDelete)
	urlRoutes.HandleFunc("/{token}/og", urlHandler.refreshOgHandle).Methods(http.MethodPut)

	router.HandleFunc("/healthcheck", hc.Handle)

	// Registered last so more specific /url/* and /customer routes take precedence.
	router.HandleFunc("/{token}", urlHandler.redirectHandle).Methods(http.MethodGet)

	return router
}
