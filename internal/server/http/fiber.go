package http

import (
	"context"
	"errors"
	"game-server-selector/internal/domain"
	"game-server-selector/internal/models"
	"game-server-selector/internal/services"
	"game-server-selector/internal/storage"
	"game-server-selector/internal/validator"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/fiber/v2/middleware/recover"
)

// shutdownTimeout bounds how long Stop waits for in-flight requests to drain
// and idle keep-alive connections to close before forcing the shutdown.
const shutdownTimeout = 20 * time.Second

type FiberServer struct {
	app           *fiber.App
	serverDomain  domain.ServerDomain
	configService services.ConfigService
	metricService services.MetricService

	// logWriter backs the access-log middleware with a non-blocking batched
	// writer so request latency never includes a synchronous log syscall.
	logWriter *asyncLogWriter

	// shuttingDown is set before the underlying server begins shutdown. The
	// guard middleware uses it to reject requests that arrive after shutdown
	// started; requests already inside the chain are allowed to complete.
	shuttingDown atomic.Bool
}

func NewFiberServer(
	s domain.ServerDomain,
	c services.ConfigService,
	m services.MetricService,
) *FiberServer {
	app := fiber.New(fiber.Config{
		// Bounded timeouts make idle keep-alive connections releasable during
		// graceful shutdown while being far larger than any handler budget.
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  15 * time.Second,
	})

	return &FiberServer{
		app:           app,
		serverDomain:  s,
		configService: c,
		metricService: m,
		logWriter:     newAsyncLogWriter(os.Stdout, 8192),
	}
}

// App exposes the underlying Fiber application, mainly for in-process tests
// and middleware inspection.
func (s *FiberServer) App() *fiber.App {
	return s.app
}

func (s *FiberServer) InitMiddleware() {
	s.app.Use(recover.New())
	s.app.Use(s.shutdownGuard)
	s.app.Use(logger.New(logger.Config{Output: s.logWriter}))
	s.app.Use(s.metricMiddleware)
}

func (s *FiberServer) Router() error {
	v1 := s.app.Group("/v1")
	v1.Get("/server/list", s.serverList)
	v1.Post("/server/search", s.serverSearch)

	v1.Post("/server/create", s.serverCreate)
	v1.Post("/server/update/:id", s.serverUpdate)
	v1.Delete("/server/delete/:id", s.serverDelete)

	// Explicit, repeatable expiry reclamation trigger. It returns the number
	// of rooms actually removed by this invocation.
	v1.Post("/server/reclaim", s.serverReclaim)

	return nil
}

// Stop initiates a graceful shutdown: new requests are rejected by the guard
// (and the listener is closed), while requests already being handled run to
// completion. It returns once the server has drained or the timeout elapses.
func (s *FiberServer) Stop() error {
	s.shuttingDown.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	err := s.app.ShutdownWithContext(ctx)
	// Drain and stop the batched access-log writer after the request chain
	// (and therefore all logger writes) has settled.
	if s.logWriter != nil {
		s.logWriter.Close()
	}
	return err
}

func (s *FiberServer) Start() error {
	s.InitMiddleware()
	s.Router()

	port := s.configService.GetHttpPort()
	certPath := s.configService.GetSslCertPath()
	keyPath := s.configService.GetSslKeyPath()

	if certPath != "" && keyPath != "" {
		return s.app.ListenTLS(port, certPath, keyPath)
	}
	return s.app.Listen(port)
}

// shutdownGuard rejects new work once graceful shutdown has started. Requests
// that passed this middleware before the flag was set are in flight and are
// drained by Shutdown.
func (s *FiberServer) shutdownGuard(ctx *fiber.Ctx) error {
	if s.shuttingDown.Load() {
		return ctx.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"success": false,
			"error":   "server is shutting down",
		})
	}
	return ctx.Next()
}

func (s *FiberServer) serverList(ctx *fiber.Ctx) error {
	list, err := s.serverDomain.ListServers()
	if err != nil {
		return jsonError(ctx, fiber.StatusInternalServerError, err.Error())
	}
	return ctx.JSON(fiber.Map{
		"success": true,
		"list":    list,
	})
}

func jsonError(ctx *fiber.Ctx, status int, message string) error {
	return ctx.Status(status).JSON(fiber.Map{
		"success": false,
		"error":   message,
	})
}

func (s *FiberServer) serverCreate(ctx *fiber.Ctx) error {
	serverRequest := models.CreateServerRequest{}
	if err := ctx.BodyParser(&serverRequest); err != nil {
		return jsonError(ctx, fiber.StatusBadRequest, err.Error())
	}
	validationErrors := validator.ValidateServer(serverRequest)
	if validationErrors != nil {
		return ctx.Status(fiber.StatusBadRequest).JSON(validationErrors)
	}
	serverData, err := s.serverDomain.CreateServer(serverRequest)
	if err != nil {
		if errors.Is(err, storage.ErrAlreadyExists) {
			return jsonError(ctx, fiber.StatusConflict, err.Error())
		}
		return jsonError(ctx, fiber.StatusInternalServerError, err.Error())
	}
	return ctx.JSON(fiber.Map{
		"server":  serverData,
		"success": true,
	})
}

func (s *FiberServer) serverSearch(ctx *fiber.Ctx) error {
	searchRequest := []models.SearchRequest{}
	if err := ctx.BodyParser(&searchRequest); err != nil {
		return jsonError(ctx, fiber.StatusBadRequest, err.Error())
	}
	list, err := s.serverDomain.SearchServers(searchRequest)
	if err != nil {
		return jsonError(ctx, fiber.StatusBadRequest, err.Error())
	}

	return ctx.JSON(fiber.Map{
		"success": true,
		"list":    list,
	})
}

func (s *FiberServer) serverUpdate(ctx *fiber.Ctx) error {
	serverRequest := models.UpdateServerRequest{}
	if err := ctx.BodyParser(&serverRequest); err != nil {
		return jsonError(ctx, fiber.StatusBadRequest, err.Error())
	}
	validationErrors := validator.ValidateServerUpdate(serverRequest)
	if validationErrors != nil {
		return ctx.Status(fiber.StatusBadRequest).JSON(validationErrors)
	}
	server, err := s.serverDomain.UpdateServer(ctx.Params("id"), serverRequest)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			// Updating a room that does not exist (or was reclaimed) is an
			// explicit, client-visible failure; the store never creates it.
			return jsonError(ctx, fiber.StatusNotFound, err.Error())
		}
		return jsonError(ctx, fiber.StatusInternalServerError, err.Error())
	}
	return ctx.JSON(fiber.Map{
		"success": true,
		"server":  server,
	})
}

func (s *FiberServer) serverDelete(ctx *fiber.Ctx) error {
	if err := s.serverDomain.DeleteServer(ctx.Params("id")); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return jsonError(ctx, fiber.StatusNotFound, err.Error())
		}
		return jsonError(ctx, fiber.StatusInternalServerError, err.Error())
	}
	return ctx.JSON(fiber.Map{
		"success": true,
	})
}

func (s *FiberServer) serverReclaim(ctx *fiber.Ctx) error {
	reclaimer, ok := s.serverDomain.(domain.ExpiryReclaimer)
	if !ok {
		return jsonError(ctx, fiber.StatusNotImplemented, "reclamation is not supported")
	}
	removed, err := reclaimer.ReclaimExpired()
	if err != nil {
		return jsonError(ctx, fiber.StatusInternalServerError, err.Error())
	}
	return ctx.JSON(fiber.Map{
		"success": true,
		"removed": removed,
	})
}

func (s *FiberServer) metricMiddleware(ctx *fiber.Ctx) error {
	start := time.Now()
	method := fiber.MethodGet
	routePath := ""
	if route := ctx.Route(); route != nil {
		method = route.Method
		routePath = route.Path
	}

	err := ctx.Next()
	status := fiber.StatusInternalServerError

	if err != nil {
		if e, ok := err.(*fiber.Error); ok {
			status = e.Code
		}
	} else {
		status = ctx.Response().StatusCode()
	}

	statusCode := strconv.Itoa(status)
	s.metricService.IncRequestTotal(routePath, statusCode, method)
	elapsed := float64(time.Since(start).Nanoseconds()) / 1e9
	s.metricService.ObserveRequestDuration(routePath, statusCode, method, elapsed)

	return err
}
