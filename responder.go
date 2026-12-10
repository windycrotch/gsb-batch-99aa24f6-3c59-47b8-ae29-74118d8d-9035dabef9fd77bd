package responder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"filippo.io/mostly-harmless/cryptosource"
	"github.com/caddyserver/certmagic"
	"github.com/google/go-github/v93/github"
	"github.com/google/uuid"
	"github.com/justinas/alice"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	ghtokName = "GITHUB_TOKEN"
)

type repository struct {
	owner string
	name  string
}

// Responder -
type Responder struct {
	ghclient    *github.Client
	executor    *Executor
	secret      string
	callbackURL string
	domain      string
	repos       []repository
}

// New -
func New(repos []string, domain string, actions ...HookHandler) (*Responder, error) {
	if len(repos) == 0 {
		return nil, errors.New("must provide repo")
	}

	repositories := make([]repository, 0, len(repos))

	for _, r := range repos {
		repoParts := strings.SplitN(r, "/", 2)
		if len(repoParts) != 2 {
			return nil, fmt.Errorf("invalid repo %s - need 'owner/repo' form", r)
		}

		repositories = append(repositories, repository{repoParts[0], repoParts[1]})
	}

	// init callback URL
	callbackURL := buildCallbackURL(domain)

	// choose random secret
	//nolint:gosec // cryptosource backs with crypto/rand
	r := rand.New(cryptosource.New())
	secret := fmt.Sprintf("%x", r.Int63())

	token := os.Getenv(ghtokName)
	if token == "" {
		return nil, fmt.Errorf("GitHub API token missing - must set %s", ghtokName)
	}

	client, err := github.NewClient(github.WithAuthToken(token))
	if err != nil {
		return nil, fmt.Errorf("creating GitHub client: %w", err)
	}

	return &Responder{
		ghclient:    client,
		secret:      secret,
		repos:       repositories,
		domain:      domain,
		callbackURL: callbackURL,
		executor:    NewExecutor(DefaultShutdownTimeout, actions...),
	}, nil
}

// SetShutdownTimeout sets the maximum time RegisterAndListen will wait for
// in-flight webhook commands to complete during shutdown before terminating
// them. It must be called before Listen/RegisterAndListen to take effect.
func (r *Responder) SetShutdownTimeout(d time.Duration) {
	r.executor = NewExecutor(d, r.executor.handlers...)
}

func buildCallbackURL(domain string) string {
	u := uuid.NewString()
	scheme := "https://"

	if tlsDisabled() {
		scheme = "http://"
	}

	return scheme + domain + "/gh-callback/" + u
}

// Register a new webhook with the watched repositories for the listed events. A
// cleanup function is returned when the hook is successfully registered - this
// function must be called (usually deferred), otherwise invalid webhooks will be
// left behind.
func (r *Responder) Register(ctx context.Context, events []string) (func(), error) {
	inHook := &github.Hook{
		Events: events,
		Config: &github.HookConfig{
			URL:         new(r.callbackURL),
			ContentType: new("json"),
			Secret:      new(r.secret),
		},
	}

	unregFuncs := make([]func(), 0, len(r.repos))

	for _, repo := range r.repos {
		owner := repo.owner
		repoName := repo.name

		hook, resp, err := r.ghclient.Repositories.CreateHook(ctx, owner, repoName, inHook)
		if err != nil {
			return nil, fmt.Errorf("failed to create hook: %w", err)
		}

		if resp.StatusCode > 299 {
			return nil, fmt.Errorf("request failed with %s", resp.Status)
		}

		id := hook.GetID()
		slog.Info("Registered WebHook",
			"hook_url", hook.GetURL(),
			"hook_id", id,
			"callback", r.callbackURL)

		unregFuncs = append(unregFuncs, func() {
			slog.Info("Cleaning up webhook", "hook_id", id)

			_, err := r.ghclient.Repositories.DeleteHook(ctx, owner, repoName, id)
			if err != nil {
				err = fmt.Errorf("failed to delete webhook: %w", err)
				slog.Error("", "error", err)
			}
		})
	}

	unregister := func() {
		for _, f := range unregFuncs {
			f()
		}
	}

	return unregister, nil
}

// slogHandler creates an HTTP middleware that adds structured logging to requests
func slogHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Create a response writer that captures status code and size
		lrw := &loggingResponseWriter{ResponseWriter: w, statusCode: 200}

		// Call the next handler
		next.ServeHTTP(lrw, r)

		// Log the request
		duration := time.Since(start)
		eventType := github.WebHookType(r)
		deliveryID := github.DeliveryID(r)

		level := slog.LevelInfo
		if lrw.statusCode > 399 {
			level = slog.LevelWarn
		}

		// logging request metadata is intentional, not a log-injection vector
		slog.Log(r.Context(), level, fmt.Sprintf("%s %s - %d", r.Method, r.URL, lrw.statusCode), //nolint:gosec
			"method", r.Method,
			"url", r.URL.String(),
			"remoteAddr", r.RemoteAddr,
			"user_agent", r.Header.Get("User-Agent"),
			"referer", r.Header.Get("Referer"),
			"status", lrw.statusCode,
			"size", lrw.size,
			"duration", duration,
			"eventType", eventType,
			"deliveryID", deliveryID)
	})
}

// loggingResponseWriter wraps http.ResponseWriter to capture status code and response size
type loggingResponseWriter struct {
	http.ResponseWriter
	statusCode int
	size       int
}

func (lrw *loggingResponseWriter) WriteHeader(code int) {
	lrw.statusCode = code
	lrw.ResponseWriter.WriteHeader(code)
}

func (lrw *loggingResponseWriter) Write(b []byte) (int, error) {
	size, err := lrw.ResponseWriter.Write(b)
	lrw.size += size

	return size, err
}

// Servers tracks the HTTP servers started by Listen, so they can be shut
// down gracefully.
type Servers struct {
	servers []*http.Server
}

// Shutdown gracefully stops all servers (they stop accepting new connections
// and in-flight requests are allowed to finish until ctx expires).
func (s *Servers) Shutdown(ctx context.Context) error {
	var errs []error

	for _, srv := range s.servers {
		if err := srv.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// Listen for webhooks. The returned Servers must be shut down (see Shutdown)
// to stop accepting callbacks gracefully.
func (r *Responder) Listen(ctx context.Context) *Servers {
	initMetrics()

	// now listen for events
	c := alice.New(slogHandler)

	mux := http.NewServeMux()
	mux.Handle("/metrics", c.Append(filterByIP).
		Then(
			promhttp.InstrumentMetricHandler(
				MetricsRegisterer,
				promhttp.HandlerFor(MetricsGatherer,
					promhttp.HandlerOpts{},
				),
			),
		))
	mux.Handle(getPath(r.callbackURL), c.Extend(instrumentHTTP("callback")).Then(r))
	mux.Handle("/", c.Extend(instrumentHTTP("default")).ThenFunc(http.NotFound))

	if tlsDisabled() {
		return r.listenHTTP(mux)
	}

	return r.listenTLS(ctx, mux)
}

// listenHTTP serves the webhook handler over plain HTTP.
func (r *Responder) listenHTTP(mux *http.ServeMux) *Servers {
	port := strconv.Itoa(certmagic.HTTPPort)
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		slog.Info("Listening for webhook callbacks", "port", certmagic.HTTPPort)

		err := srv.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("", "error", err)
		}
	}()

	return &Servers{servers: []*http.Server{srv}}
}

// listenTLS manages certificates with certmagic and serves the webhook
// handler over HTTPS, plus an HTTP server that solves ACME challenges and
// redirects to HTTPS. Unlike certmagic.HTTPS, the servers are created
// explicitly so they can be shut down gracefully.
func (r *Responder) listenTLS(ctx context.Context, mux *http.ServeMux) *Servers {
	certmagic.DefaultACME.Agreed = true

	cfg := certmagic.NewDefault()

	err := cfg.ManageSync(ctx, []string{r.domain})
	if err != nil {
		slog.Error("failed to manage certificates", "error", err)

		return &Servers{}
	}

	var httpHandler http.Handler = http.HandlerFunc(httpRedirectHandler)

	if len(cfg.Issuers) > 0 {
		if am, ok := cfg.Issuers[0].(*certmagic.ACMEIssuer); ok {
			httpHandler = am.HTTPChallengeHandler(http.HandlerFunc(httpRedirectHandler))
		}
	}

	httpSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(certmagic.HTTPPort),
		Handler:           httpHandler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       5 * time.Second,
	}

	tlsConfig := cfg.TLSConfig()
	tlsConfig.NextProtos = append([]string{"h2", "http/1.1"}, tlsConfig.NextProtos...)

	httpsSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(certmagic.HTTPSPort),
		Handler:           mux,
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       5 * time.Minute,
	}

	go func() {
		slog.Info("Listening for webhook callbacks",
			"http_port", certmagic.HTTPPort,
			"https_port", certmagic.HTTPSPort)

		err := httpsSrv.ListenAndServeTLS("", "")
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listening with TLS", "error", err)
		}
	}()

	go func() {
		err := httpSrv.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listening for HTTP redirects/ACME challenges", "error", err)
		}
	}()

	return &Servers{servers: []*http.Server{httpSrv, httpsSrv}}
}

// httpRedirectHandler redirects plain-HTTP requests to HTTPS.
func httpRedirectHandler(w http.ResponseWriter, req *http.Request) {
	toURL := "https://"

	// since we redirect to the standard HTTPS port, we
	// do not need to include it in the redirect URL
	requestHost := hostOnly(req.Host)

	toURL += requestHost
	toURL += req.URL.RequestURI()

	// get rid of this disgusting unencrypted HTTP connection 🤢
	w.Header().Set("Connection", "close")

	//nolint:gosec // redirect target is the request's own host - HTTP→HTTPS upgrade by design
	http.Redirect(w, req, toURL, http.StatusMovedPermanently)
}

// hostOnly returns the host portion of a host:port string.
func hostOnly(hostport string) string {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return hostport
	}

	return host
}

// RegisterAndListen - unlike calling `Register` and `Listen` separately, this
// will block until an interrupt/termination signal is received (or the
// context is cancelled), then shut down gracefully: servers stop accepting
// new callbacks, in-flight commands are awaited up to the shutdown timeout
// (then terminated and logged), and the process exits normally.
func (r *Responder) RegisterAndListen(ctx context.Context, events []string) error {
	cleanup, err := r.Register(ctx, events)
	if err != nil {
		return err
	}
	defer cleanup()

	servers := r.Listen(ctx)

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(c)

	select {
	case s := <-c:
		slog.Info("received signal, shutting down gracefully...", "signal", s.String())
	case <-ctx.Done():
		slog.Info("context cancelled, shutting down gracefully...", "error", ctx.Err())
	}

	// stop accepting new callbacks - a fresh context is required here, as the
	// parent context is typically already cancelled at this point
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	//nolint:contextcheck // intentional: parent context is already done
	err = servers.Shutdown(shutdownCtx)

	cancel()

	if err != nil {
		slog.Error("error shutting down HTTP servers", "error", err)
	}

	// wait for in-flight commands to finish (bounded by the shutdown
	// timeout), terminating and logging any that overrun
	r.executor.Shutdown()

	return nil
}

func tlsDisabled() bool {
	disableTLS, err := strconv.ParseBool(os.Getenv("TLS_DISABLE"))
	if err != nil {
		return false
	}

	return disableTLS
}

func getPath(u string) string {
	parsed, err := url.Parse(u)
	if err != nil {
		return u
	}

	if parsed.Path != "" {
		return parsed.Path
	}

	return u
}

func (r *Responder) ServeHTTP(resp http.ResponseWriter, req *http.Request) {
	ctx := req.Context()

	payload, err := github.ValidatePayload(req, []byte(r.secret))
	if err != nil {
		slog.ErrorContext(ctx, "invalid payload", "error", err)
		http.Error(resp, err.Error(), http.StatusBadRequest)

		return
	}

	eventType := github.WebHookType(req)
	deliveryID := github.DeliveryID(req)
	slog.InfoContext(ctx, "Incoming request", "eventType", eventType, "deliveryID", deliveryID)

	if eventType == "ping" {
		event, err := github.ParseWebHook(eventType, payload)
		if err != nil {
			slog.ErrorContext(ctx, "failed to parse payload", "error", err)
			http.Error(resp, err.Error(), http.StatusBadRequest)

			return
		}

		ping, ok := event.(*github.PingEvent)
		if !ok {
			http.Error(resp, fmt.Sprintf("wrong event type %T", event), http.StatusBadRequest)

			return
		}

		_, err = resp.Write([]byte(*ping.Zen))
		if err != nil {
			slog.ErrorContext(ctx, "failed to write response", "error", err)
		}

		return
	}

	switch r.executor.Dispatch(eventType, deliveryID, payload) {
	case Duplicate:
		// already executed (or executing) - report success without re-running
		slog.InfoContext(ctx, "duplicate delivery, not re-executing",
			"eventType", eventType,
			"deliveryID", deliveryID)
		resp.WriteHeader(http.StatusNoContent)
	case Rejected:
		slog.WarnContext(ctx, "rejecting delivery, server is shutting down",
			"eventType", eventType,
			"deliveryID", deliveryID)
		http.Error(resp, "server is shutting down", http.StatusServiceUnavailable)
	case Dispatched:
		resp.WriteHeader(http.StatusNoContent)
	}
}

// HookHandler - A function that will be executed by the callback.
//
// Payload is provided as []byte, and can be parsed with github.ParseWebHook if desired
type HookHandler func(ctx context.Context, eventType, deliveryID string, payload []byte)
