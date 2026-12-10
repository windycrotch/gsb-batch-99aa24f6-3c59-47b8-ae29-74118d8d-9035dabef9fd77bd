package bmc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/rs/zerolog/log"
	"github.com/stmcginnis/gofish"
)

// Manager opens sessions to BMCs using the shared connection helper,
// performs vendor detection, and maintains
// an optional per-URI connection cache so callers can reuse open sessions.
type Manager struct {
	mu    sync.Mutex
	cache map[string]Client
	// baseCtx scopes cached sessions. Cached clients are bound to baseCtx (not
	// to any single caller's context) so they survive individual requests and
	// are torn down together when baseCtx is cancelled — e.g. when the daemon
	// shuts down and must guarantee no goroutine is still talking to a BMC.
	baseCtx context.Context
	// transport and insecureTransport, when non-nil, are shared by every
	// session this manager opens (unless a CA cert requires a custom TLS
	// config), so TCP/TLS connections are pooled and reused instead of
	// leaking one idle pool per session. They are fully configured up front
	// (including TLS verification behavior) and used with NoModifyTransport,
	// because gofish otherwise mutates the transport it is given, which is
	// not safe to share. When nil, each session clones http.DefaultTransport
	// at connect time — the historical behavior, which tests that swap
	// http.DefaultTransport rely on.
	transport         *http.Transport
	insecureTransport *http.Transport
}

// NewManager returns an empty Manager whose cached sessions are bound to the
// background context (they live until LogoutAll) and whose sessions clone
// http.DefaultTransport at connect time.
func NewManager() *Manager {
	return &Manager{
		cache:   make(map[string]Client),
		baseCtx: context.Background(),
	}
}

// NewManagerWithContext returns an empty Manager whose cached sessions are
// bound to ctx: cancelling ctx aborts any in-flight request made through a
// cached session and renders the cache unusable, which is exactly the
// teardown semantics a daemon wants on shutdown. Sessions opened through this
// manager share connection pools (one for verifying, one for
// skip-verification sessions).
func NewManagerWithContext(ctx context.Context) *Manager {
	newSharedTransport := func(tlsCfg *tls.Config) *http.Transport {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = tlsCfg
		// Mirror what gofish would set itself (see NoModifyTransport below):
		// keep ALPN-based HTTP/2 negotiation enabled despite the non-nil TLS
		// config.
		t.ForceAttemptHTTP2 = true
		// A long-lived daemon serves many concurrent callers against the
		// same BMCs; keep enough idle connections around that steady-state
		// traffic does not pay a TCP+TLS handshake per request.
		t.MaxIdleConns = 256
		t.MaxIdleConnsPerHost = 64
		return t
	}
	return &Manager{
		cache:   make(map[string]Client),
		baseCtx: ctx,
		transport: newSharedTransport(&tls.Config{
			MinVersion: tls.VersionTLS12,
		}),
		insecureTransport: newSharedTransport(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true, //nolint:gosec // explicitly the skip-verification pool
		}),
	}
}

// DefaultManager is the process-wide Manager used by the CLI call sites. The
// daemon may construct its own Manager instead.
var DefaultManager = NewManager()

// ConnectContext opens a new, uncached gofish session to the BMC described by
// cfg, scoping the session's request context to ctx. This is the single point in
// the codebase where gofish.Connect(Context) is invoked; all 404 and 401 errors
// are decorated here for consistent messaging. Because gofish binds the context
// at connection time, ctx governs the request deadline/cancellation for every
// call made through the returned client.
func (m *Manager) ConnectContext(ctx context.Context, cfg ConnConfig) (*gofish.APIClient, error) {
	creds, err := cfg.GetUserPass()
	if err != nil {
		log.Error().Msg("failed to load BMC credentials")
		return nil, err
	}

	// Transport selection. A manager with shared pools (the daemon's) hands
	// out a preconfigured pool and forbids gofish from modifying it (gofish
	// would otherwise mutate the shared transport, which races); a manager
	// without (the CLI's DefaultManager) clones http.DefaultTransport per
	// session, the historical behavior. A CA cert always forces a per-session
	// clone with a custom TLS config.
	noModifyTransport := false
	var transport *http.Transport
	switch {
	case cfg.CACertPath != "":
		base := m.transport
		if base == nil {
			base = http.DefaultTransport.(*http.Transport)
		}
		transport = base.Clone()
		caCert, readErr := os.ReadFile(cfg.CACertPath)
		if readErr != nil {
			return nil, fmt.Errorf("failed to read CA certificate %q: %w", cfg.CACertPath, readErr)
		}
		certPool, poolErr := x509.SystemCertPool()
		if poolErr != nil {
			certPool = x509.NewCertPool()
		}
		if ok := certPool.AppendCertsFromPEM(caCert); !ok {
			return nil, fmt.Errorf("failed to parse CA certificate %q", cfg.CACertPath)
		}
		transport.TLSClientConfig = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			RootCAs:            certPool,
			InsecureSkipVerify: cfg.Insecure, //nolint:gosec // caller-controlled, mirrors gofish
		}
		noModifyTransport = true
	case m.transport != nil:
		transport = m.transport
		if cfg.Insecure {
			transport = m.insecureTransport
		}
		noModifyTransport = true
	default:
		transport = http.DefaultTransport.(*http.Transport).Clone()
	}

	clientConfig := gofish.ClientConfig{
		Endpoint:   cfg.URI,
		Username:   creds.Username,
		Password:   creds.Password,
		Insecure:   cfg.Insecure,
		BasicAuth:  true,
		HTTPClient: &http.Client{Transport: transport},
		// gofish defaults to a single in-flight request per client, which
		// would serialize every concurrent read through a cached session.
		// Allow a reasonable window so the daemon's parallel callers are not
		// queued behind each other on the same BMC.
		MaxConcurrentRequests: 16,
		// Shared transports are preconfigured; gofish must not mutate them.
		NoModifyTransport: noModifyTransport,
	}

	api, err := gofish.ConnectContext(ctx, clientConfig)
	if err != nil {
		if strings.HasPrefix(err.Error(), "404:") {
			err = fmt.Errorf("no ServiceRoot found.  This is probably not a BMC: %s", cfg.URI)
		}
		if strings.HasPrefix(err.Error(), "401:") {
			err = fmt.Errorf("authentication failed.  Check your username and password: %s", cfg.URI)
		}
		log.Error().Msg("could not connect to the specified BMC")
		return nil, err
	}
	return api, nil
}

// Connect opens a new, uncached gofish session using a background context. It is
// retained for the raw-gofish call sites (crawler, collect) that do not yet
// thread a context; prefer ConnectContext where a context is available.
func (m *Manager) Connect(cfg ConnConfig) (*gofish.APIClient, error) {
	return m.ConnectContext(context.Background(), cfg)
}

// Client opens a new, uncached session and wraps it in a vendor-aware Client.
// The caller is responsible for calling Logout on the returned Client.
func (m *Manager) Client(ctx context.Context, cfg ConnConfig) (Client, error) {
	api, err := m.ConnectContext(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(api, Vendor(cfg.Vendor))
}

// CachedClient returns a vendor-aware Client for the BMC, creating and caching a
// new session keyed by URI+Vendor if one does not already exist. Cached sessions
// are kept open for efficiency and released together by LogoutAll.
//
// The caller's ctx is honored only as an entry guard (a cancelled context
// aborts before any BMC I/O). A newly created cached session is bound to the
// manager's base context — never to an individual caller's context — so the
// cache cannot be poisoned by a caller whose request ends (previously the
// first caller's request context was captured, and every later call through
// the cached session failed with "context canceled" once that request
// completed). Cancelling the manager's base context tears down every cached
// session's in-flight I/O, which is how the daemon guarantees no goroutine is
// still talking to a BMC after the shutdown grace period.
func (m *Manager) CachedClient(ctx context.Context, cfg ConnConfig) (Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := cacheKey(cfg)
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.cache[key]; ok {
		log.Debug().Msgf("found existing client for %s", key)
		return c, nil
	}
	api, err := m.ConnectContext(m.baseCtx, cfg)
	if err != nil {
		return nil, err
	}
	c, err := clientFor(api, Vendor(cfg.Vendor))
	if err != nil {
		return nil, err
	}
	m.cache[key] = c
	log.Debug().Msgf("created new client for %s", key)
	return c, nil
}

// cacheKey builds the session-cache key for a connection. The vendor is
// included so two sessions to the same BMC that force different vendor plugins
// do not share (and corrupt) a single cached Client.
func cacheKey(cfg ConnConfig) string {
	if cfg.Vendor == "" {
		return cfg.URI
	}
	return cfg.URI + "|" + cfg.Vendor
}

// LogoutAll logs out and evicts every cached session. It should be called as a
// post-execution cleanup step. Idle pooled connections are closed as well, so
// no transport goroutines linger after the manager is torn down.
func (m *Manager) LogoutAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for uri, c := range m.cache {
		log.Debug().Msgf("logging out client for %s", uri)
		c.Logout()
		delete(m.cache, uri)
	}
	if m.transport != nil {
		m.transport.CloseIdleConnections()
	}
	if m.insecureTransport != nil {
		m.insecureTransport.CloseIdleConnections()
	}
}
