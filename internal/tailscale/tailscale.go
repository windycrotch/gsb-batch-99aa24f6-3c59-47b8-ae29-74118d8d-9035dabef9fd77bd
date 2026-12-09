// Package tailscale manages Tailscale server instances and lifecycle.
package tailscale

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/adrg/xdg"
	"github.com/jtdowney/tsbridge/internal/config"
	tserrors "github.com/jtdowney/tsbridge/internal/errors"
	tsnetpkg "github.com/jtdowney/tsbridge/internal/tsnet"
)

const (
	certificatePrimingTimeout = 30 * time.Second
	tsnetServerStartDelay     = 5 * time.Second
	tsnetServerCloseTimeout   = 3 * time.Second
)

// Server wraps a tsnet.Server with tsbridge-specific functionality
type Server struct {
	config config.Tailscale
	// serviceServers holds the tsnet.Server instance for each service
	serviceServers map[string]tsnetpkg.TSNetServer
	// pendingServers holds tsnet servers that have been started by Listen but
	// are not yet committed. They are owned by the caller of Listen until
	// CommitService or DiscardService is invoked; a concurrent CloseService
	// for the same service name must not touch them. Keyed by service name.
	pendingServers map[string]tsnetpkg.TSNetServer
	// serverFactory creates new TSNetServer instances
	serverFactory tsnetpkg.TSNetServerFactory
	// mu protects serviceServers and pendingServers maps
	mu sync.Mutex
}

// NewServerWithFactory creates a new tailscale server instance with a custom TSNetServer factory
func NewServerWithFactory(cfg config.Tailscale, factory tsnetpkg.TSNetServerFactory) (*Server, error) {
	// Validate OAuth credentials if provided - both must be present or neither
	if cfg.OAuthClientID != "" && cfg.OAuthClientSecret == "" {
		return nil, tserrors.NewConfigError("OAuth client ID provided without client secret")
	}
	if cfg.OAuthClientID == "" && cfg.OAuthClientSecret != "" {
		return nil, tserrors.NewConfigError("OAuth client secret provided without client ID")
	}

	return &Server{
		config:         cfg,
		serviceServers: make(map[string]tsnetpkg.TSNetServer),
		pendingServers: make(map[string]tsnetpkg.TSNetServer),
		serverFactory:  factory,
	}, nil
}

// NewServer creates a new tailscale server instance
func NewServer(cfg config.Tailscale) (*Server, error) {
	// Default factory creates real TSNet servers
	factory := func(serviceName string) tsnetpkg.TSNetServer {
		return tsnetpkg.NewRealTSNetServer(serviceName)
	}

	return NewServerWithFactory(cfg, factory)
}

// Listen creates a listener for a specific service using its full configuration
func (s *Server) Listen(svc config.Service, tlsMode string, funnelEnabled bool) (net.Listener, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	listenStart := time.Now()
	slog.Debug("starting listener creation for service",
		"service", svc.Name,
		"tls_mode", tlsMode,
		"funnel_enabled", funnelEnabled,
		"ephemeral", svc.Ephemeral,
		"tags", svc.Tags,
	)

	serviceServer := s.serverFactory(svc.Name)
	serviceServer.SetHostname(svc.Name)
	serviceServer.SetEphemeral(svc.Ephemeral)

	if s.config.ControlURL != "" {
		serviceServer.SetControlURL(s.config.ControlURL)
		slog.Debug("control URL set for service", "service", svc.Name, "control_url", s.config.ControlURL)
	}

	// Resolve base state directory and set service-specific path
	baseStateDir, stateDirSource := s.resolveBaseStateDir()
	serviceStateDir := filepath.Join(baseStateDir, svc.Name)
	serviceServer.SetDir(serviceStateDir)
	slog.Debug("state directory resolved for service",
		"service", svc.Name,
		"state_dir", serviceStateDir,
		"source", stateDirSource,
	)

	// Prepare auth key based on service type and existing state
	if _, err := s.prepareServiceAuth(serviceServer, svc, baseStateDir); err != nil {
		return nil, err
	}

	// Track the new server as pending: it must not be visible to
	// GetServiceServer/CloseService callers until CommitService runs. This
	// makes replacing a service (hot reload) safe against concurrent lookups
	// and shutdowns of the previously committed server.
	s.pendingServers[svc.Name] = serviceServer

	// Start the service server before listening
	startupTimeout := config.DefaultStartupTimeout
	if svc.StartupTimeout != nil {
		startupTimeout = *svc.StartupTimeout
	}
	if err := s.startServerWithTimeout(serviceServer, svc.Name, startupTimeout); err != nil {
		delete(s.pendingServers, svc.Name)
		if closeErr := serviceServer.Close(); closeErr != nil {
			slog.Debug("failed to close server after start failure", "service", svc.Name, "error", closeErr)
		}
		return nil, err
	}

	// Create the appropriate listener (funnel, TLS, or plain)
	listener, err := s.createServiceListener(serviceServer, svc, tlsMode, funnelEnabled, listenStart)
	if err != nil {
		slog.Debug("listener creation failed", "service", svc.Name, "error", err)
		delete(s.pendingServers, svc.Name)
		if closeErr := serviceServer.Close(); closeErr != nil {
			slog.Debug("failed to close server after listener failure", "service", svc.Name, "error", closeErr)
		}
		return nil, err
	}
	slog.Debug("listener created successfully", "service", svc.Name, "total_duration", time.Since(listenStart))

	return listener, nil
}

// CommitService promotes the pending tsnet server for serviceName to the
// active server, replacing any previously committed server. It returns the
// previous server (or nil) WITHOUT closing it: the caller must keep it alive
// until in-flight requests on the old listener have drained, then close it
// with CloseServerInstance. Closing the old node before the drain would cut
// connections that are still being handled by the previous configuration.
func (s *Server) CommitService(serviceName string, server tsnetpkg.TSNetServer) (tsnetpkg.TSNetServer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pending, ok := s.pendingServers[serviceName]
	if !ok || pending != server {
		return nil, fmt.Errorf("commit called for server that is not pending for service %q", serviceName)
	}
	delete(s.pendingServers, serviceName)
	previous := s.serviceServers[serviceName]
	s.serviceServers[serviceName] = server
	return previous, nil
}

// CloseServerInstance closes a tsnet server that has been superseded (or is
// otherwise no longer registered by name). It does not mutate the
// serviceServers map, so it is safe to call after a CommitService even though
// the service name now points at a different, active server.
func (s *Server) CloseServerInstance(server tsnetpkg.TSNetServer, serviceName string) error {
	if server == nil {
		return nil
	}
	return s.closeServerWithTimeout(server, serviceName, tsnetServerCloseTimeout)
}

// DiscardService abandons the pending server for serviceName whose
// listener/service could not be brought into service. The pending server is
// closed; any already committed server for serviceName is left untouched.
func (s *Server) DiscardService(serviceName string, server tsnetpkg.TSNetServer) error {
	s.mu.Lock()
	pending, ok := s.pendingServers[serviceName]
	if !ok || pending != server {
		s.mu.Unlock()
		return nil
	}
	delete(s.pendingServers, serviceName)
	s.mu.Unlock()

	return s.closeServerWithTimeout(server, serviceName, tsnetServerCloseTimeout)
}

// resolveBaseStateDir determines the base state directory and its source.
func (s *Server) resolveBaseStateDir() (string, string) {
	stateDir := s.config.StateDir
	stateDirSource := "config"
	if stateDir == "" {
		stateDir = os.Getenv("STATE_DIRECTORY")
		if stateDir != "" {
			stateDir, _, _ = strings.Cut(stateDir, ":")
			stateDirSource = "STATE_DIRECTORY env"
		}
	}
	if stateDir == "" {
		stateDir = os.Getenv("TSBRIDGE_STATE_DIR")
		if stateDir != "" {
			stateDirSource = "TSBRIDGE_STATE_DIR env"
		}
	}
	if stateDir == "" {
		stateDir = getDefaultStateDir()
		stateDirSource = "XDG default"
	}
	return stateDir, stateDirSource
}

// prepareServiceAuth handles auth key generation/resolution based on service type and existing state.
// Returns true if an auth key was set on the server, false if existing state is being used.
func (s *Server) prepareServiceAuth(serviceServer tsnetpkg.TSNetServer, svc config.Service, baseStateDir string) (bool, error) {
	var needsAuthKey bool
	var authKeyReason string

	if svc.Ephemeral {
		needsAuthKey = true
		authKeyReason = "ephemeral service"
		slog.Debug("skipping state check for ephemeral service", "service", svc.Name)
	} else {
		hasState := hasExistingState(baseStateDir, svc.Name)
		needsAuthKey = !hasState
		if needsAuthKey {
			authKeyReason = "no existing state found"
		}
		slog.Debug("checking for existing state",
			"service", svc.Name,
			"has_existing_state", hasState,
			"state_dir", baseStateDir,
		)
	}

	if needsAuthKey {
		// Now we actually need auth, so validate that we have OAuth or authkey
		if err := ValidateTailscaleSecrets(s.config); err != nil {
			return false, tserrors.WrapConfig(err, fmt.Sprintf("service %q needs authentication but %s", svc.Name, err.Error()))
		}

		slog.Debug("generating auth key", "service", svc.Name, "reason", authKeyReason)
		cfg := config.Config{Tailscale: s.config}
		authKey, err := generateOrResolveAuthKey(cfg, svc)
		if err != nil {
			return false, tserrors.WrapConfig(err, fmt.Sprintf("resolving auth key for service %q", svc.Name))
		}
		serviceServer.SetAuthKey(authKey)
		slog.Debug("auth key set for service", "service", svc.Name)
	} else {
		slog.Debug("using existing state, no auth key needed", "service", svc.Name)
	}
	return needsAuthKey, nil
}

// startServerWithTimeout starts a tsnet server with a timeout to prevent hanging.
// Uses the context-aware Up() method which handles cancellation internally,
// avoiding concurrency issues between Start() and Close().
func (s *Server) startServerWithTimeout(server tsnetpkg.TSNetServer, serviceName string, timeout time.Duration) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	_, err := server.Up(ctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			slog.Warn("tsnet server start timed out",
				"service", serviceName,
				"timeout", timeout,
				"duration", time.Since(start),
			)
			return tserrors.NewTimeoutError(fmt.Sprintf("starting tsnet server for service %q (check network connectivity to Tailscale)", serviceName), timeout)
		}
		return tserrors.WrapResource(err, fmt.Sprintf("starting tsnet server for service %q", serviceName))
	}

	slog.Debug("tsnet server started successfully", "service", serviceName, "duration", time.Since(start))
	return nil
}

// createServiceListener creates the appropriate net.Listener based on TLS mode and funnel settings.
func (s *Server) createServiceListener(serviceServer tsnetpkg.TSNetServer, svc config.Service, tlsMode string, funnelEnabled bool, listenStart time.Time) (net.Listener, error) {
	if funnelEnabled {
		return s.createFunnelListener(serviceServer, svc.Name, listenStart)
	}

	listenAddr := s.determineListenAddr(svc, tlsMode)

	switch tlsMode {
	case config.TLSModeAuto:
		return s.createTLSListener(serviceServer, svc.Name, listenAddr, listenStart)
	case config.TLSModeOff:
		return s.createPlainListener(serviceServer, svc.Name, listenAddr, listenStart)
	default:
		return nil, tserrors.NewValidationError(fmt.Sprintf("invalid TLS mode: %q", tlsMode))
	}
}

// createFunnelListener creates a funnel listener.
func (s *Server) createFunnelListener(serviceServer tsnetpkg.TSNetServer, serviceName string, listenStart time.Time) (net.Listener, error) {
	listenerStart := time.Now()
	slog.Debug("creating funnel listener", "service", serviceName, "address", ":443")
	listener, err := serviceServer.ListenFunnel("tcp", ":443")
	if err != nil {
		slog.Debug("funnel listener creation failed",
			"service", serviceName,
			"duration", time.Since(listenerStart),
			"error", err,
		)
		return nil, err
	}
	slog.Debug("funnel listener created successfully",
		"service", serviceName,
		"duration", time.Since(listenerStart),
		"total_duration", time.Since(listenStart),
	)
	return listener, nil
}

// createTLSListener creates a TLS listener with certificate priming.
func (s *Server) createTLSListener(serviceServer tsnetpkg.TSNetServer, serviceName, listenAddr string, listenStart time.Time) (net.Listener, error) {
	listenerStart := time.Now()
	slog.Debug("creating TLS listener", "service", serviceName, "address", listenAddr)
	listener, err := serviceServer.ListenTLS("tcp", listenAddr)
	if err != nil {
		slog.Debug("TLS listener creation failed",
			"service", serviceName,
			"duration", time.Since(listenerStart),
			"error", err,
		)
		return nil, err
	}
	slog.Debug("TLS listener created successfully",
		"service", serviceName,
		"duration", time.Since(listenerStart),
		"total_duration", time.Since(listenStart),
	)

	// Prime the TLS certificate asynchronously
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), certificatePrimingTimeout)
		defer cancel()
		start := time.Now()
		switch err := s.primeCertificate(ctx, serviceServer, serviceName); {
		case err == nil:
			slog.Debug("certificate primed successfully", "service", serviceName, "duration", time.Since(start))
		case !s.isRegistered(serviceName, serviceServer):
			// The service was removed or replaced while priming was in flight,
			// so the tsnet server it was talking to is already closed.
			slog.Debug("certificate priming abandoned", "service", serviceName, "error", err, "duration", time.Since(start))
		default:
			slog.Warn("certificate priming failed", "service", serviceName, "error", err, "duration", time.Since(start))
		}
	}()

	return listener, nil
}

// createPlainListener creates a plain (non-TLS) listener.
func (s *Server) createPlainListener(serviceServer tsnetpkg.TSNetServer, serviceName, listenAddr string, listenStart time.Time) (net.Listener, error) {
	listenerStart := time.Now()
	slog.Debug("creating plain listener", "service", serviceName, "address", listenAddr)
	listener, err := serviceServer.Listen("tcp", listenAddr)
	if err != nil {
		slog.Debug("plain listener creation failed",
			"service", serviceName,
			"duration", time.Since(listenerStart),
			"error", err,
		)
		return nil, err
	}
	slog.Debug("plain listener created successfully",
		"service", serviceName,
		"duration", time.Since(listenerStart),
		"total_duration", time.Since(listenStart),
	)
	return listener, nil
}

// determineListenAddr returns the address to listen on based on service config and TLS mode
func (s *Server) determineListenAddr(svc config.Service, tlsMode string) string {
	// Use ListenAddr if set
	if svc.ListenAddr != "" {
		return svc.ListenAddr
	}

	// Default ports based on TLS mode
	if tlsMode == config.TLSModeOff {
		return ":80"
	}
	return ":443"
}

// isRegistered reports whether server is still a committed (active)
// TSNetServer under serviceName. Pending replacements do not count: once the
// service has been replaced, the old server's certificate priming is
// abandoned because the old server has been shut down too.
func (s *Server) isRegistered(serviceName string, server tsnetpkg.TSNetServer) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serviceServers[serviceName] == server
}

// GetServiceServer returns the TSNetServer for a specific service
func (s *Server) GetServiceServer(serviceName string) tsnetpkg.TSNetServer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serviceServers[serviceName]
}

// GetServiceServerPending returns a pending (started by Listen but not yet
// committed) TSNetServer for a service. It is used by the service layer to
// hold a reference for later CommitService/DiscardService calls. Returns nil
// if no pending server exists.
func (s *Server) GetServiceServerPending(serviceName string) tsnetpkg.TSNetServer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingServers[serviceName]
}

// Close shuts down the server and all service servers, including any
// servers that were being prepared by an in-flight hot reload.
func (s *Server) Close() error {
	s.mu.Lock()
	servers := s.serviceServers
	pending := s.pendingServers
	s.serviceServers = make(map[string]tsnetpkg.TSNetServer)
	s.pendingServers = make(map[string]tsnetpkg.TSNetServer)
	s.mu.Unlock()

	var closeErrors []error

	// Close all service servers with timeout
	for serviceName, server := range servers {
		slog.Debug("closing tsnet server", "service", serviceName)
		if err := s.closeServerWithTimeout(server, serviceName, tsnetServerCloseTimeout); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}

	// Close pending (not yet committed) servers so no node is leaked when a
	// reload is interrupted by process shutdown.
	for serviceName, server := range pending {
		slog.Debug("closing pending tsnet server", "service", serviceName)
		if err := s.closeServerWithTimeout(server, serviceName, tsnetServerCloseTimeout); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}

	// Combine errors if any occurred
	if len(closeErrors) > 0 {
		return errors.Join(closeErrors...)
	}

	return nil
}

// closeServerWithTimeout closes a tsnet server with a timeout to prevent hanging
func (s *Server) closeServerWithTimeout(server tsnetpkg.TSNetServer, serviceName string, timeout time.Duration) error {
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- server.Close()
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case err := <-done:
		if err != nil {
			return tserrors.WrapResource(err, fmt.Sprintf("closing service %q", serviceName))
		}
		slog.Debug("tsnet server closed successfully", "service", serviceName, "duration", time.Since(start))
		return nil
	case <-timer.C:
		slog.Warn("tsnet server close timed out, forcing shutdown", "service", serviceName, "timeout", timeout, "duration", time.Since(start))
		return tserrors.NewTimeoutError(fmt.Sprintf("closing service %q", serviceName), timeout)
	}
}

// CloseService closes and removes the tsnet server for a specific service.
// Pending replacement servers are not affected: only the committed server is
// torn down, so a concurrent hot reload can still complete and re-commit a
// fresh server afterwards. Safe to call repeatedly.
func (s *Server) CloseService(serviceName string) error {
	s.mu.Lock()
	server, exists := s.serviceServers[serviceName]
	if !exists {
		s.mu.Unlock()
		// Service not found, nothing to do
		return nil
	}

	// Remove from the map immediately to prevent returning it to new callers
	delete(s.serviceServers, serviceName)
	s.mu.Unlock()

	// Close the tsnet server with timeout to avoid hangs
	if err := s.closeServerWithTimeout(server, serviceName, tsnetServerCloseTimeout); err != nil {
		return err
	}

	return nil
}

// ValidateTailscaleSecrets validates that either auth key or OAuth credentials are present.
// The actual validation and resolution is done by the config package.
func ValidateTailscaleSecrets(cfg config.Tailscale) error {
	// Config package has already resolved all secrets, so we just check if they exist
	if cfg.AuthKey.Value() != "" {
		return nil // Auth key is available, no need for OAuth
	}

	// Check if OAuth credentials are available
	if cfg.OAuthClientID != "" && cfg.OAuthClientSecret.Value() != "" {
		return nil
	}

	// If neither auth key nor complete OAuth credentials are available, return error
	if cfg.OAuthClientID == "" && cfg.OAuthClientSecret.Value() == "" {
		return tserrors.NewConfigError("either auth key or OAuth credentials (client ID and secret) must be provided")
	}

	// One OAuth credential is missing
	if cfg.OAuthClientID == "" {
		return tserrors.NewConfigError("OAuth client ID is missing")
	}
	return tserrors.NewConfigError("OAuth client secret is missing")
}

// getDefaultStateDir returns the default state directory using platform-specific paths
func getDefaultStateDir() string {
	// Use XDG data directory which handles cross-platform paths correctly
	return filepath.Join(xdg.DataHome, "tsbridge")
}

// primeCertificate makes an HTTPS request to the service to trigger certificate provisioning with timeout
func (s *Server) primeCertificate(ctx context.Context, serviceServer tsnetpkg.TSNetServer, serviceName string) error {
	// Wait longer for the service to fully start and be reachable
	// This is especially important in Docker environments
	select {
	case <-time.After(tsnetServerStartDelay):
	case <-ctx.Done():
		return fmt.Errorf("context cancelled during initial wait: %w", ctx.Err())
	}

	// Get the LocalClient to fetch status
	lc, err := serviceServer.LocalClient()
	if err != nil {
		return fmt.Errorf("failed to get LocalClient for certificate priming: %w", err)
	}

	// Get status to find our FQDN using the provided context
	status, err := lc.StatusWithoutPeers(ctx)
	if err != nil {
		return fmt.Errorf("failed to get status for certificate priming: %w", err)
	}

	if status == nil || status.Self == nil {
		return fmt.Errorf("no self peer in status for certificate priming")
	}

	// Get the FQDN (DNSName includes trailing dot, so remove it)
	fqdn := strings.TrimSuffix(status.Self.DNSName, ".")
	if fqdn == "" {
		return fmt.Errorf("no DNS name found for certificate priming")
	}

	// Get the Tailscale IP address
	if len(status.Self.TailscaleIPs) == 0 {
		return fmt.Errorf("no Tailscale IP found for certificate priming")
	}

	tsIP := status.Self.TailscaleIPs[0].String()

	// Create a custom HTTP client that respects the context
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				// Skip verification since we're just priming the cert
				InsecureSkipVerify: true, // #nosec G402 - connecting to ourselves to prime certificate
				ServerName:         fqdn, // Use FQDN for SNI to get the correct certificate
			},
		},
	}

	// Always use the Tailscale IP to avoid DNS resolution issues
	url := fmt.Sprintf("https://%s", tsIP)

	slog.Info("priming TLS certificate",
		"service", serviceName,
		"url", url,
		"sni", fqdn)

	// Create request with context
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return fmt.Errorf("failed to create request for certificate priming: %w", err)
	}

	// Make the request - we don't care about the response
	resp, err := client.Do(req)
	if err != nil {
		// This is expected if the backend isn't ready yet
		slog.Info("certificate priming request completed (certificate will be provisioned on first request)",
			"service", serviceName,
			"url", url,
			"sni", fqdn,
			"error", err)
		return nil // Don't return error for expected connection failures
	}
	resp.Body.Close()

	slog.Info("TLS certificate primed successfully",
		"service", serviceName,
		"url", url,
		"sni", fqdn)
	return nil
}
