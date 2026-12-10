// Package service provides an in-process façade over magellan's BMC operations.
//
// Both the CLI and the (forthcoming) daemon are intended to drive BMC work
// through this single shared core so behavior stays consistent across
// front-ends. It composes the existing magellan, crawler, power, and bmc
// packages; it deliberately holds no logic of its own beyond wiring.
package service

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/openchami/magellan/internal/format"
	magellan "github.com/openchami/magellan/pkg"
	"github.com/openchami/magellan/pkg/bmc"
	"github.com/openchami/magellan/pkg/crawler"
	"github.com/openchami/magellan/pkg/models"
	"github.com/openchami/magellan/pkg/power"
	"github.com/openchami/magellan/pkg/secrets"
	"github.com/stmcginnis/gofish/schemas"
)

// ErrShuttingDown is returned by every operation attempted after Shutdown has
// begun. It is deliberately distinct from a BMC failure so callers (and the
// REST layer) can surface it as a retryable "try again later" rejection
// rather than an error about the target.
var ErrShuttingDown = errors.New("service is shutting down")

// Service is the shared BMC interaction core. A single instance is intended to
// be long-lived (owned by the daemon) or short-lived (constructed per CLI
// invocation); it is safe for concurrent use because the underlying Manager is.
//
// Beyond wiring, the Service owns two pieces of lifecycle state:
//
//   - Per-target serialization: mutating power operations (Reset,
//     ResetOperation, PowerTransition) against the same (BMC, system) pair are
//     serialized, so concurrent conflicting operations take effect one at a
//     time instead of interleaving on the machine.
//   - Shutdown: Shutdown flips the service into a draining state (new
//     operations are rejected with ErrShuttingDown), cancels the root context
//     that all of the service's BMC sessions derive from — aborting any
//     in-flight BMC I/O — and waits for in-flight operations to unwind.
type Service struct {
	// Manager is the BMC connection authority. Defaults to a manager bound to
	// the service's root context, so cached sessions die with the service.
	Manager *bmc.Manager
	// Secrets is the credential store used to resolve BMC credentials.
	Secrets secrets.SecretStore
	// Insecure controls whether TLS verification is skipped when connecting.
	Insecure bool
	// Vendor forces a specific vendor plugin (e.g. "hpe") for every connection
	// this service opens, instead of auto-detection. Empty selects automatically.
	Vendor string

	rootCtx    context.Context
	rootCancel context.CancelFunc

	locks    *keyedLocker
	draining atomic.Bool
	wg       sync.WaitGroup
	shutOnce sync.Once
}

// New constructs a Service backed by its own BMC manager (bound to the
// service root context) and the given credential store.
func New(store secrets.SecretStore) *Service {
	rootCtx, rootCancel := context.WithCancel(context.Background())
	return &Service{
		Manager:    bmc.NewManagerWithContext(rootCtx),
		Secrets:    store,
		rootCtx:    rootCtx,
		rootCancel: rootCancel,
		locks:      newKeyedLocker(),
	}
}

// Context returns the service's root context. It is cancelled when Shutdown
// begins; the REST layer uses it to propagate shutdown cancellation into
// in-flight request contexts.
func (s *Service) Context() context.Context { return s.rootCtx }

// Done closes when the service's root context is cancelled (i.e. Shutdown has
// begun).
func (s *Service) Done() <-chan struct{} { return s.rootCtx.Done() }

// Draining reports whether the service has begun shutting down.
func (s *Service) Draining() bool { return s.draining.Load() }

// beginOp gates the start of a service operation: it returns false once the
// service is draining. On success the caller must invoke the returned
// function exactly once when the operation finishes.
func (s *Service) beginOp() (end func(), ok bool) {
	if s.draining.Load() {
		return nil, false
	}
	s.wg.Add(1)
	if s.draining.Load() {
		// Lost a race with Shutdown; back out so Wait cannot miss us.
		s.wg.Done()
		return nil, false
	}
	return s.wg.Done, true
}

// Shutdown stops the service accepting new work, cancels every BMC session
// derived from the service root context (aborting in-flight BMC I/O), and
// waits until in-flight operations have unwound or ctx expires. It is safe to
// call more than once; only the first call drains.
func (s *Service) Shutdown(ctx context.Context) error {
	s.shutOnce.Do(func() {
		s.draining.Store(true)
		s.rootCancel()
	})
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// connConfig builds a connection config for a BMC URI using the service's
// credential store, TLS settings, and vendor override.
func (s *Service) connConfig(uri string, insecure bool) crawler.CrawlerConfig {
	return crawler.CrawlerConfig{
		URI:             uri,
		Insecure:        insecure,
		CredentialStore: s.Secrets,
		UseDefault:      true,
		Vendor:          s.Vendor,
	}
}

// Scan searches the network for BMC (and optionally PDU) assets.
func (s *Service) Scan(params *magellan.ScanParams) []magellan.RemoteAsset {
	return magellan.ScanForAssets(params)
}

// Collect crawls the given assets for Redfish inventory. SecretStore on params
// is filled from the service when unset.
func (s *Service) Collect(assets []magellan.RemoteAsset, params *magellan.CollectParams) ([]map[string]any, error) {
	if params.SecretStore == nil {
		params.SecretStore = s.Secrets
	}
	return magellan.CollectInventory(&assets, params)
}

// CrawlForInventory retrieves Redfish systems and managers from a single BMC.
func (s *Service) CrawlForInventory(uri string, insecure ...bool) ([]models.InventoryDetail, []models.Manager, error) {
	ins := s.Insecure
	if len(insecure) > 0 {
		ins = ins || insecure[0]
	}
	cfg := s.connConfig(uri, ins)
	systems, err := crawler.CrawlBMCForSystems(cfg)
	if err != nil {
		return systems, nil, err
	}
	managers, err := crawler.CrawlBMCForManagers(cfg)
	return systems, managers, err
}

// crawlableNode adapts a (BMC URI, system ID) pair to power's node type,
// binding it to the service's manager so sessions share the service lifecycle.
func (s *Service) crawlableNode(uri, systemID string, insecure bool) power.CrawlableNode {
	return power.CrawlableNode{
		ConnConfig: s.connConfig(uri, insecure),
		NodeID:     systemID,
		Manager:    s.Manager,
	}
}

// resolveInsecure merges the service-level insecure flag with the per-call one.
func (s *Service) resolveInsecure(insecure []bool) bool {
	ins := s.Insecure
	if len(insecure) > 0 {
		ins = ins || insecure[0]
	}
	return ins
}

// PowerState returns the current power state of a ComputerSystem. Reads are
// deliberately not serialized behind in-flight power operations on the same
// target, so status polling stays responsive while an operation is running.
func (s *Service) PowerState(ctx context.Context, uri, systemID string, insecure ...bool) (schemas.PowerState, error) {
	end, ok := s.beginOp()
	if !ok {
		return "", ErrShuttingDown
	}
	defer end()
	return power.GetPowerState(ctx, s.crawlableNode(uri, systemID, s.resolveInsecure(insecure)))
}

// ResetTypes returns the reset types supported by a ComputerSystem.
func (s *Service) ResetTypes(ctx context.Context, uri, systemID string, insecure ...bool) ([]schemas.ResetType, error) {
	end, ok := s.beginOp()
	if !ok {
		return nil, ErrShuttingDown
	}
	defer end()
	return power.GetResetTypes(ctx, s.crawlableNode(uri, systemID, s.resolveInsecure(insecure)))
}

// lockTarget serializes a mutating power operation against other mutating
// operations on the same (BMC, system) pair. The wait honors ctx, so a queued
// caller whose request is cancelled stops waiting instead of eventually
// firing an operation nobody is listening for.
func (s *Service) lockTarget(ctx context.Context, uri, systemID string) (func(), error) {
	return s.locks.Lock(ctx, uri+"|"+systemID)
}

// Reset issues a reset of the given raw Redfish type to a ComputerSystem,
// returning the gofish task-monitor handle when the BMC models it asynchronously.
func (s *Service) Reset(ctx context.Context, uri, systemID string, resetType schemas.ResetType, insecure ...bool) (*schemas.TaskMonitorInfo, error) {
	end, ok := s.beginOp()
	if !ok {
		return nil, ErrShuttingDown
	}
	defer end()
	unlock, err := s.lockTarget(ctx, uri, systemID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	return power.ResetComputerSystem(ctx, s.crawlableNode(uri, systemID, s.resolveInsecure(insecure)), resetType)
}

// ResetOperation performs a vendor-neutral power Operation (e.g. bmc.OpOff) on a
// ComputerSystem, resolving it to a supported reset type with the
// graceful→forced fallback chain. It returns bmc.ErrUnsupportedOperation when the
// operation cannot be satisfied by the target's advertised reset types.
func (s *Service) ResetOperation(ctx context.Context, uri, systemID string, op bmc.Operation, insecure ...bool) (*schemas.TaskMonitorInfo, error) {
	end, ok := s.beginOp()
	if !ok {
		return nil, ErrShuttingDown
	}
	defer end()
	unlock, err := s.lockTarget(ctx, uri, systemID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	return power.ResetOperation(ctx, s.crawlableNode(uri, systemID, s.resolveInsecure(insecure)), op)
}

// PowerTransition performs and confirms a vendor-neutral power operation. The
// target lock is held for the whole transition — issue plus confirmation — so
// a later conflicting operation cannot interleave with the confirmation loop
// of an earlier one.
func (s *Service) PowerTransition(ctx context.Context, uri, systemID string, op bmc.Operation, opts bmc.TransitionOptions, insecure ...bool) (*bmc.TransitionResult, error) {
	end, ok := s.beginOp()
	if !ok {
		return nil, ErrShuttingDown
	}
	defer end()
	unlock, err := s.lockTarget(ctx, uri, systemID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	return power.PowerTransition(ctx, s.crawlableNode(uri, systemID, s.resolveInsecure(insecure)), op, opts)
}

// Close releases any cached BMC sessions held by the manager and cancels the
// service root context. It does not wait for in-flight operations; daemon
// shutdown should call Shutdown first.
func (s *Service) Close() {
	s.rootCancel()
	s.Manager.LogoutAll()
	if closer, ok := s.Secrets.(io.Closer); ok {
		_ = closer.Close()
	}
}

// Format is re-exported for callers that need to reference data formats without
// importing the internal package directly.
type Format = format.DataFormat
