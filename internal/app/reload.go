package app

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/jtdowney/tsbridge/internal/config"
)

// serviceRegistryOps is the minimal interface for dynamic config reloads.
// It supports adding, removing, and updating services at runtime.
type serviceRegistryOps interface {
	AddService(svcCfg config.Service) error
	RemoveService(name string) error
	UpdateService(name string, newCfg config.Service) error
	// ActiveServiceConfigs returns the config of every service currently
	// serving traffic, keyed by name.
	ActiveServiceConfigs() map[string]config.Service
}

// reloadFailure captures a failed per-service switch with its operation.
type reloadFailure struct {
	operation string
	err       error
}

// reloadResult summarizes a converging reload for logging and metrics.
type reloadResult struct {
	removed []string
	added   []string
	updated []string
	// failed maps service name to the failed operation and error. A service
	// listed here retained its previous configuration and is still serving.
	failed map[string]reloadFailure
}

// anyFailure reports whether at least one per-service switch failed.
func (r reloadResult) anyFailure() bool { return len(r.failed) > 0 }

// reloadConfigWithRegistry converges the running services toward newCfg.
//
// Each service is switched independently. A failure on one service never
// affects the others: an add/update that fails leaves any previously running
// service untouched with its old configuration, and a remove that fails keeps
// the service serving. After all operations complete, the registry's active
// configuration is the per-service reconciliation of intended and surviving
// services; callers persist exactly that snapshot so the in-memory config
// always matches what is actually listening.
func reloadConfigWithRegistry(oldCfg, newCfg *config.Config, registry serviceRegistryOps) (*reloadResult, error) {
	toRemove := findServicesToRemove(oldCfg, newCfg)
	toAdd := findServicesToAdd(oldCfg, newCfg)
	toUpdate := findServicesToUpdate(oldCfg, newCfg)

	result := &reloadResult{failed: make(map[string]reloadFailure)}

	if len(toRemove) > 0 || len(toAdd) > 0 || len(toUpdate) > 0 {
		slog.Info("configuration changes detected",
			"services_to_remove", len(toRemove),
			"services_to_add", len(toAdd),
			"services_to_update", len(toUpdate))
	} else {
		slog.Info("no service configuration changes detected")
		return result, nil
	}

	var failures []error

	for _, name := range toRemove {
		if err := registry.RemoveService(name); err != nil {
			slog.Error("failed to remove service; service retained",
				"service", name,
				"error", err,
				"operation", "reload_remove")
			result.failed[name] = reloadFailure{operation: "remove", err: err}
			failures = append(failures, fmt.Errorf("remove service %q: %w", name, err))
		} else {
			slog.Info("removed service during reload",
				"service", name,
				"operation", "reload_remove")
			result.removed = append(result.removed, name)
		}
	}

	for _, svc := range toAdd {
		if err := registry.AddService(svc); err != nil {
			slog.Error("failed to add service; other services unaffected",
				"service", svc.Name,
				"error", err,
				"operation", "reload_add",
				"backend", svc.BackendAddr)
			result.failed[svc.Name] = reloadFailure{operation: "add", err: err}
			failures = append(failures, fmt.Errorf("add service %q: %w", svc.Name, err))
		} else {
			slog.Info("added service during reload",
				"service", svc.Name,
				"operation", "reload_add",
				"backend", svc.BackendAddr)
			result.added = append(result.added, svc.Name)
		}
	}

	for _, svc := range toUpdate {
		if err := registry.UpdateService(svc.Name, svc); err != nil {
			slog.Error("failed to update service; previous configuration retained",
				"service", svc.Name,
				"error", err,
				"operation", "reload_update",
				"backend", svc.BackendAddr)
			result.failed[svc.Name] = reloadFailure{operation: "update", err: err}
			failures = append(failures, fmt.Errorf("update service %q: %w", svc.Name, err))
		} else {
			slog.Info("updated service during reload",
				"service", svc.Name,
				"operation", "reload_update",
				"backend", svc.BackendAddr)
			result.updated = append(result.updated, svc.Name)
		}
	}

	if len(failures) > 0 {
		slog.Warn("configuration reload completed with errors; failed services retained previous configuration",
			"removed", len(result.removed),
			"added", len(result.added),
			"updated", len(result.updated),
			"failed", len(result.failed))
	} else {
		slog.Info("configuration reload completed successfully",
			"removed", len(result.removed),
			"added", len(result.added),
			"updated", len(result.updated))
	}

	return result, errors.Join(failures...)
}

// reconcileConfig builds the config that matches the services actually
// serving after a reload. Global and Tailscale settings always come from the
// newly intended config; the service list is rebuilt from the registry's
// active service configurations, so a service whose switch failed keeps its
// previous entry while every successful change reflects the new intent.
func reconcileConfig(intended *config.Config, active map[string]config.Service) *config.Config {
	reconciled := *intended // shallow copy preserves Global/Tailscale settings

	// Preserve the intended ordering, substituting the active config for each
	// surviving service, then append any service only present at runtime.
	services := make([]config.Service, 0, len(active))
	seen := make(map[string]bool, len(active))
	for _, svc := range intended.Services {
		if live, ok := active[svc.Name]; ok {
			services = append(services, live)
			seen[svc.Name] = true
		}
	}
	for name, svc := range active {
		if !seen[name] {
			services = append(services, svc)
		}
	}
	reconciled.Services = services
	return &reconciled
}
