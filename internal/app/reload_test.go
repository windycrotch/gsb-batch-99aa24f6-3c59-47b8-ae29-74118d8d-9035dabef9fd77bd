package app

import (
	"context"
	"errors"
	"testing"

	"github.com/jtdowney/tsbridge/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockServiceRegistry mocks the service registry for testing
type mockServiceRegistry struct {
	services           map[string]*config.Service
	addServiceError    error
	removeServiceError error
	updateServiceError error
	addServiceCalls    []config.Service
	removeServiceCalls []string
	updateServiceCalls []updateCall
	operationCalls     []string
}

type updateCall struct {
	name   string
	config config.Service
}

func newMockServiceRegistry() *mockServiceRegistry {
	return &mockServiceRegistry{
		services:           make(map[string]*config.Service),
		addServiceCalls:    []config.Service{},
		removeServiceCalls: []string{},
		updateServiceCalls: []updateCall{},
	}
}

func (m *mockServiceRegistry) AddService(svcCfg config.Service) error {
	m.operationCalls = append(m.operationCalls, "add:"+svcCfg.Name)
	m.addServiceCalls = append(m.addServiceCalls, svcCfg)
	if m.addServiceError != nil {
		return m.addServiceError
	}
	m.services[svcCfg.Name] = &svcCfg
	return nil
}

func (m *mockServiceRegistry) RemoveService(name string) error {
	m.operationCalls = append(m.operationCalls, "remove:"+name)
	m.removeServiceCalls = append(m.removeServiceCalls, name)
	if m.removeServiceError != nil {
		return m.removeServiceError
	}
	delete(m.services, name)
	return nil
}

func (m *mockServiceRegistry) UpdateService(name string, newCfg config.Service) error {
	m.operationCalls = append(m.operationCalls, "update:"+name)
	m.updateServiceCalls = append(m.updateServiceCalls, updateCall{name: name, config: newCfg})
	if m.updateServiceError != nil {
		return m.updateServiceError
	}
	m.services[name] = &newCfg
	return nil
}

func (m *mockServiceRegistry) Shutdown(ctx context.Context) error {
	return nil
}

// ActiveServiceConfigs returns the mock's current service configurations.
func (m *mockServiceRegistry) ActiveServiceConfigs() map[string]config.Service {
	out := make(map[string]config.Service, len(m.services))
	for name, svc := range m.services {
		out[name] = *svc
	}
	return out
}

func TestReloadConfigWithRegistry_WithErrors(t *testing.T) {
	tests := []struct {
		name               string
		oldCfg             *config.Config
		newCfg             *config.Config
		addServiceError    error
		removeServiceError error
		updateServiceError error
		expectError        bool
		expectAddCalls     int
		expectRemoveCalls  int
		expectUpdateCalls  int
	}{
		{
			name: "successful reload with all operations",
			oldCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
					{Name: "svc2", BackendAddr: "http://localhost:8002"},
					{Name: "svc3", BackendAddr: "http://localhost:8003"},
				},
			},
			newCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"}, // unchanged
					{Name: "svc2", BackendAddr: "http://localhost:8022"}, // updated
					{Name: "svc4", BackendAddr: "http://localhost:8004"}, // added
				},
			},
			expectError:       false,
			expectAddCalls:    1,
			expectRemoveCalls: 1,
			expectUpdateCalls: 1,
		},
		{
			name: "add service failure",
			oldCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
				},
			},
			newCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
					{Name: "svc2", BackendAddr: "http://localhost:8002"},
				},
			},
			addServiceError:   errors.New("failed to add service"),
			expectError:       true,
			expectAddCalls:    1,
			expectRemoveCalls: 0,
			expectUpdateCalls: 0,
		},
		{
			name: "remove service failure",
			oldCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
					{Name: "svc2", BackendAddr: "http://localhost:8002"},
				},
			},
			newCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
				},
			},
			removeServiceError: errors.New("failed to remove service"),
			expectError:        true,
			expectAddCalls:     0,
			expectRemoveCalls:  1,
			expectUpdateCalls:  0,
		},
		{
			name: "update service failure",
			oldCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
				},
			},
			newCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8002"},
				},
			},
			updateServiceError: errors.New("failed to update service"),
			expectError:        true,
			expectAddCalls:     0,
			expectRemoveCalls:  0,
			expectUpdateCalls:  1,
		},
		{
			name: "multiple failures continues processing",
			oldCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc1", BackendAddr: "http://localhost:8001"},
					{Name: "svc2", BackendAddr: "http://localhost:8002"},
					{Name: "svc3", BackendAddr: "http://localhost:8003"},
				},
			},
			newCfg: &config.Config{
				Services: []config.Service{
					{Name: "svc2", BackendAddr: "http://localhost:8022"}, // update
					{Name: "svc4", BackendAddr: "http://localhost:8004"}, // add
				},
			},
			addServiceError:    errors.New("add failed"),
			removeServiceError: errors.New("remove failed"),
			updateServiceError: errors.New("update failed"),
			expectError:        true,
			expectAddCalls:     1,
			expectRemoveCalls:  2, // svc1 and svc3
			expectUpdateCalls:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockRegistry := newMockServiceRegistry()
			mockRegistry.addServiceError = tt.addServiceError
			mockRegistry.removeServiceError = tt.removeServiceError
			mockRegistry.updateServiceError = tt.updateServiceError

			// Pre-populate services for old config
			for _, svc := range tt.oldCfg.Services {
				mockRegistry.services[svc.Name] = &svc
			}

			_, err := reloadConfigWithRegistry(tt.oldCfg, tt.newCfg, mockRegistry)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			// Verify expected calls were made
			assert.Len(t, mockRegistry.addServiceCalls, tt.expectAddCalls, "unexpected number of AddService calls")
			assert.Len(t, mockRegistry.removeServiceCalls, tt.expectRemoveCalls, "unexpected number of RemoveService calls")
			assert.Len(t, mockRegistry.updateServiceCalls, tt.expectUpdateCalls, "unexpected number of UpdateService calls")

		})
	}
}

func TestReloadConfigWithRegistry_JoinsFailuresWithOperationContext(t *testing.T) {
	removeErr := errors.New("remove failed")
	addErr := errors.New("add failed")
	updateErr := errors.New("update failed")
	registry := newMockServiceRegistry()
	registry.removeServiceError = removeErr
	registry.addServiceError = addErr
	registry.updateServiceError = updateErr

	oldCfg := &config.Config{Services: []config.Service{
		{Name: "remove-me", BackendAddr: "http://localhost:8001"},
		{Name: "update-me", BackendAddr: "http://localhost:8002"},
	}}
	newCfg := &config.Config{Services: []config.Service{
		{Name: "update-me", BackendAddr: "http://localhost:8022"},
		{Name: "add-me", BackendAddr: "http://localhost:8003"},
	}}

	_, err := reloadConfigWithRegistry(oldCfg, newCfg, registry)

	require.Error(t, err)
	assert.ErrorIs(t, err, removeErr)
	assert.ErrorIs(t, err, addErr)
	assert.ErrorIs(t, err, updateErr)
	assert.ErrorContains(t, err, `remove service "remove-me"`)
	assert.ErrorContains(t, err, `add service "add-me"`)
	assert.ErrorContains(t, err, `update service "update-me"`)
	assert.Equal(t, []string{"remove:remove-me", "add:add-me", "update:update-me"}, registry.operationCalls)
}

func TestReloadConfigWithRegistry_PartialFailure(t *testing.T) {
	oldCfg := &config.Config{
		Services: []config.Service{
			{Name: "svc1", BackendAddr: "http://localhost:8001"},
			{Name: "svc2", BackendAddr: "http://localhost:8002"},
		},
	}

	newCfg := &config.Config{
		Services: []config.Service{
			{Name: "svc3", BackendAddr: "http://localhost:8003"},
			{Name: "svc4", BackendAddr: "http://localhost:8004"},
			{Name: "svc5", BackendAddr: "http://localhost:8005"},
		},
	}

	// Create a mock that fails only for svc4
	mockRegistry := &mockServiceRegistryWithConditions{
		mockServiceRegistry: *newMockServiceRegistry(),
		failOnServiceName:   "svc4",
		failureError:        errors.New("simulated error"),
	}

	// Pre-populate services
	for _, svc := range oldCfg.Services {
		mockRegistry.services[svc.Name] = &svc
	}

	result, err := reloadConfigWithRegistry(oldCfg, newCfg, mockRegistry)
	require.Error(t, err)
	require.NotNil(t, result)

	// Should have attempted all operations despite failures
	assert.Len(t, mockRegistry.removeServiceCalls, 2) // svc1, svc2
	assert.Len(t, mockRegistry.addServiceCalls, 3)    // svc3, svc4, svc5

	// Check that partial success occurred
	_, hasSvc3 := mockRegistry.services["svc3"]
	_, hasSvc4 := mockRegistry.services["svc4"]
	_, hasSvc5 := mockRegistry.services["svc5"]
	assert.True(t, hasSvc3, "svc3 should have been added")
	assert.False(t, hasSvc4, "svc4 should not have been added (failed)")
	assert.True(t, hasSvc5, "svc5 should have been added")
}

// mockServiceRegistryWithConditions extends mockServiceRegistry to allow conditional failures
type mockServiceRegistryWithConditions struct {
	mockServiceRegistry
	failOnServiceName string
	failureError      error
}

func (m *mockServiceRegistryWithConditions) AddService(svcCfg config.Service) error {
	m.addServiceCalls = append(m.addServiceCalls, svcCfg)
	if svcCfg.Name == m.failOnServiceName && m.failureError != nil {
		return m.failureError
	}
	m.services[svcCfg.Name] = &svcCfg
	return nil
}

// mockRegistryConditionalUpdate fails UpdateService only for one named
// service, letting every other operation succeed against the in-memory map.
type mockRegistryConditionalUpdate struct {
	mockServiceRegistry
	failUpdate string
	failureErr error
}

func (m *mockRegistryConditionalUpdate) UpdateService(name string, newCfg config.Service) error {
	m.operationCalls = append(m.operationCalls, "update:"+name)
	m.updateServiceCalls = append(m.updateServiceCalls, updateCall{name: name, config: newCfg})
	if name == m.failUpdate {
		return m.failureErr
	}
	m.services[name] = &newCfg
	return nil
}

// TestReloadConfigWithRegistry_FailedUpdateRetainsOldConfig proves the central
// hot-reload requirement: when one service's update fails, it keeps its prior
// configuration while the other services in the same batch switch normally.
func TestReloadConfigWithRegistry_FailedUpdateRetainsOldConfig(t *testing.T) {
	oldCfg := &config.Config{
		Services: []config.Service{
			{Name: "good", BackendAddr: "http://localhost:1001", TLSMode: "off"},
			{Name: "broken", BackendAddr: "http://localhost:2001", TLSMode: "off"},
		},
	}
	newCfg := &config.Config{
		Services: []config.Service{
			{Name: "good", BackendAddr: "http://localhost:1002", TLSMode: "off"},
			{Name: "broken", BackendAddr: "http://localhost:2002", TLSMode: "off"},
		},
	}

	registry := &mockRegistryConditionalUpdate{
		mockServiceRegistry: *newMockServiceRegistry(),
		failUpdate:          "broken",
		failureErr:          errors.New("backend unavailable"),
	}
	for _, svc := range oldCfg.Services {
		s := svc
		registry.services[svc.Name] = &s
	}

	result, err := reloadConfigWithRegistry(oldCfg, newCfg, registry)

	// The batch reports a failure, but only for the broken service.
	require.Error(t, err)
	require.Len(t, result.failed, 1)
	_, brokenFailed := result.failed["broken"]
	assert.True(t, brokenFailed)

	// The good service adopted its new backend.
	assert.Equal(t, "http://localhost:1002", registry.services["good"].BackendAddr)
	// The broken service kept serving its previous backend.
	assert.Equal(t, "http://localhost:2001", registry.services["broken"].BackendAddr)
}

// TestReloadConfigWithRegistry_FailureIsolationAcrossOperations verifies that a
// failing add does not roll back successful removes/updates in the same batch
// and that the surviving service table is independently consistent.
func TestReloadConfigWithRegistry_FailureIsolationAcrossOperations(t *testing.T) {
	oldCfg := &config.Config{
		Services: []config.Service{
			{Name: "keep", BackendAddr: "http://localhost:1", TLSMode: "off"},
			{Name: "remove-me", BackendAddr: "http://localhost:2", TLSMode: "off"},
		},
	}
	newCfg := &config.Config{
		Services: []config.Service{
			{Name: "keep", BackendAddr: "http://localhost:1-new", TLSMode: "off"},
			{Name: "add-fails", BackendAddr: "http://localhost:3", TLSMode: "off"},
		},
	}

	registry := &mockServiceRegistryWithConditions{
		mockServiceRegistry: *newMockServiceRegistry(),
		failOnServiceName:   "add-fails",
		failureError:        errors.New("cannot listen"),
	}
	for _, svc := range oldCfg.Services {
		s := svc
		registry.services[svc.Name] = &s
	}

	result, err := reloadConfigWithRegistry(oldCfg, newCfg, registry)
	require.Error(t, err)
	assert.Contains(t, result.failed, "add-fails")

	// The remove and update succeeded despite the add failure.
	_, keepExists := registry.services["keep"]
	assert.True(t, keepExists)
	assert.Equal(t, "http://localhost:1-new", registry.services["keep"].BackendAddr)
	_, removedStillThere := registry.services["remove-me"]
	assert.False(t, removedStillThere, "removed service should stay gone")
	_, addedFailedPresent := registry.services["add-fails"]
	assert.False(t, addedFailedPresent, "failed add must not register a service")
}

// TestReconcileConfig_MatchesLiveServices verifies the persisted config is
// rebuilt from the services actually listening, so a failed switch leaves the
// in-memory config on the previous configuration.
func TestReconcileConfig_MatchesLiveServices(t *testing.T) {
	intended := &config.Config{
		Global: config.Global{MetricsAddr: "127.0.0.1:9000"},
		Services: []config.Service{
			{Name: "switched", BackendAddr: "http://new:8080", TLSMode: "off"},
			{Name: "retained", BackendAddr: "http://new:9090", TLSMode: "off"},
			{Name: "dropped", BackendAddr: "http://gone:7070", TLSMode: "off"},
		},
	}
	// Live state: switched took the new config, retained kept its old config,
	// and dropped was removed (absent from the live map).
	active := map[string]config.Service{
		"switched": {Name: "switched", BackendAddr: "http://new:8080", TLSMode: "off"},
		"retained": {Name: "retained", BackendAddr: "http://old:9090", TLSMode: "off"},
	}

	got := reconcileConfig(intended, active)

	// Global settings always track the intended config.
	assert.Equal(t, "127.0.0.1:9000", got.Global.MetricsAddr)

	byName := make(map[string]config.Service, len(got.Services))
	for _, svc := range got.Services {
		byName[svc.Name] = svc
	}
	assert.Len(t, byName, 2)
	assert.Equal(t, "http://new:8080", byName["switched"].BackendAddr)
	assert.Equal(t, "http://old:9090", byName["retained"].BackendAddr)
	_, hasDropped := byName["dropped"]
	assert.False(t, hasDropped, "removed service must not be reconciled back in")

	// The intended slice ordering is preserved for the surviving entries.
	assert.Equal(t, "switched", got.Services[0].Name)
	assert.Equal(t, "retained", got.Services[1].Name)
}
