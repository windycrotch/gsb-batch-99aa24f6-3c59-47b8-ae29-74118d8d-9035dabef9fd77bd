// SPDX-FileCopyrightText: SUSE LLC
// SPDX-License-Identifier: GPL-3.0-or-later

package factsengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/trento-project/agent/v3/internal/factsengine/gatherers"
	"github.com/trento-project/agent/v3/internal/messaging"
	"github.com/trento-project/agent/v3/pkg/factsengine/entities"
	"github.com/trento-project/contracts/go/pkg/events"
)

const (
	FactsGatheringRequested = "Trento.Checks.V1.FactsGatheringRequested"

	// maxTrackedExecutions bounds the amount of execution identifiers kept in
	// memory to detect duplicated deliveries.
	maxTrackedExecutions = 2048
)

func HandleEvent(
	ctx context.Context,
	event []byte,
	agentID string,
	adapter messaging.Adapter,
	registry gatherers.Registry,
) error {
	eventType, err := events.EventType(event)
	if err != nil {
		return fmt.Errorf("Error getting event type: %w", err)
	}

	switch eventType {
	case FactsGatheringRequested:
		factsRequest, err := FactsGatheringRequestedFromEvent(event)
		if err != nil {
			return err
		}

		agentFactsRequest := getAgentFacts(agentID, factsRequest)

		if agentFactsRequest == nil {
			slog.Info("FactsGatheringRequested is not for this agent. Discarding facts gathering execution")

			return nil
		}

		// A given execution may be delivered more than once (redeliveries,
		// duplicate messages, retries). Only the first delivery performs the
		// gathering and publishes its result; the following ones are no-ops.
		if factsRequest.ExecutionID == "" {
			return handleFactsGathering(ctx, factsRequest, agentFactsRequest, agentID, registry, adapter)
		}

		return defaultExecutions.Run(factsRequest.ExecutionID, func() error {
			return handleFactsGathering(ctx, factsRequest, agentFactsRequest, agentID, registry, adapter)
		})
	default:
		return fmt.Errorf("Invalid event type: %s", eventType)
	}
}

func handleFactsGathering(
	ctx context.Context,
	factsRequest *entities.FactsGatheringRequested,
	agentFactsRequest *entities.FactsGatheringRequestedTarget,
	agentID string,
	registry gatherers.Registry,
	adapter messaging.Adapter,
) error {
	if ctx.Err() != nil {
		slog.Info("Facts gathering execution canceled before starting",
			"executionID", factsRequest.ExecutionID, "groupID", factsRequest.GroupID)

		return nil
	}

	// The whole execution has a hard deadline: after it expires the gathering
	// returns whatever it gathered, with error facts for the pending requests.
	gatheringCtx, cancelGathering := context.WithTimeout(ctx, MaxGatheringDuration)
	defer cancelGathering()

	gatheredFacts, err := gatherFacts(
		gatheringCtx,
		factsRequest.ExecutionID,
		agentID,
		factsRequest.GroupID,
		agentFactsRequest,
		registry,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			// The gathering was interrupted by the caller (or by the process
			// termination). Nothing is published, so no result event can be
			// observed after the cancellation.
			slog.Info("Facts gathering execution canceled",
				"executionID", factsRequest.ExecutionID, "groupID", factsRequest.GroupID)

			return nil //nolint:nilerr // a canceled gathering is not an error to report
		}

		slog.Error("Error gathering facts", "error", err)

		return fmt.Errorf("Error gathering facts: %w", err)
	}

	// Last check before publishing: a cancellation that happened while the
	// gathering was being assembled must not be followed by a result event. An
	// expired gathering budget is not a cancellation: the gathered facts (with
	// timeout errors for the pending requests) are still published.
	if errors.Is(ctx.Err(), context.Canceled) {
		slog.Info("Facts gathering execution canceled before publishing",
			"executionID", factsRequest.ExecutionID, "groupID", factsRequest.GroupID)

		return nil
	}

	slog.Info("Publishing gathered facts to the checks engine service")

	event, err := FactsGatheredToEvent(gatheredFacts)
	if err != nil {
		return fmt.Errorf("Error encoding gathered facts: %w", err)
	}

	err = adapter.Publish(executionsRoutingKey, events.ContentType(), event)
	if err != nil {
		slog.Error("Error publishing gathered facts", "error", err)

		return fmt.Errorf("Error publishing gathered facts: %w", err)
	}

	slog.Info("Gathered facts published properly")

	return nil
}

func getAgentFacts(
	agentID string,
	factsRequest *entities.FactsGatheringRequested,
) *entities.FactsGatheringRequestedTarget {
	for _, agentRequests := range factsRequest.Targets {
		if agentRequests.AgentID == agentID {
			return &agentRequests
		}
	}

	return nil
}

// executionGuard keeps track of the executions that are in progress or that
// already published their result, so a duplicated delivery of the same
// execution does not produce a duplicated result event.
type executionGuard struct {
	mu      sync.Mutex
	max     int
	entries map[string]*executionEntry
	queued  map[string]struct{}
	ordered []string
}

type executionEntry struct {
	done      chan struct{}
	succeeded bool
	detached  bool
}

func newExecutionGuard(max int) *executionGuard {
	return &executionGuard{
		max:     max,
		entries: make(map[string]*executionEntry),
		queued:  make(map[string]struct{}, max),
		ordered: make([]string, 0, max),
	}
}

//nolint:gochecknoglobals
var defaultExecutions = newExecutionGuard(maxTrackedExecutions)

// Run executes the given function once per executionID. Concurrent or
// subsequent callers for the same execution wait for the in-flight one and do
// not execute again once it succeeded. If the execution fails, the claim is
// released so a redelivery can try again.
func (g *executionGuard) Run(executionID string, execute func() error) error {
	for {
		g.mu.Lock()

		entry, found := g.entries[executionID]
		if found {
			g.mu.Unlock()

			<-entry.done

			if entry.succeeded {
				return nil
			}

			// The previous attempt did not succeed: retry.
			continue
		}

		entry = &executionEntry{done: make(chan struct{})}
		g.trackExecution(executionID, entry)
		g.mu.Unlock()

		err := execute()

		g.mu.Lock()
		entry.succeeded = err == nil

		if err != nil || entry.detached {
			delete(g.entries, executionID)
		}

		close(entry.done)
		g.mu.Unlock()

		return err
	}
}

// trackExecution records a new execution and forgets the oldest completed ones
// when the tracking capacity is reached, so the memory used by executions that
// already published their result stays bounded.
func (g *executionGuard) trackExecution(executionID string, entry *executionEntry) {
	g.entries[executionID] = entry

	if _, alreadyQueued := g.queued[executionID]; alreadyQueued {
		// The execution was tracked before (a retry of a failed attempt): it is
		// already part of the eviction order.
		return
	}

	if len(g.ordered) >= g.max {
		oldest := g.ordered[0]
		g.ordered = g.ordered[1:]
		delete(g.queued, oldest)

		if tracked, found := g.entries[oldest]; found {
			select {
			case <-tracked.done:
				delete(g.entries, oldest)
			default:
				// Still in flight: it stops being tracked once its execution
				// finishes, so the tracking state does not grow while it runs.
				tracked.detached = true
			}
		}
	}

	g.queued[executionID] = struct{}{}
	g.ordered = append(g.ordered, executionID)
}
