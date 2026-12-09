// SPDX-FileCopyrightText: SUSE LLC
// SPDX-License-Identifier: GPL-3.0-or-later

package factsengine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/trento-project/agent/v3/internal/factsengine/factscache"
	"github.com/trento-project/agent/v3/internal/factsengine/gatherers"
	"github.com/trento-project/agent/v3/pkg/factsengine/entities"
)

//nolint:gochecknoglobals
var (
	// MaxGathererExecutionDuration is the maximum amount of time a single gatherer
	// is allowed to execute. When it is exceeded, the requests of that gatherer
	// are answered with error facts and the rest of the gathering continues.
	//
	MaxGathererExecutionDuration = 8 * time.Second

	// MaxGatheringDuration is the maximum amount of time a whole gathering
	// execution is allowed to take, counted from the moment the request is
	// received. When it is exceeded, the requests that are still pending are
	// answered with error facts and the results gathered so far are returned.
	//
	MaxGatheringDuration = 20 * time.Second

	GathererNotFoundError = entities.FactGatheringError{
		Type:    "gatherer-not-found",
		Message: "the requested fact gatherer is not available",
	}

	GathererTimeoutError = entities.FactGatheringError{
		Type:    "gatherer-timeout",
		Message: "the fact gatherer did not finish executing in time",
	}

	GatheringTimeoutError = entities.FactGatheringError{
		Type:    "gathering-timeout",
		Message: "the facts gathering did not finish in time",
	}

	GatheringCanceledError = entities.FactGatheringError{
		Type:    "gathering-canceled",
		Message: "the facts gathering was canceled",
	}

	GatheringFailureError = entities.FactGatheringError{
		Type:    "gathering-error",
		Message: "error gathering facts",
	}

	FactNotGatheredError = entities.FactGatheringError{
		Type:    "fact-not-gathered",
		Message: "the gatherer did not return a fact for the request",
	}
)

type gathererOutcome struct {
	gathererType string
	facts        []entities.Fact
}

type gathererResult struct {
	facts []entities.Fact
	err   error
}

func gatherFacts(
	ctx context.Context,
	executionID,
	agentID string,
	groupID string,
	agentFacts *entities.FactsGatheringRequestedTarget,
	registry gatherers.Registry,
) (entities.FactsGathered, error) {
	factsResults := entities.FactsGathered{
		ExecutionID:   executionID,
		AgentID:       agentID,
		FactsGathered: nil,
		GroupID:       groupID,
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		slog.Info("Facts gathering canceled before starting",
			"executionID", executionID, "groupID", groupID)

		return factsResults, ctx.Err()
	}

	groupedFactsRequest := groupFactsRequestByGatherer(agentFacts)
	if len(groupedFactsRequest.FactRequests) == 0 {
		slog.Info("No facts requested", "executionID", executionID, "groupID", groupID)

		return factsResults, nil
	}

	gathererTypes := orderedGathererTypes(agentFacts)
	cache := factscache.NewFactsCache()

	// gatheringCtx is canceled as soon as the gathering is over (either because
	// it completed or was canceled/extinguished) so that gatherer executions get
	// a chance to release their resources.
	gatheringCtx, cancelGathering := context.WithCancel(ctx)
	defer cancelGathering()

	// The channel is buffered with one slot per gatherer so that the gatherer
	// goroutines never block on sending their outcome, even if gatherFacts
	// returns earlier because of the overall budget or a cancellation.
	outcomes := make(chan gathererOutcome, len(gathererTypes))

	slog.Info("Starting facts gathering process", "executionID", executionID, "groupID", groupID)

	for _, gathererType := range gathererTypes {
		requests := groupedFactsRequest.FactRequests[gathererType]

		go func(gathererType string, requests []entities.FactRequest) {
			outcomes <- gathererOutcome{
				gathererType: gathererType,
				facts: gatherGathererFacts(
					gatheringCtx,
					gathererType,
					requests,
					registry,
					cache,
				),
			}
		}(gathererType, requests)
	}

	timer := time.NewTimer(MaxGatheringDuration)
	defer timer.Stop()

	collected := make(map[string][]entities.Fact, len(gathererTypes))
	pending := len(gathererTypes)

collect:
	for pending > 0 {
		select {
		case outcome := <-outcomes:
			collected[outcome.gathererType] = outcome.facts
			pending--
		case <-timer.C:
			slog.Error("Facts gathering exceeded its time budget",
				"executionID", executionID, "groupID", groupID)

			finishPendingGathererFacts(
				collected, outcomes, gathererTypes, groupedFactsRequest, cancelGathering)

			break collect
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				// The caller budget expired. The gathering still has to answer
				// every request: keep what was gathered and report the pending
				// ones as timed out.
				slog.Error("Facts gathering deadline exceeded",
					"executionID", executionID, "groupID", groupID)

				finishPendingGathererFacts(
					collected, outcomes, gathererTypes, groupedFactsRequest, cancelGathering)

				break collect
			}

			// The gathering was canceled by its caller: stop and report it so no
			// result is published for this execution.
			slog.Info("Facts gathering canceled", "executionID", executionID, "groupID", groupID)

			return factsResults, ctx.Err()
		}
	}

	// A cancellation that happened while the gathering was finishing must still
	// be reported, so no result is published for it. An expired deadline is not
	// a cancellation: the gathering reports what it gathered.
	if errors.Is(ctx.Err(), context.Canceled) {
		slog.Info("Facts gathering canceled",
			"executionID", executionID, "groupID", groupID)

		return factsResults, ctx.Err()
	}

	// Assemble the results following the order the gatherers were requested in,
	// so that the gathered facts are stable across executions.
	for _, gathererType := range gathererTypes {
		factsResults.FactsGathered = append(factsResults.FactsGathered, collected[gathererType]...)
	}

	slog.Info("Requested facts gathered", "executionID", executionID, "groupID", groupID)

	return factsResults, nil
}

// finishPendingGathererFacts stops the still running gatherers and answers the
// request groups that had not produced an outcome when the gathering budget
// expired with a timeout error fact. The gatherers that already produced an
// outcome keep their facts, so the results gathered within the budget are
// preserved.
func finishPendingGathererFacts(
	collected map[string][]entities.Fact,
	outcomes <-chan gathererOutcome,
	gathererTypes []string,
	groupedFactsRequest entities.GroupedByGathererRequestedTarget,
	cancelGathering context.CancelFunc,
) {
	// Keep the outcomes that were already produced before the budget expired,
	// even if they had not been consumed from the channel yet.
	drainOutcomes(outcomes, collected)

	// Stop the still running gatherers only after collecting the finished ones.
	// Their late outcomes are ignored, which makes finishing the pending groups
	// deterministic.
	cancelGathering()

	fillPendingGathererFacts(collected, gathererTypes, groupedFactsRequest, &GatheringTimeoutError)
}

// drainOutcomes consumes the outcomes that are already available without
// blocking, so results produced before the gathering budget expired are not
// lost.
func drainOutcomes(outcomes <-chan gathererOutcome, collected map[string][]entities.Fact) {
	for {
		select {
		case outcome := <-outcomes:
			if _, found := collected[outcome.gathererType]; found {
				continue
			}

			collected[outcome.gathererType] = outcome.facts
		default:
			return
		}
	}
}

// gatherGathererFacts executes a single gatherer for the requested facts and
// returns the facts to report for them. Gatherer executions are bounded by
// MaxGathererExecutionDuration and can be interrupted through the passed context.
func gatherGathererFacts(
	ctx context.Context,
	gathererType string,
	requests []entities.FactRequest,
	registry gatherers.Registry,
	cache *factscache.FactsCache,
) []entities.Fact {
	gatherer, err := registry.GetGatherer(gathererType)
	if err != nil {
		slog.Error("Fact gatherer does not exist",
			"gathererType", gathererType, "error", err)

		gatheringError := GathererNotFoundError.Wrap(gathererType)

		return entities.NewFactsGatheredListWithError(requests, gatheringError)
	}

	// Check if the gatherer implements FactGathererWithCache to set cache
	if gathererWithCache, ok := gatherer.(gatherers.FactGathererWithCache); ok {
		gathererWithCache.SetCache(cache)
	}

	gatherCtx, cancelGather := context.WithTimeout(ctx, MaxGathererExecutionDuration)
	defer cancelGather()

	resultCh := make(chan gathererResult, 1)

	// The gatherer is executed in its own goroutine so that gatherers not
	// honoring the context can never block the gathering forever.
	go func() {
		facts, gatherErr := gatherer.Gather(gatherCtx, requests)
		resultCh <- gathererResult{facts: facts, err: gatherErr}
	}()

	select {
	case result := <-resultCh:
		return handleGathererResult(ctx, gathererType, requests, result)
	case <-gatherCtx.Done():
	}

	// Prefer an already available result over declaring the gatherer timed out.
	select {
	case result := <-resultCh:
		return handleGathererResult(ctx, gathererType, requests, result)
	default:
	}

	slog.Error("Fact gatherer stopped", "gathererType", gathererType, "error", gatherCtx.Err())

	return canceledGathererFacts(ctx, requests)
}

func handleGathererResult(
	ctx context.Context,
	gathererType string,
	requests []entities.FactRequest,
	result gathererResult,
) []entities.Fact {
	if ctx.Err() != nil {
		// The parent gathering is already over; the gathered facts are not relevant
		// anymore, but the requests still need a consistent answer.
		return canceledGathererFacts(ctx, requests)
	}

	switch {
	case errors.Is(result.err, context.Canceled):
		slog.Error("Fact gatherer execution canceled", "gathererType", gathererType)

		return entities.NewFactsGatheredListWithError(requests, &GatheringCanceledError)
	case errors.Is(result.err, context.DeadlineExceeded):
		slog.Error("Fact gatherer timed out", "gathererType", gathererType)

		return entities.NewFactsGatheredListWithError(requests, &GathererTimeoutError)
	}

	slog.Info("Gatherer facts gathered", "gathererType", gathererType)

	return normalizeGathererFacts(requests, result.facts, result.err)
}

// canceledGathererFacts returns the error facts corresponding to the reason why
// the gathering context is done.
func canceledGathererFacts(
	ctx context.Context,
	requests []entities.FactRequest,
) []entities.Fact {
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return entities.NewFactsGatheredListWithError(requests, &GatheringCanceledError)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return entities.NewFactsGatheredListWithError(requests, &GatheringTimeoutError)
	default:
		// The parent gathering is still alive, so the per-gatherer deadline expired.
		return entities.NewFactsGatheredListWithError(requests, &GathererTimeoutError)
	}
}

// normalizeGathererFacts turns the outcome of a gatherer execution into the
// facts to report for its requests.
//
// The facts returned by the gatherer are reported as they are: gatherers
// answer requests either with the gathered value or with an error fact, and both
// are valid outcomes. The requests the gatherer did not answer are reported with
// an error fact (the gather error when the whole gatherer failed, or a missing
// fact error otherwise), so a single failing request never makes the results of
// the rest of the group disappear.
func normalizeGathererFacts(
	requests []entities.FactRequest,
	gathered []entities.Fact,
	gatherErr error,
) []entities.Fact {
	var groupError *entities.FactGatheringError

	if gatherErr != nil {
		if !errors.As(gatherErr, &groupError) {
			groupError = GatheringFailureError.Wrap(gatherErr.Error())
		}
	}

	facts := make([]entities.Fact, 0, len(requests)+len(gathered))
	answered := make([]bool, 0, len(gathered))

	for _, fact := range gathered {
		// Facts without any content do not represent a gathering result.
		if isFactEmpty(fact) {
			continue
		}

		facts = append(facts, fact)
		answered = append(answered, false)
	}

	for _, request := range requests {
		index := claimGatheredFact(facts, answered, request.Name, request.CheckID)

		if index >= 0 {
			continue
		}

		factError := groupError
		if factError == nil {
			slog.Error("Gatherer did not gather the requested fact",
				"gatherer", request.Gatherer, "fact", request.Name)

			factError = &FactNotGatheredError
		}

		facts = append(facts, entities.NewFactGatheredWithError(request, factError))
		answered = append(answered, true)
	}

	return facts
}

func isFactEmpty(fact entities.Fact) bool {
	return fact.Name == "" && fact.CheckID == "" && fact.Value == nil && fact.Error == nil
}

// claimGatheredFact returns the index of an unclaimed fact gathered for the
// given request, preferring the one matching both name and check ID.
func claimGatheredFact(
	facts []entities.Fact,
	answered []bool,
	name, checkID string,
) int {
	nameFallback := -1

	for index, fact := range facts {
		if answered[index] || fact.Name != name {
			continue
		}

		if fact.CheckID == checkID {
			answered[index] = true

			return index
		}

		if nameFallback == -1 {
			nameFallback = index
		}
	}

	if nameFallback >= 0 {
		answered[nameFallback] = true
	}

	return nameFallback
}

// fillPendingGathererFacts answers the requests of the gatherers that did not
// produce an outcome with the given error fact.
func fillPendingGathererFacts(
	collected map[string][]entities.Fact,
	gathererTypes []string,
	groupedFactsRequest entities.GroupedByGathererRequestedTarget,
	gatheringError *entities.FactGatheringError,
) {
	for _, gathererType := range gathererTypes {
		if _, found := collected[gathererType]; found {
			continue
		}

		collected[gathererType] = entities.NewFactsGatheredListWithError(
			groupedFactsRequest.FactRequests[gathererType],
			gatheringError,
		)
	}
}

// orderedGathererTypes returns the gatherer types in the order they appear in
// the requested facts, so results can be assembled deterministically.
func orderedGathererTypes(
	factsRequest *entities.FactsGatheringRequestedTarget,
) []string {
	gathererTypes := make([]string, 0, len(factsRequest.FactRequests))
	seen := make(map[string]struct{}, len(factsRequest.FactRequests))

	for _, factRequest := range factsRequest.FactRequests {
		if _, found := seen[factRequest.Gatherer]; found {
			continue
		}

		seen[factRequest.Gatherer] = struct{}{}
		gathererTypes = append(gathererTypes, factRequest.Gatherer)
	}

	return gathererTypes
}

// Group the received facts by gatherer type, so they are executed in the same moment with the same source of truth.
func groupFactsRequestByGatherer(
	factsRequest *entities.FactsGatheringRequestedTarget,
) entities.GroupedByGathererRequestedTarget {
	groupedFactsRequest := entities.GroupedByGathererRequestedTarget{
		FactRequests: make(map[string][]entities.FactRequest),
	}

	for _, factRequest := range factsRequest.FactRequests {
		groupedFactsRequest.FactRequests[factRequest.Gatherer] = append(
			groupedFactsRequest.FactRequests[factRequest.Gatherer], factRequest)
	}

	return groupedFactsRequest
}
