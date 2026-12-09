// SPDX-FileCopyrightText: SUSE LLC
// SPDX-License-Identifier: GPL-3.0-or-later

package factsengine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"github.com/trento-project/agent/v3/internal/factsengine/gatherers"
	"github.com/trento-project/agent/v3/internal/factsengine/gatherers/mocks"
	"github.com/trento-project/agent/v3/pkg/factsengine/entities"
)

type GatheringTestSuite struct {
	suite.Suite

	executionID string
	agentID     string
	groupID     string

	previousGathererTimeout time.Duration
	previousGatheringBudget time.Duration
}

func TestGatheringTestSuite(t *testing.T) {
	suite.Run(t, new(GatheringTestSuite))
}

func (suite *GatheringTestSuite) SetupSuite() {
	suite.executionID = uuid.New().String()
	suite.agentID = uuid.New().String()
	suite.groupID = uuid.New().String()
}

func (suite *GatheringTestSuite) SetupTest() {
	suite.previousGathererTimeout = MaxGathererExecutionDuration
	suite.previousGatheringBudget = MaxGatheringDuration
}

func (suite *GatheringTestSuite) TearDownTest() {
	MaxGathererExecutionDuration = suite.previousGathererTimeout
	MaxGatheringDuration = suite.previousGatheringBudget
}

func (suite *GatheringTestSuite) TestGatheringGatherFacts() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
			{
				Name:     "dummy2",
				Gatherer: "dummyGatherer2",
				Argument: "dummy2",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "dummy1",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil).Times(1)

	dummyGathererTwo := &mocks.MockFactGatherer{}
	dummyGathererTwo.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "dummy2",
				Value:   &entities.FactValueInt{Value: 2},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
		"dummyGatherer2": map[string]gatherers.FactGatherer{
			"v1": dummyGathererTwo,
		},
	})

	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	expectedFacts := []entities.Fact{
		{
			Name:    "dummy1",
			Value:   &entities.FactValueInt{Value: 1},
			CheckID: "check1",
		},
		{
			Name:    "dummy2",
			Value:   &entities.FactValueInt{Value: 2},
			CheckID: "check1",
		},
	}

	suite.Require().NoError(err)
	suite.Equal(suite.executionID, factResults.ExecutionID)
	suite.Equal(suite.agentID, factResults.AgentID)
	suite.Equal(suite.groupID, factResults.GroupID)
	suite.ElementsMatch(expectedFacts, factResults.FactsGathered)
}

func (suite *GatheringTestSuite) TestGatherFactsGathererNotFound() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
			{
				Name:     "other",
				Gatherer: "otherGatherer",
				Argument: "other",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "dummy1",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
	})

	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	expectedFacts := []entities.Fact{
		{
			Name:    "dummy1",
			Value:   &entities.FactValueInt{Value: 1},
			CheckID: "check1",
		},
		{
			Name:    "other",
			Value:   nil,
			CheckID: "check1",
			Error: &entities.FactGatheringError{
				Message: GathererNotFoundError.Wrap("otherGatherer").Message,
				Type:    GathererNotFoundError.Type,
			},
		},
	}

	suite.Require().NoError(err)
	suite.Equal(suite.executionID, factResults.ExecutionID)
	suite.Equal(suite.agentID, factResults.AgentID)
	suite.Equal(suite.groupID, factResults.GroupID)
	suite.ElementsMatch(expectedFacts, factResults.FactsGathered)
}

func (suite *GatheringTestSuite) TestGatherFactsErrorGathering() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
			{
				Name:     "error",
				Gatherer: "errorGatherer",
				Argument: "error",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "dummy1",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil).Times(1)

	errorGatherer := &mocks.MockFactGatherer{}
	errorGatherer.On("Gather", mock.Anything, mock.Anything).
		Return(nil, &entities.FactGatheringError{Type: "dummy-type", Message: "some error"}).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
		"errorGatherer": map[string]gatherers.FactGatherer{
			"v1": errorGatherer,
		},
	})

	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	expectedFacts := []entities.Fact{
		{
			Name:    "dummy1",
			Value:   &entities.FactValueInt{Value: 1},
			CheckID: "check1",
			Error:   nil,
		},
		{
			Name:    "error",
			Value:   nil,
			CheckID: "check1",
			Error: &entities.FactGatheringError{
				Type:    "dummy-type",
				Message: "some error",
			},
		},
	}

	suite.Require().NoError(err)
	suite.Equal(suite.executionID, factResults.ExecutionID)
	suite.Equal(suite.agentID, factResults.AgentID)
	suite.Equal(suite.groupID, factResults.GroupID)
	suite.ElementsMatch(expectedFacts, factResults.FactsGathered)
}

func (suite *GatheringTestSuite) TestGatherFactsKeepsSucceedingRequestsOfAFailingGatherer() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "good",
				Gatherer: "perFactGatherer",
				Argument: "good",
				CheckID:  "check1",
			},
			{
				Name:     "bad",
				Gatherer: "perFactGatherer",
				Argument: "bad",
				CheckID:  "check1",
			},
		},
	}

	perFactGatherer := &mocks.MockFactGatherer{}
	perFactGatherer.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "good",
				Value:   &entities.FactValueString{Value: "value"},
				CheckID: "check1",
			},
			{
				Name:  "bad",
				Value: nil,
				Error: &entities.FactGatheringError{
					Type:    "bad-fact",
					Message: "could not gather the fact",
				},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"perFactGatherer": map[string]gatherers.FactGatherer{
			"v1": perFactGatherer,
		},
	})

	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	expectedFacts := []entities.Fact{
		{
			Name:    "good",
			Value:   &entities.FactValueString{Value: "value"},
			CheckID: "check1",
		},
		{
			Name:    "bad",
			Value:   nil,
			CheckID: "check1",
			Error:   &entities.FactGatheringError{Type: "bad-fact", Message: "could not gather the fact"},
		},
	}

	suite.Require().NoError(err)
	suite.ElementsMatch(expectedFacts, factResults.FactsGathered)
}

func (suite *GatheringTestSuite) TestGatherFactsFillsMissingFactsWithError() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "partialGatherer",
				Argument: "dummy1",
				CheckID:  "check1",
			},
			{
				Name:     "dummy2",
				Gatherer: "partialGatherer",
				Argument: "dummy2",
				CheckID:  "check1",
			},
		},
	}

	partialGatherer := &mocks.MockFactGatherer{}
	partialGatherer.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "dummy1",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"partialGatherer": map[string]gatherers.FactGatherer{
			"v1": partialGatherer,
		},
	})

	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	suite.Require().NoError(err)
	suite.Require().Len(factResults.FactsGathered, 2)
	suite.ElementsMatch(
		[]string{"dummy1", "dummy2"},
		[]string{factResults.FactsGathered[0].Name, factResults.FactsGathered[1].Name},
	)

	for _, fact := range factResults.FactsGathered {
		if fact.Name == "dummy2" {
			suite.Require().NotNil(fact.Error)
			suite.Equal(FactNotGatheredError.Type, fact.Error.Type)
		}
	}
}

func (suite *GatheringTestSuite) TestGatherFactsGathererTimeout() {
	MaxGathererExecutionDuration = 100 * time.Millisecond
	MaxGatheringDuration = 5 * time.Second

	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "slow",
				Gatherer: "slowGatherer",
				Argument: "slow",
				CheckID:  "check1",
			},
			{
				Name:     "fast",
				Gatherer: "fastGatherer",
				Argument: "fast",
				CheckID:  "check1",
			},
		},
	}

	// This gatherer does not honor the context on purpose.
	slowGatherer := &mocks.MockFactGatherer{}
	slowGatherer.On("Gather", mock.Anything, mock.Anything).
		Run(func(_ mock.Arguments) {
			time.Sleep(600 * time.Millisecond)
		}).
		Return([]entities.Fact{
			{
				Name:    "slow",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil)

	fastGatherer := &mocks.MockFactGatherer{}
	fastGatherer.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "fast",
				Value:   &entities.FactValueInt{Value: 2},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"slowGatherer": map[string]gatherers.FactGatherer{
			"v1": slowGatherer,
		},
		"fastGatherer": map[string]gatherers.FactGatherer{
			"v1": fastGatherer,
		},
	})

	start := time.Now()
	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)
	elapsed := time.Since(start)

	suite.Require().NoError(err)
	suite.Require().Len(factResults.FactsGathered, 2)

	byName := map[string]entities.Fact{}
	for _, fact := range factResults.FactsGathered {
		byName[fact.Name] = fact
	}

	// The fast gatherer still reports its fact.
	suite.Require().NotNil(byName["fast"].Value)

	// The slow gatherer is answered with a timeout error fact.
	suite.Require().NotNil(byName["slow"].Error)
	suite.Equal(GathererTimeoutError.Type, byName["slow"].Error.Type)

	// The gathering does not wait for the slow gatherer.
	suite.Less(elapsed, time.Second)
}

func (suite *GatheringTestSuite) TestGatherFactsGatheringBudget() {
	MaxGathererExecutionDuration = 5 * time.Second
	MaxGatheringDuration = 300 * time.Millisecond

	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "slow",
				Gatherer: "slowGatherer",
				Argument: "slow",
				CheckID:  "check1",
			},
			{
				Name:     "fast",
				Gatherer: "fastGatherer",
				Argument: "fast",
				CheckID:  "check1",
			},
		},
	}

	slowGathererCtx := make(chan context.Context, 1)

	slowGatherer := &mocks.MockFactGatherer{}
	slowGatherer.On("Gather", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context) //nolint:forcetypeassert
			slowGathererCtx <- ctx

			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}).
		Return(nil, context.Canceled)

	fastGatherer := &mocks.MockFactGatherer{}
	fastGatherer.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "fast",
				Value:   &entities.FactValueInt{Value: 2},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"slowGatherer": map[string]gatherers.FactGatherer{
			"v1": slowGatherer,
		},
		"fastGatherer": map[string]gatherers.FactGatherer{
			"v1": fastGatherer,
		},
	})

	start := time.Now()
	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)
	elapsed := time.Since(start)

	suite.Require().NoError(err)
	suite.Require().Len(factResults.FactsGathered, 2)

	byName := map[string]entities.Fact{}
	for _, fact := range factResults.FactsGathered {
		byName[fact.Name] = fact
	}

	suite.Require().NotNil(byName["fast"].Value)
	suite.Require().NotNil(byName["slow"].Error)
	suite.Equal(GatheringTimeoutError.Type, byName["slow"].Error.Type)

	suite.Less(elapsed, time.Second)
}

func (suite *GatheringTestSuite) TestGatherFactsCanceledByCaller() {
	MaxGathererExecutionDuration = 5 * time.Second
	MaxGatheringDuration = 5 * time.Second

	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.On("Gather", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context) //nolint:forcetypeassert
			<-ctx.Done()
		}).
		Return(nil, context.Canceled)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
	})

	start := time.Now()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, err := gatherFacts(ctx, suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)
	elapsed := time.Since(start)

	suite.Require().Error(err)
	suite.ErrorIs(err, context.Canceled)
	suite.Less(elapsed, 2*time.Second)
}

func (suite *GatheringTestSuite) TestGatherFactsDeadlineKeepsGatheredFacts() {
	MaxGathererExecutionDuration = 5 * time.Second
	MaxGatheringDuration = 5 * time.Second

	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "slow",
				Gatherer: "slowGatherer",
				Argument: "slow",
				CheckID:  "check1",
			},
			{
				Name:     "fast",
				Gatherer: "fastGatherer",
				Argument: "fast",
				CheckID:  "check1",
			},
		},
	}

	slowGatherer := &mocks.MockFactGatherer{}
	slowGatherer.On("Gather", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context) //nolint:forcetypeassert

			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}).
		Return(nil, context.Canceled)

	fastGatherer := &mocks.MockFactGatherer{}
	fastGatherer.On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{
			{
				Name:    "fast",
				Value:   &entities.FactValueInt{Value: 2},
				CheckID: "check1",
			},
		}, nil).Times(1)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"slowGatherer": map[string]gatherers.FactGatherer{
			"v1": slowGatherer,
		},
		"fastGatherer": map[string]gatherers.FactGatherer{
			"v1": fastGatherer,
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	factResults, err := gatherFacts(ctx, suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	suite.Require().NoError(err)
	suite.Require().Len(factResults.FactsGathered, 2)

	byName := map[string]entities.Fact{}
	for _, fact := range factResults.FactsGathered {
		byName[fact.Name] = fact
	}

	// The gathered facts are preserved and the pending request is reported as
	// timed out.
	suite.Require().NotNil(byName["fast"].Value)
	suite.Require().NotNil(byName["slow"].Error)
	suite.Equal(GatheringTimeoutError.Type, byName["slow"].Error.Type)
}

func (suite *GatheringTestSuite) TestGatherFactsConvergesUnderLoad() {
	// Reproduces the load scenario: 30 gatherers in parallel, 3 of them blocked
	// for longer than the gatherer budget.
	MaxGathererExecutionDuration = 200 * time.Millisecond
	MaxGatheringDuration = 20 * time.Second

	const (
		gatherersCount = 30
		blockedCount   = 3
	)

	factsRequest := entities.FactsGatheringRequestedTarget{AgentID: suite.agentID}
	registryTree := gatherers.FactGatherersTree{}

	for i := 0; i < gatherersCount; i++ {
		gathererName := fmt.Sprintf("gatherer-%d", i)
		factsRequest.FactRequests = append(factsRequest.FactRequests, entities.FactRequest{
			Name:     fmt.Sprintf("fact-%d", i),
			Gatherer: gathererName,
			Argument: "argument",
			CheckID:  "check1",
		})

		gathererMock := &mocks.MockFactGatherer{}

		if i < blockedCount {
			gathererMock.On("Gather", mock.Anything, mock.Anything).
				Run(func(_ mock.Arguments) {
					time.Sleep(2 * time.Second)
				}).
				Return(nil, nil)

			registryTree[gathererName] = map[string]gatherers.FactGatherer{"v1": gathererMock}

			continue
		}

		gathererMock.On("Gather", mock.Anything, mock.Anything).
			Return([]entities.Fact{
				{
					Name:    fmt.Sprintf("fact-%d", i),
					Value:   &entities.FactValueInt{Value: i},
					CheckID: "check1",
				},
			}, nil).Times(1)

		registryTree[gathererName] = map[string]gatherers.FactGatherer{"v1": gathererMock}
	}

	registry := gatherers.NewRegistry(registryTree)

	start := time.Now()
	factResults, err := gatherFacts(
		context.Background(), suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)
	elapsed := time.Since(start)

	suite.Require().NoError(err)
	suite.Require().Len(factResults.FactsGathered, gatherersCount)

	errorFacts := 0

	for _, fact := range factResults.FactsGathered {
		if fact.Error != nil {
			errorFacts++
		}
	}

	suite.Equal(blockedCount, errorFacts)

	// The blocked gatherers must not delay the gathering beyond their budget,
	// plus a generous margin for the test environment.
	suite.Less(elapsed, 2*time.Second)
}

func (suite *GatheringTestSuite) TestParentContextIsNotCancelledWhenGatherFails() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.
		On("Gather", mock.Anything, mock.Anything).
		Return(nil, errors.New("Gatherer error"))

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
	})

	ctx := context.Background()

	_, _ = gatherFacts(ctx, suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	select {
	case <-ctx.Done():
		suite.Fail("Parent context should not be cancelled")
	default:
		suite.T().Log("Parent context is not cancelled")
	}
}

func (suite *GatheringTestSuite) TestGatherIsCancelledWhenParentContextIsCancelled() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		AgentID: suite.agentID,
		FactRequests: []entities.FactRequest{
			{
				Name:     "dummy1",
				Gatherer: "dummyGatherer1",
				Argument: "dummy1",
				CheckID:  "check1",
			},
		},
	}

	dummyGathererOne := &mocks.MockFactGatherer{}
	dummyGathererOne.
		On("Gather", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			innerCtx := args.Get(0).(context.Context) //nolint:forcetypeassert
			select {
			case <-innerCtx.Done():
				suite.T().Log("Gather receives context cancellation")
			case <-time.After(3 * time.Second):
				suite.Fail("Gather should receive context cancellation")
			}
		}).
		Return([]entities.Fact{
			{
				Name:    "dummy1",
				Value:   &entities.FactValueInt{Value: 1},
				CheckID: "check1",
			},
		}, nil)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"dummyGatherer1": map[string]gatherers.FactGatherer{
			"v1": dummyGathererOne,
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		cancel()
	}()

	_, err := gatherFacts(ctx, suite.executionID, suite.agentID, suite.groupID, &factsRequest, *registry)

	<-ctx.Done()

	suite.Require().Error(err)
	suite.Equal(context.Canceled, err)
}

func (suite *GatheringTestSuite) TestOrderedGathererTypes() {
	factsRequest := entities.FactsGatheringRequestedTarget{
		FactRequests: []entities.FactRequest{
			{Gatherer: "b"},
			{Gatherer: "a"},
			{Gatherer: "b"},
			{Gatherer: "c"},
		},
	}

	suite.Equal([]string{"b", "a", "c"}, orderedGathererTypes(&factsRequest))
}

func (suite *GatheringTestSuite) TestExecutionGuardRunsOnce() {
	guard := newExecutionGuard(8)

	var (
		calls int
		mu    sync.Mutex
	)

	execute := func() error {
		mu.Lock()
		calls++
		mu.Unlock()

		return nil
	}

	executionID := uuid.New().String()

	suite.Require().NoError(guard.Run(executionID, execute))
	suite.Require().NoError(guard.Run(executionID, execute))

	mu.Lock()
	defer mu.Unlock()

	suite.Equal(1, calls)
}

func (suite *GatheringTestSuite) TestExecutionGuardRetriesAfterFailure() {
	guard := newExecutionGuard(8)

	var (
		calls int
		mu    sync.Mutex
	)

	execute := func() error {
		mu.Lock()
		calls++
		mu.Unlock()

		return errors.New("publishing error")
	}

	executionID := uuid.New().String()

	suite.Require().Error(guard.Run(executionID, execute))
	suite.Require().Error(guard.Run(executionID, execute))

	mu.Lock()
	defer mu.Unlock()

	suite.Equal(2, calls)
}
