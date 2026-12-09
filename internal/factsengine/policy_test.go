// SPDX-FileCopyrightText: SUSE LLC
// SPDX-License-Identifier: GPL-3.0-or-later

package factsengine_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"github.com/trento-project/agent/v3/internal/factsengine"
	"github.com/trento-project/agent/v3/internal/factsengine/gatherers"
	gathererMocks "github.com/trento-project/agent/v3/internal/factsengine/gatherers/mocks"
	"github.com/trento-project/agent/v3/internal/messaging/mocks"
	"github.com/trento-project/agent/v3/pkg/factsengine/entities"
	"github.com/trento-project/contracts/go/pkg/events"
	"google.golang.org/protobuf/types/known/structpb"
)

type PolicyTestSuite struct {
	suite.Suite

	mockAdapter  mocks.MockAdapter
	executionID  string
	agentID      string
	groupID      string
	mockGatherer gathererMocks.MockFactGatherer
	testRegistry *gatherers.Registry
}

func TestPolicyTestSuite(t *testing.T) {
	suite.Run(t, new(PolicyTestSuite))
}

func (suite *PolicyTestSuite) SetupTest() {
	suite.executionID = uuid.New().String()
	suite.agentID = uuid.New().String()
	suite.groupID = uuid.New().String()
	suite.mockAdapter = mocks.MockAdapter{}
	suite.mockGatherer = gathererMocks.MockFactGatherer{}
	suite.testRegistry = gatherers.NewRegistry(gatherers.FactGatherersTree{
		"test": map[string]gatherers.FactGatherer{
			"v1": &suite.mockGatherer,
		},
	})
}

func (suite *PolicyTestSuite) TestPolicyHandleEventWrongMessage() {
	err := factsengine.HandleEvent(
		context.Background(),
		[]byte(""),
		suite.agentID,
		&suite.mockAdapter,
		*suite.testRegistry,
	)
	suite.Require().ErrorContains(err, "Error getting event type")
}

func (suite *PolicyTestSuite) TestPolicyHandleEventInvalidEvent() {
	event, err := events.ToEvent(
		&events.FactsGathered{},
		events.WithSource(""),
		events.WithID(""),
	)
	suite.Require().NoError(err)

	err = factsengine.HandleEvent(
		context.Background(),
		event,
		suite.agentID,
		&suite.mockAdapter,
		*suite.testRegistry,
	)
	suite.Require().EqualError(err, "Invalid event type: Trento.Checks.V1.FactsGathered")
}

func (suite *PolicyTestSuite) TestPolicyHandleEventDiscardAgent() {
	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: "other-agent",
			},
			{
				AgentId: "some-other-agent",
			},
		},
	}
	event, err := events.ToEvent(
		factsGatheringRequestsEvent,
		events.WithSource(""),
		events.WithID(""),
	)
	suite.Require().NoError(err)

	err = factsengine.HandleEvent(
		context.Background(),
		event,
		suite.agentID,
		&suite.mockAdapter,
		*suite.testRegistry,
	)
	suite.Require().NoError(err)
	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 0)
	suite.mockGatherer.AssertNotCalled(suite.T(), "Gather", mock.Anything, mock.Anything)
}

func (suite *PolicyTestSuite) TestPolicyHandleEvent() {
	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
			},
			{
				AgentId: "some-other-agent",
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	suite.mockAdapter.On(
		"Publish",
		"executions",
		events.ContentType(),
		mock.Anything,
	).Return(nil)

	err = factsengine.HandleEvent(
		context.Background(),
		event,
		suite.agentID,
		&suite.mockAdapter,
		*suite.testRegistry,
	)
	suite.Require().NoError(err)
	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 1)
}

func (suite *PolicyTestSuite) TestPolicyPublishFacts() {
	ctx := context.Background()
	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		ExecutionId: suite.executionID,
		GroupId:     suite.groupID,
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
				FactRequests: []*events.FactRequest{
					{
						Gatherer: "test",
					},
				},
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	suite.mockAdapter.On(
		"Publish",
		"executions",
		events.ContentType(),
		mock.MatchedBy(func(body []byte) bool {
			var facts events.FactsGathered

			err := events.FromEvent(body, &facts)
			if err != nil {
				panic(err)
			}

			expectedFacts := events.FactsGathered{
				AgentId:     suite.agentID,
				ExecutionId: suite.executionID,
				GroupId:     suite.groupID,
				FactsGathered: []*events.Fact{
					{
						Name: "dummy1",
						FactValue: &events.Fact_Value{
							Value: &structpb.Value{
								Kind: &structpb.Value_StringValue{
									StringValue: "result1",
								},
							},
						},
						CheckId: "check1",
					},
					{
						Name: "dummy2",
						FactValue: &events.Fact_Value{
							Value: &structpb.Value{
								Kind: &structpb.Value_StringValue{
									StringValue: "result2",
								},
							},
						},
						CheckId: "check1",
					},
				},
			}

			suite.Equal(expectedFacts.GetAgentId(), facts.GetAgentId())
			suite.Equal(expectedFacts.GetExecutionId(), facts.GetExecutionId())
			suite.Equal(expectedFacts.GetGroupId(), facts.GetGroupId())
			suite.Equal(expectedFacts.GetFactsGathered(), facts.GetFactsGathered())

			return true
		})).Return(nil)

	suite.mockGatherer.
		On(
			"Gather",
			mock.Anything,
			mock.Anything).
		Return(
			[]entities.Fact{
				{
					Name:    "dummy1",
					Value:   &entities.FactValueString{Value: "result1"},
					CheckID: "check1",
				},
				{
					Name:    "dummy2",
					Value:   &entities.FactValueString{Value: "result2"},
					CheckID: "check1",
				},
			},
			nil,
		)

	err = factsengine.HandleEvent(
		ctx,
		event,
		suite.agentID,
		&suite.mockAdapter,
		*suite.testRegistry,
	)

	suite.Require().NoError(err)
}

func (suite *PolicyTestSuite) TestPolicyDuplicateExecutionPublishesOnce() {
	executionID := uuid.New().String()

	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		ExecutionId: executionID,
		GroupId:     suite.groupID,
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
				FactRequests: []*events.FactRequest{
					{
						Gatherer: "test",
					},
				},
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	suite.mockAdapter.On(
		"Publish",
		"executions",
		events.ContentType(),
		mock.Anything,
	).Return(nil)

	suite.mockGatherer.
		On("Gather", mock.Anything, mock.Anything).
		Return([]entities.Fact{}, nil)

	// The same execution delivered twice (for example a redelivery) must only
	// produce a single result event.
	for i := 0; i < 3; i++ {
		err = factsengine.HandleEvent(
			context.Background(),
			event,
			suite.agentID,
			&suite.mockAdapter,
			*suite.testRegistry,
		)
		suite.Require().NoError(err)
	}

	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 1)
}

func (suite *PolicyTestSuite) TestPolicyCanceledContextDoesNotPublish() {
	executionID := uuid.New().String()

	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		ExecutionId: executionID,
		GroupId:     suite.groupID,
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
				FactRequests: []*events.FactRequest{
					{
						Gatherer: "test",
					},
				},
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	// A local gatherer and registry are used because the gathering outlives the
	// assertions of this test (the gatherer is unblocked by the cancellation).
	gatherer := &gathererMocks.MockFactGatherer{}
	gatherer.
		On("Gather", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context) //nolint:forcetypeassert
			<-ctx.Done()
		}).
		Return(nil, context.Canceled)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"test": map[string]gatherers.FactGatherer{
			"v1": gatherer,
		},
	})

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- factsengine.HandleEvent(
			ctx,
			event,
			suite.agentID,
			&suite.mockAdapter,
			*registry,
		)
	}()

	// The gatherer is running; cancel the execution and make sure it stops
	// shortly after without publishing any result.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		suite.Require().NoError(err)
	case <-time.After(2 * time.Second):
		suite.Fail("the canceled gathering did not stop in time")
	}

	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 0)
}

func (suite *PolicyTestSuite) TestPolicyPublishesGathererNotFoundAsErrorFact() {
	executionID := uuid.New().String()

	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		ExecutionId: executionID,
		GroupId:     suite.groupID,
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
				FactRequests: []*events.FactRequest{
					{
						Gatherer: "unknown",
						Name:     "unknownFact",
						CheckId:  "check1",
					},
				},
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	suite.mockAdapter.On(
		"Publish",
		"executions",
		events.ContentType(),
		mock.MatchedBy(func(body []byte) bool {
			var facts events.FactsGathered

			err := events.FromEvent(body, &facts)
			if err != nil {
				panic(err)
			}

			suite.Require().Len(facts.GetFactsGathered(), 1)
			suite.Equal("unknownFact", facts.GetFactsGathered()[0].GetName())

			errorValue, ok := facts.GetFactsGathered()[0].GetFactValue().(*events.Fact_ErrorValue)
			suite.Require().True(ok)
			suite.Equal(factsengine.GathererNotFoundError.Type, errorValue.ErrorValue.GetType())

			return true
		})).Return(nil)

	err = factsengine.HandleEvent(
		context.Background(),
		event,
		suite.agentID,
		&suite.mockAdapter,
		*registry,
	)

	suite.Require().NoError(err)
	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 1)
}

func (suite *PolicyTestSuite) TestPolicyPublishesWhenGatheringBudgetExpires() {
	previousGathererTimeout := factsengine.MaxGathererExecutionDuration
	previousGatheringBudget := factsengine.MaxGatheringDuration

	defer func() {
		factsengine.MaxGathererExecutionDuration = previousGathererTimeout
		factsengine.MaxGatheringDuration = previousGatheringBudget
	}()

	factsengine.MaxGathererExecutionDuration = 5 * time.Second
	factsengine.MaxGatheringDuration = 300 * time.Millisecond

	executionID := uuid.New().String()

	factsGatheringRequestsEvent := &events.FactsGatheringRequested{
		ExecutionId: executionID,
		GroupId:     suite.groupID,
		Targets: []*events.FactsGatheringRequestedTarget{
			{
				AgentId: suite.agentID,
				FactRequests: []*events.FactRequest{
					{
						Gatherer: "test",
						Name:     "slowFact",
						CheckId:  "check1",
					},
				},
			},
		},
	}
	event, err := events.ToEvent(factsGatheringRequestsEvent, events.WithSource(""),
		events.WithID(""))
	suite.Require().NoError(err)

	// A local gatherer and registry are used because the gatherer outlives the
	// gathering budget.
	gatherer := &gathererMocks.MockFactGatherer{}
	gatherer.
		On("Gather", mock.Anything, mock.Anything).
		Run(func(_ mock.Arguments) {
			time.Sleep(time.Second)
		}).
		Return([]entities.Fact{
			{
				Name:    "slowFact",
				Value:   &entities.FactValueString{Value: "value"},
				CheckID: "check1",
			},
		}, nil)

	registry := gatherers.NewRegistry(gatherers.FactGatherersTree{
		"test": map[string]gatherers.FactGatherer{
			"v1": gatherer,
		},
	})

	suite.mockAdapter.On(
		"Publish",
		"executions",
		events.ContentType(),
		mock.MatchedBy(func(body []byte) bool {
			var facts events.FactsGathered

			err := events.FromEvent(body, &facts)
			if err != nil {
				panic(err)
			}

			suite.Equal(executionID, facts.GetExecutionId())
			suite.Equal(suite.groupID, facts.GetGroupId())
			suite.Require().Len(facts.GetFactsGathered(), 1)

			errorValue, ok := facts.GetFactsGathered()[0].GetFactValue().(*events.Fact_ErrorValue)
			suite.Require().True(ok)
			suite.Equal(factsengine.GatheringTimeoutError.Type, errorValue.ErrorValue.GetType())

			return true
		})).Return(nil)

	err = factsengine.HandleEvent(
		context.Background(),
		event,
		suite.agentID,
		&suite.mockAdapter,
		*registry,
	)

	suite.Require().NoError(err)
	suite.mockAdapter.AssertNumberOfCalls(suite.T(), "Publish", 1)
}
