package agentpg

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/google/uuid"
	"github.com/youssefsiam38/agentpg/driver"
	"github.com/youssefsiam38/agentpg/tool"
)

// runWorker processes pending batch runs by claiming them, building messages,
// and submitting to Claude Batch API. Only claims runs with run_mode='batch'.
//
// Lifecycle rules enforced here:
//   - A run that is already terminal is never progressed: every state write
//     goes through a guarded transition that no-ops on cancelled/failed runs,
//     so an accepted cancellation can never be followed by a new assistant
//     message or a new batch submission.
//   - At most one batch is in flight per run at any time: the iteration row
//     carrying batch_id is persisted before the run leaves the submitting
//     state, and rescue re-attaches to that batch instead of creating another.
//   - The first-iteration user message is written idempotently so a process
//     restart or a rescue cannot duplicate it.
type runWorker[TTx any] struct {
	client    *Client[TTx]
	triggerCh chan struct{}
}

func newRunWorker[TTx any](c *Client[TTx]) *runWorker[TTx] {
	return &runWorker[TTx]{
		client:    c,
		triggerCh: make(chan struct{}, 1),
	}
}

func (w *runWorker[TTx]) trigger() {
	select {
	case w.triggerCh <- struct{}{}:
	default:
	}
}

func (w *runWorker[TTx]) run(ctx context.Context) {
	ticker := time.NewTicker(w.client.config.RunPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.triggerCh:
			w.processRuns(ctx)
		case <-ticker.C:
			w.processRuns(ctx)
		}
	}
}

func (w *runWorker[TTx]) processRuns(ctx context.Context) {
	store := w.client.driver.Store()

	// Claim pending batch runs only
	runs, err := store.ClaimRuns(ctx, w.client.instanceID, w.client.config.MaxConcurrentRuns, "batch")
	if err != nil {
		w.client.log().Error("failed to claim batch runs", "error", err)
		return
	}

	for _, run := range runs {
		if err := w.processRun(ctx, run); err != nil {
			w.client.log().Error("failed to process run",
				"run_id", run.ID,
				"error", err,
			)
			// Mark run as failed (guarded: never overwrites a terminal run).
			w.failRun(ctx, run.ID, "processing_error", err.Error())
		}
	}
}

// isRunTerminal returns whether the run has already reached a terminal state.
func (w *runWorker[TTx]) isRunTerminal(ctx context.Context, runID uuid.UUID) (bool, error) {
	run, err := w.client.driver.Store().GetRun(ctx, runID)
	if err != nil {
		return true, err
	}
	if run == nil {
		return true, fmt.Errorf("run %s not found", runID)
	}
	return RunState(run.State).IsTerminal(), nil
}

// requestAPICancel asks Anthropic to cancel a batch in the background. The
// batch poller also tolerates results from cancelled batches.
func (w *runWorker[TTx]) requestAPICancel(batchID string, runID uuid.UUID) {
	if batchID == "" {
		return
	}
	go func() {
		_, cancelErr := w.client.anthropic.Messages.Batches.Cancel(context.Background(), batchID)
		if cancelErr != nil {
			w.client.log().Warn("failed to cancel batch after run cancellation",
				"batch_id", batchID,
				"run_id", runID,
				"error", cancelErr,
			)
		}
	}()
}

func (w *runWorker[TTx]) processRun(ctx context.Context, run *driver.Run) error {
	store := w.client.driver.Store()
	log := w.client.log()

	// A run claimed from the queue must be non-terminal, but re-check in case
	// a cancellation landed between the claim query and this goroutine.
	if terminal, _ := w.isRunTerminal(ctx, run.ID); terminal {
		log.Info("run already terminal before processing, skipping", "run_id", run.ID)
		return nil
	}

	log.Info("processing run",
		"run_id", run.ID,
		"agent_id", run.AgentID,
		"iteration", run.CurrentIteration,
	)

	// Get agent definition from database
	agent, err := w.client.GetAgentByID(ctx, run.AgentID)
	if err != nil {
		return fmt.Errorf("agent not found: %w", err)
	}

	// Determine trigger type
	triggerType := TriggerTypeUserPrompt
	if run.CurrentIteration > 0 {
		triggerType = TriggerTypeToolResults
	}

	// For first iteration, create the user message with the prompt.
	// Idempotent: after a crash/restart the run may be reprocessed, and the
	// prompt must not be written twice.
	if run.CurrentIteration == 0 && run.Prompt != "" {
		existing, msgErr := store.GetMessagesByRun(ctx, run.ID)
		if msgErr != nil {
			return fmt.Errorf("failed to check existing messages: %w", msgErr)
		}
		hasUserMessage := false
		for _, m := range existing {
			if m.Role == string(MessageRoleUser) {
				hasUserMessage = true
				break
			}
		}
		if !hasUserMessage {
			if _, createErr := store.CreateMessage(ctx, driver.CreateMessageParams{
				SessionID: run.SessionID,
				RunID:     &run.ID,
				Role:      driver.MessageRole(MessageRoleUser),
				Content: []driver.ContentBlock{
					{
						Type: ContentTypeText,
						Text: run.Prompt,
					},
				},
			}); createErr != nil {
				return fmt.Errorf("failed to create user message: %w", createErr)
			}
		}
	}

	// Cancellation may have arrived while we were writing the user message.
	if terminal, _ := w.isRunTerminal(ctx, run.ID); terminal {
		log.Info("run cancelled during preparation, aborting batch submission", "run_id", run.ID)
		return nil
	}

	// Determine the next iteration number from persisted history so it stays
	// stable even if run.current_iteration was reset by rescue. Any
	// pre-existing iteration that never reached the batch API (no batch_id and
	// no completion) is an orphan from a crashed/stuck worker: abandon it
	// before creating the single authoritative replacement iteration. The
	// iteration created for THIS processing attempt below is never touched
	// again by this loop, and iterations with a persisted batch belong to the
	// re-attach rescue path and are always left alone.
	existingIters, iterErr := store.GetIterationsByRun(ctx, run.ID)
	if iterErr != nil {
		return fmt.Errorf("failed to load iterations: %w", iterErr)
	}
	maxNumber := 0
	for _, it := range existingIters {
		if it.IterationNumber > maxNumber {
			maxNumber = it.IterationNumber
		}
		if it.BatchID == nil && it.CompletedAt == nil {
			if abandonErr := store.UpdateIteration(ctx, it.ID, map[string]any{
				"error_type":    "rescue_aborted",
				"error_message": "iteration abandoned: previous worker never submitted the batch",
				"completed_at":  time.Now(),
			}); abandonErr != nil {
				return fmt.Errorf("failed to abandon orphaned iteration: %w", abandonErr)
			}
			log.Info("abandoned orphaned unsubmitted iteration",
				"run_id", run.ID,
				"iteration_id", it.ID,
			)
		}
	}
	iterationNumber := run.CurrentIteration + 1
	if maxNumber >= iterationNumber {
		iterationNumber = maxNumber + 1
	}

	// Create iteration
	iteration, err := store.CreateIteration(ctx, driver.CreateIterationParams{
		RunID:           run.ID,
		IterationNumber: iterationNumber,
		TriggerType:     triggerType,
	})
	if err != nil {
		return fmt.Errorf("failed to create iteration: %w", err)
	}

	// If the run was cancelled while creating the iteration, abandon the
	// iteration without ever calling Anthropic.
	if terminal, _ := w.isRunTerminal(ctx, run.ID); terminal {
		log.Info("run cancelled after iteration creation, abandoning iteration",
			"run_id", run.ID,
			"iteration_id", iteration.ID,
		)
		_ = store.UpdateIteration(ctx, iteration.ID, map[string]any{
			"error_type":    "run_cancelled",
			"error_message": "run cancelled before batch submission",
			"completed_at":  time.Now(),
		})
		return nil
	}

	// Build messages for Claude API
	messages, err := w.buildMessages(ctx, run)
	if err != nil {
		return fmt.Errorf("failed to build messages: %w", err)
	}

	// Build tools for Claude API
	tools, err := w.buildTools(ctx, agent)
	if err != nil {
		return fmt.Errorf("failed to build tools: %w", err)
	}

	// Build system prompt (applying run-level instruction overrides if any)
	system := buildSystemPrompt(agent, run.Options)

	// Build batch request
	maxTokens := int64(4096)
	if agent.MaxTokens != nil {
		maxTokens = int64(*agent.MaxTokens)
	}

	batchParams := anthropic.MessageBatchNewParams{
		Requests: []anthropic.MessageBatchNewParamsRequest{
			{
				CustomID: iteration.ID.String(),
				Params: anthropic.MessageBatchNewParamsRequestParams{
					Model:     anthropic.Model(agent.Model),
					MaxTokens: maxTokens,
					Messages:  messages,
					System:    system,
				},
			},
		},
	}

	// Add tools if any
	if len(tools) > 0 {
		batchParams.Requests[0].Params.Tools = tools
	}

	// Add optional parameters
	if agent.Temperature != nil {
		batchParams.Requests[0].Params.Temperature = anthropic.Float(*agent.Temperature)
	}
	if agent.TopK != nil {
		batchParams.Requests[0].Params.TopK = anthropic.Int(int64(*agent.TopK))
	}
	if agent.TopP != nil {
		batchParams.Requests[0].Params.TopP = anthropic.Float(*agent.TopP)
	}

	// Submit batch. This is the only external side effect in this flow.
	batch, err := w.client.anthropic.Messages.Batches.New(ctx, batchParams)
	if err != nil {
		return fmt.Errorf("failed to submit batch: %w", err)
	}

	log.Info("batch submitted",
		"run_id", run.ID,
		"batch_id", batch.ID,
		"iteration_id", iteration.ID,
	)

	// Persist the batch binding FIRST. Until this commit lands, a crash is
	// indistinguishable from "never submitted"; rescue deletes the orphaned
	// iteration and retries exactly once. After this commit the batch is the
	// single in-flight batch for the run and rescue only re-attaches to it.
	now := time.Now()
	expiresAt := now.Add(24 * time.Hour)
	if err := store.UpdateIteration(ctx, iteration.ID, map[string]any{
		"batch_id":           batch.ID,
		"batch_request_id":   iteration.ID.String(),
		"batch_status":       string(BatchStatusInProgress),
		"batch_submitted_at": now,
		"batch_expires_at":   expiresAt,
		"started_at":         now,
	}); err != nil {
		return fmt.Errorf("failed to persist batch binding: %w", err)
	}

	// Check if run was cancelled while the batch call was in flight or while
	// persisting the binding. The run state is the source of truth: if it is
	// terminal the batch is cancelled on the API and we never move the run
	// back into an active state.
	currentRun, checkErr := store.GetRun(ctx, run.ID)
	if checkErr != nil {
		return fmt.Errorf("failed to reload run after batch submission: %w", checkErr)
	}
	if currentRun != nil && RunState(currentRun.State).IsTerminal() {
		log.Info("run terminal after batch submission, cancelling batch and discarding",
			"run_id", run.ID,
			"batch_id", batch.ID,
			"state", currentRun.State,
		)
		_ = store.UpdateIteration(ctx, iteration.ID, map[string]any{
			"batch_status": string(BatchStatusCanceling),
		})
		w.requestAPICancel(batch.ID, run.ID)
		return nil
	}

	// Guarded transition: if the run became terminal between the reload above
	// and this update, the transition no-ops and no active state is written.
	applied, err := store.TransitionRunIfActive(ctx, run.ID, driver.RunState(RunStateBatchPending), map[string]any{
		"current_iteration":    iterationNumber,
		"current_iteration_id": iteration.ID,
		"started_at":           now,
	})
	if err != nil {
		return fmt.Errorf("failed to update run state: %w", err)
	}
	if !applied {
		log.Info("run reached terminal state, cancelling freshly submitted batch",
			"run_id", run.ID,
			"batch_id", batch.ID,
		)
		_ = store.UpdateIteration(ctx, iteration.ID, map[string]any{
			"batch_status": string(BatchStatusCanceling),
		})
		w.requestAPICancel(batch.ID, run.ID)
		return nil
	}

	return nil
}

func (w *runWorker[TTx]) buildMessages(ctx context.Context, run *driver.Run) ([]anthropic.MessageParam, error) {
	store := w.client.driver.Store()

	// Get messages for this run's context
	// This excludes messages from child runs (agent-as-tool invocations)
	// to prevent tool_use blocks from being followed by non-tool_result messages
	sessionMessages, err := store.GetMessagesForRunContext(ctx, run.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to get messages: %w", err)
	}

	messages := make([]anthropic.MessageParam, 0, len(sessionMessages))

	// Add existing messages from database
	// IMPORTANT: Claude API requires alternating user/assistant roles.
	// Consecutive messages with the same role must be merged into one message.
	for _, msg := range sessionMessages {
		role := anthropic.MessageParamRoleUser
		if msg.Role == string(MessageRoleAssistant) {
			role = anthropic.MessageParamRoleAssistant
		}

		content := make([]anthropic.ContentBlockParamUnion, 0, len(msg.Content))
		for _, block := range msg.Content {
			switch block.Type {
			case ContentTypeText:
				content = append(content, anthropic.NewTextBlock(block.Text))
			case ContentTypeToolUse:
				var input any
				if len(block.ToolInput) > 0 {
					_ = json.Unmarshal(block.ToolInput, &input)
				}
				content = append(content, anthropic.NewToolUseBlock(block.ToolUseID, input, block.ToolName))
			case ContentTypeToolResult:
				content = append(content, anthropic.NewToolResultBlock(block.ToolResultForUseID, block.ToolContent, block.IsError))
			}
		}

		if len(content) == 0 {
			continue
		}

		// Check if we can merge with the previous message (same role)
		if len(messages) > 0 && messages[len(messages)-1].Role == role {
			// Merge content blocks into the previous message
			messages[len(messages)-1].Content = append(messages[len(messages)-1].Content, content...)
		} else {
			messages = append(messages, anthropic.MessageParam{
				Role:    role,
				Content: content,
			})
		}
	}

	return messages, nil
}

func (w *runWorker[TTx]) buildTools(ctx context.Context, agent *AgentDefinition) ([]anthropic.ToolUnionParam, error) {
	// nil Tools = all registered tools (opt-in via Tools: nil in AgentDefinition)
	if agent.Tools == nil {
		return w.buildAllTools(ctx, agent)
	}

	if len(agent.Tools) == 0 && len(agent.AgentIDs) == 0 {
		return nil, nil
	}

	tools := make([]anthropic.ToolUnionParam, 0, len(agent.Tools)+len(agent.AgentIDs))

	// Add regular tools
	for _, toolName := range agent.Tools {
		t := w.client.GetTool(toolName)
		if t == nil {
			continue
		}

		schema := t.InputSchema()
		inputSchema := anthropic.ToolInputSchemaParam{
			Type:       "object",
			Properties: schemaPropertiesToMap(schema.Properties),
		}
		if len(schema.Required) > 0 {
			inputSchema.Required = schema.Required
		}

		toolParam := anthropic.ToolParam{
			Name:        t.Name(),
			Description: anthropic.String(t.Description()),
			InputSchema: inputSchema,
		}
		tools = append(tools, anthropic.ToolUnionParam{OfTool: &toolParam})
	}

	// Add agent-as-tool entries
	for _, delegateID := range agent.AgentIDs {
		delegateAgent, err := w.client.GetAgentByID(ctx, delegateID)
		if err != nil || delegateAgent == nil {
			continue
		}

		inputSchema := anthropic.ToolInputSchemaParam{
			Type: "object",
			Properties: map[string]any{
				"task": map[string]any{
					"type":        "string",
					"description": "The task to delegate to this agent",
				},
			},
			Required: []string{"task"},
		}

		toolParam := anthropic.ToolParam{
			Name:        delegateAgent.Name,
			Description: anthropic.String(delegateAgent.Description),
			InputSchema: inputSchema,
		}
		tools = append(tools, anthropic.ToolUnionParam{OfTool: &toolParam})
	}

	return tools, nil
}

// buildAllTools returns all registered tools (used when agent.Tools is nil).
func (w *runWorker[TTx]) buildAllTools(ctx context.Context, agent *AgentDefinition) ([]anthropic.ToolUnionParam, error) {
	tools := make([]anthropic.ToolUnionParam, 0, len(w.client.GetAllToolNames())+len(agent.AgentIDs))

	w.client.tools.Range(func(_, value any) bool {
		t := value.(tool.Tool)
		schema := t.InputSchema()
		inputSchema := anthropic.ToolInputSchemaParam{
			Type:       "object",
			Properties: schemaPropertiesToMap(schema.Properties),
		}
		if len(schema.Required) > 0 {
			inputSchema.Required = schema.Required
		}
		toolParam := anthropic.ToolParam{
			Name:        t.Name(),
			Description: anthropic.String(t.Description()),
			InputSchema: inputSchema,
		}
		tools = append(tools, anthropic.ToolUnionParam{OfTool: &toolParam})
		return true
	})

	// Add agent-as-tool entries
	for _, delegateID := range agent.AgentIDs {
		delegateAgent, err := w.client.GetAgentByID(ctx, delegateID)
		if err != nil || delegateAgent == nil {
			continue
		}

		inputSchema := anthropic.ToolInputSchemaParam{
			Type: "object",
			Properties: map[string]any{
				"task": map[string]any{
					"type":        "string",
					"description": "The task to delegate to this agent",
				},
			},
			Required: []string{"task"},
		}

		toolParam := anthropic.ToolParam{
			Name:        delegateAgent.Name,
			Description: anthropic.String(delegateAgent.Description),
			InputSchema: inputSchema,
		}
		tools = append(tools, anthropic.ToolUnionParam{OfTool: &toolParam})
	}

	return tools, nil
}

// failRun moves a run to the failed terminal state. The underlying update is
// guarded so it never overwrites a run that was cancelled or completed
// concurrently.
func (w *runWorker[TTx]) failRun(ctx context.Context, runID uuid.UUID, errorType, errorMessage string) {
	store := w.client.driver.Store()
	if err := store.FailStuckRun(ctx, runID, errorType, errorMessage); err != nil {
		w.client.log().Error("failed to mark run as failed",
			"run_id", runID,
			"error", err,
		)
		return
	}
	w.client.notifyFinalizedByUUID(ctx, runID)
}

// schemaPropertiesToMap converts tool schema properties to the format expected by Anthropic API
func schemaPropertiesToMap(props map[string]tool.PropertyDef) map[string]any {
	result := make(map[string]any)
	for k, v := range props {
		result[k] = v.ToJSON()
	}
	return result
}
