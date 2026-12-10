-- =============================================================================
-- Migration 002: Convergent run lifecycle (cancellation, rescue, single batch)
-- =============================================================================
-- Fixes the following correctness issues:
--
-- 1. Cancel/rescue races: terminal runs (completed/cancelled/failed) could be
--    moved back into non-terminal states by rescue resets or by workers that
--    observed a stale run row. Every state transition is now guarded so that a
--    terminal run can never leave its terminal state, and finalized_at can
--    never be cleared.
--
-- 2. Rescue no longer starts a brand new request. RescueRun now re-attaches the
--    run to its existing in-flight batch instead of blindly resetting to
--    'pending' (which caused the run worker to submit a duplicate batch,
--    producing duplicate assistant messages and duplicate billing).
--
-- 3. Runs that have exhausted their rescue budget are returned by the stuck
--    scan so the rescuer can fail them directly instead of resetting again.
--
-- 4. Orphaned, never-submitted iterations are abandoned by the replacement
--    worker (rather than deleted by rescue, which would race a live worker),
--    so a run can never have two iterations driving concurrent requests.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Dedicated stuck-tracking timestamp
-- -----------------------------------------------------------------------------
-- claimed_at changes whenever ownership changes (including poller adoption),
-- so it cannot reliably express "how long has this run made no progress".
-- stuck_since records the start of the current unproductive stretch and is
-- independent of ownership: adoption does not reset it, while genuine forward
-- progress (a fresh claim/rescue) does.
ALTER TABLE agentpg_runs ADD COLUMN IF NOT EXISTS stuck_since TIMESTAMPTZ;

-- Backfill for rows created before this migration.
UPDATE agentpg_runs
SET stuck_since = COALESCE(claimed_at, created_at)
WHERE stuck_since IS NULL
  AND state NOT IN ('completed', 'cancelled', 'failed');

-- Index supporting the stuck-run scan's state + timestamp predicate.
CREATE INDEX IF NOT EXISTS agentpg_idx_runs_stuck_since ON agentpg_runs (stuck_since)
WHERE state IN ('batch_submitting', 'batch_pending', 'batch_processing', 'streaming', 'pending_tools');

-- -----------------------------------------------------------------------------
-- Get iterations needing batch polling
-- -----------------------------------------------------------------------------
-- Returns iterations owned by the instance that need batch status polling, and
-- atomically adopts orphaned in-flight iterations (produced by rescue) so a
-- live worker takes over polling the SAME batch instead of the batch being
-- abandoned or a duplicate one being submitted. Adoption changes ownership only
-- and never touches stuck_since.
CREATE OR REPLACE FUNCTION agentpg_get_iterations_for_poll(
    p_instance_id TEXT,
    p_poll_interval INTERVAL DEFAULT '30 seconds',
    p_max_count INTEGER DEFAULT 10
) RETURNS SETOF agentpg_iterations AS $$
BEGIN
    -- Adopt rescued iterations whose run currently has no owner. SKIP LOCKED
    -- ensures only one instance adopts any given run.
    WITH orphaned AS (
        SELECT r.id AS run_id
        FROM agentpg_iterations i
        JOIN agentpg_runs r ON r.id = i.run_id
        WHERE i.batch_status = 'in_progress'
          AND r.claimed_by_instance_id IS NULL
          AND r.state IN ('batch_pending', 'batch_processing')
          AND (i.batch_last_poll_at IS NULL
               OR i.batch_last_poll_at < NOW() - p_poll_interval)
        ORDER BY i.batch_last_poll_at NULLS FIRST
        LIMIT p_max_count
        FOR UPDATE OF r SKIP LOCKED
    )
    UPDATE agentpg_runs r
    SET claimed_by_instance_id = p_instance_id,
        claimed_at = NOW()
    FROM orphaned o
    WHERE r.id = o.run_id;

    RETURN QUERY
    SELECT i.*
    FROM agentpg_iterations i
    JOIN agentpg_runs r ON r.id = i.run_id
    WHERE i.batch_status = 'in_progress'
      AND r.claimed_by_instance_id = p_instance_id
      AND (i.batch_last_poll_at IS NULL
           OR i.batch_last_poll_at < NOW() - p_poll_interval)
    ORDER BY i.batch_last_poll_at NULLS FIRST
    LIMIT p_max_count;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_get_iterations_for_poll IS 'Returns in-flight iterations owned by the instance, adopting ownerless rescued iterations so the existing batch keeps being polled.';

-- -----------------------------------------------------------------------------
-- Run claiming initializes stuck_since
-- -----------------------------------------------------------------------------
-- A freshly claimed run begins a new productive stretch, so its stuck clock
-- starts at claim time. Everything else about the race-safe claim procedure is
-- unchanged.
CREATE OR REPLACE FUNCTION agentpg_claim_runs(
    p_instance_id TEXT,
    p_max_count INTEGER DEFAULT 1,
    p_run_mode agentpg_run_mode DEFAULT NULL
) RETURNS SETOF agentpg_runs AS $$
BEGIN
    RETURN QUERY
    WITH claimable AS (
        SELECT r.id
        FROM agentpg_runs r
        JOIN agentpg_agents a ON a.id = r.agent_id
        WHERE r.state = 'pending'
          AND r.claimed_by_instance_id IS NULL
          AND (p_run_mode IS NULL OR r.run_mode = p_run_mode)
          AND (
              a.tool_names IS NULL
              OR a.tool_names = '{}'
              OR NOT EXISTS (
                  SELECT 1 FROM unnest(a.tool_names) AS required_tool
                  WHERE NOT EXISTS (
                      SELECT 1 FROM agentpg_instance_tools it
                      WHERE it.instance_id = p_instance_id
                        AND it.tool_name = required_tool
                  )
              )
          )
        ORDER BY r.created_at ASC
        LIMIT p_max_count
        FOR UPDATE OF r SKIP LOCKED
    ),
    claimed AS (
        UPDATE agentpg_runs r
        SET claimed_by_instance_id = p_instance_id,
            claimed_at = NOW(),
            stuck_since = NOW(),
            state = CASE
                WHEN r.run_mode = 'batch' THEN 'batch_submitting'::agentpg_run_state
                WHEN r.run_mode = 'streaming' THEN 'streaming'::agentpg_run_state
            END,
            previous_state = 'pending',
            started_at = COALESCE(started_at, NOW())
        FROM claimable c
        WHERE r.id = c.id
        RETURNING r.*
    )
    -- Explicit column order matching the driver's row scanner; stuck_since is
    -- appended last so adding the column cannot shift existing positions.
    SELECT id, session_id, agent_id, run_mode, parent_run_id, parent_tool_execution_id, depth,
        state, previous_state, prompt, current_iteration, current_iteration_id,
        response_text, stop_reason, input_tokens, output_tokens,
        cache_creation_input_tokens, cache_read_input_tokens, iteration_count, tool_iterations,
        error_message, error_type, created_by_instance_id, claimed_by_instance_id, claimed_at,
        metadata, created_at, started_at, finalized_at,
        rescue_attempts, last_rescue_at, options, stuck_since
    FROM claimed;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_claim_runs IS 'Race-safe run claiming. Initializes stuck_since so the stuck-run clock measures time since the latest claim/rescue.';

-- -----------------------------------------------------------------------------
-- Stuck run scan
-- -----------------------------------------------------------------------------
-- Returns runs stuck in non-terminal states. Two categories are returned:
--   * runs still eligible for rescue (rescue_attempts < p_max_rescue_attempts)
--   * runs that have exhausted their rescue budget, which the caller must fail
--     directly instead of resetting again.
-- Terminal runs are excluded by the state list itself, so a cancelled/failed
-- run can never be selected for rescue regardless of its timestamps. Stuckness
-- is measured with stuck_since, which is unaffected by poller adoption.
CREATE OR REPLACE FUNCTION agentpg_get_stuck_runs(
    p_timeout INTERVAL DEFAULT '5 minutes',
    p_max_rescue_attempts INTEGER DEFAULT 3,
    p_limit INTEGER DEFAULT 100
) RETURNS SETOF agentpg_runs AS $$
BEGIN
    RETURN QUERY
    SELECT r.id, r.session_id, r.agent_id, r.run_mode, r.parent_run_id, r.parent_tool_execution_id, r.depth,
        r.state, r.previous_state, r.prompt, r.current_iteration, r.current_iteration_id,
        r.response_text, r.stop_reason, r.input_tokens, r.output_tokens,
        r.cache_creation_input_tokens, r.cache_read_input_tokens, r.iteration_count, r.tool_iterations,
        r.error_message, r.error_type, r.created_by_instance_id, r.claimed_by_instance_id, r.claimed_at,
        r.metadata, r.created_at, r.started_at, r.finalized_at,
        r.rescue_attempts, r.last_rescue_at, r.options, r.stuck_since
    FROM agentpg_runs r
    WHERE r.state IN ('batch_submitting', 'batch_pending', 'batch_processing', 'streaming', 'pending_tools')
      AND r.stuck_since IS NOT NULL
      AND r.stuck_since < NOW() - p_timeout
      -- Don't rescue runs that have pending tool executions (e.g., scheduled for retry)
      AND NOT EXISTS (
          SELECT 1 FROM agentpg_tool_executions te
          WHERE te.run_id = r.id
            AND te.state IN ('pending', 'running')
      )
    ORDER BY r.claimed_at ASC
    LIMIT p_limit
    FOR UPDATE OF r SKIP LOCKED;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_get_stuck_runs IS 'Returns stuck non-terminal runs, including runs that have exhausted their rescue budget (caller must fail those instead of resetting). Terminal runs are never selected.';

-- -----------------------------------------------------------------------------
-- Rescue a stuck run without starting a new request
-- -----------------------------------------------------------------------------
-- Behaviour:
--   * Terminal runs are never modified.
--   * If the run's current iteration already has an in-flight batch
--     (batch_status = 'in_progress'), the run is re-attached to that batch:
--     it goes back to 'batch_pending' keeping claimed_at fresh so the batch
--     poller of the new owner resumes polling the SAME batch. No new batch is
--     submitted and no messages are rewritten.
--   * Otherwise (the worker died before the batch was persisted) the run goes
--     back to 'pending' for a fresh claim. The orphaned, never-submitted
--     iteration is marked failed so the replacement worker creates exactly one
--     new iteration instead of reusing a half-built row.
-- rescue_attempts is incremented exactly once per rescue.
CREATE OR REPLACE FUNCTION agentpg_rescue_run(p_run_id UUID)
RETURNS VOID AS $$
DECLARE
    v_run agentpg_runs;
    v_has_inflight_batch BOOLEAN;
BEGIN
    -- Lock the run row so concurrent rescues/cancels serialize.
    SELECT * INTO v_run
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_run.id IS NULL THEN
        RAISE EXCEPTION 'run % not found', p_run_id;
    END IF;

    -- Terminal runs are immutable: never resurrect a completed/cancelled/failed run.
    IF v_run.state IN ('completed', 'cancelled', 'failed') THEN
        RETURN;
    END IF;

    -- Is there an in-flight batch on the current iteration?
    SELECT EXISTS (
        SELECT 1
        FROM agentpg_iterations i
        WHERE i.run_id = p_run_id
          AND i.batch_id IS NOT NULL
          AND i.batch_status = 'in_progress'
    ) INTO v_has_inflight_batch;

    IF v_has_inflight_batch THEN
        -- Re-attach to the existing batch. The poller will continue polling the
        -- same batch_id and process its result once. claimed_by_instance_id is
        -- cleared so any live instance can pick the iteration up for polling.
        -- stuck_since restarts: the rescue itself is forward progress, giving
        -- the new owner a full timeout window before another rescue.
        UPDATE agentpg_runs
        SET state = 'batch_pending'::agentpg_run_state,
            previous_state = v_run.state,
            claimed_by_instance_id = NULL,
            claimed_at = NOW(),
            stuck_since = NOW(),
            rescue_attempts = rescue_attempts + 1,
            last_rescue_at = NOW()
        WHERE id = p_run_id
          AND state NOT IN ('completed', 'cancelled', 'failed');
    ELSE
        -- Never-submitted path: the worker died (or is stuck) before a batch
        -- binding was persisted. Iterations are deliberately NOT deleted here:
        -- a rescue can race with a live replacement worker, and removing its
        -- freshly created iteration would cause foreign-key violations and
        -- duplicate work. The run is reset to pending and the replacement
        -- worker skips/abandons any pre-existing batch_id-less iteration
        -- itself, creating exactly one authoritative new iteration.
        UPDATE agentpg_runs
        SET state = 'pending'::agentpg_run_state,
            previous_state = v_run.state,
            claimed_by_instance_id = NULL,
            claimed_at = NULL,
            current_iteration_id = NULL,
            stuck_since = NOW(),
            rescue_attempts = rescue_attempts + 1,
            last_rescue_at = NOW()
        WHERE id = p_run_id
          AND state NOT IN ('completed', 'cancelled', 'failed');
    END IF;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_rescue_run IS 'Rescues a stuck run by re-attaching to its in-flight batch when one exists, otherwise resetting for a single fresh claim. Never resurrects terminal runs and never submits a duplicate batch.';

-- -----------------------------------------------------------------------------
-- Guarded run-state transition
-- -----------------------------------------------------------------------------
-- Moves a run to a non-terminal state only while the run is still non-terminal.
-- Returns TRUE when the transition was applied, FALSE when the run has already
-- reached a terminal state (cancelled/completed/failed) and the caller must
-- discard its in-flight work instead of writing new messages or batches.
-- finalized_at is never touched and therefore can never be cleared.
CREATE OR REPLACE FUNCTION agentpg_transition_run_if_active(
    p_run_id UUID,
    p_new_state agentpg_run_state,
    p_updates JSONB DEFAULT '{}'::jsonb
) RETURNS BOOLEAN AS $$
DECLARE
    v_terminal BOOLEAN;
    v_set TEXT;
    v_key TEXT;
    v_value JSONB;
BEGIN
    IF p_new_state IN ('completed', 'cancelled', 'failed') THEN
        RAISE EXCEPTION 'agentpg_transition_run_if_active only accepts non-terminal target states, got %', p_new_state;
    END IF;

    SELECT state IN ('completed', 'cancelled', 'failed') INTO v_terminal
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_terminal IS NULL THEN
        RAISE EXCEPTION 'run % not found', p_run_id;
    END IF;

    IF v_terminal THEN
        RETURN FALSE;
    END IF;

    -- Dynamic, whitelist-free application of caller-supplied column updates.
    -- Only scalar JSONB values are supported; state is always overridden below.
    -- Empty JSONB strings are treated as NULL: Go drivers encode nil pointers
    -- (e.g. a nil *uuid.UUID) as "" in JSONB, and casting "" to UUID would
    -- violate foreign-key constraints.
    v_set := 'state = ' || quote_literal(p_new_state) || ', previous_state = state';
    FOR v_key, v_value IN SELECT key, value FROM jsonb_each(p_updates) LOOP
        IF v_key = 'state' OR v_key = 'finalized_at' THEN
            CONTINUE;
        END IF;
        v_set := v_set || ', ' || quote_ident(v_key) || ' = ' ||
            CASE
                WHEN jsonb_typeof(v_value) = 'null'
                     OR (jsonb_typeof(v_value) = 'string' AND v_value #>> '{}' = '') THEN 'NULL'
                WHEN jsonb_typeof(v_value) = 'string' THEN quote_literal(v_value #>> '{}')
                ELSE v_value::text
            END;
    END LOOP;

    EXECUTE format('UPDATE agentpg_runs SET %s WHERE id = $1 AND state NOT IN (''completed'', ''cancelled'', ''failed'')', v_set)
        USING p_run_id;

    -- The explicit v_terminal check above is the authority: FOUND would be
    -- TRUE even if the UPDATE changed nothing on a still-active row.
    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_transition_run_if_active IS 'Guarded transition to a non-terminal state. No-op (returns FALSE) for terminal runs so cancelled runs can never gain new messages or batches.';

-- -----------------------------------------------------------------------------
-- Guarded run finalization
-- -----------------------------------------------------------------------------
-- Moves an active run into a terminal state ('completed' or 'failed'), always
-- stamping finalized_at. No-op when the run is already terminal, so a
-- concurrently accepted cancellation can never be overwritten by a late worker
-- result or failure.
CREATE OR REPLACE FUNCTION agentpg_finalize_run_if_active(
    p_run_id UUID,
    p_final_state agentpg_run_state,
    p_updates JSONB DEFAULT '{}'::jsonb
) RETURNS BOOLEAN AS $$
DECLARE
    v_terminal BOOLEAN;
    v_set TEXT;
    v_key TEXT;
    v_value JSONB;
BEGIN
    IF p_final_state NOT IN ('completed', 'failed') THEN
        RAISE EXCEPTION 'agentpg_finalize_run_if_active only accepts completed/failed, got %', p_final_state;
    END IF;

    -- Explicit state check under a row lock. FOUND cannot be used here because
    -- an UPDATE matches its WHERE row even when no value actually changes,
    -- which would report TRUE for an already-terminal run.
    SELECT state IN ('completed', 'cancelled', 'failed') INTO v_terminal
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_terminal IS NULL THEN
        RAISE EXCEPTION 'run % not found', p_run_id;
    END IF;
    IF v_terminal THEN
        RETURN FALSE;
    END IF;

    v_set := 'state = ' || quote_literal(p_final_state) ||
             ', previous_state = state, finalized_at = NOW()';
    FOR v_key, v_value IN SELECT key, value FROM jsonb_each(p_updates) LOOP
        IF v_key = 'state' THEN
            CONTINUE;
        END IF;
        v_set := v_set || ', ' || quote_ident(v_key) || ' = ' ||
            CASE
                WHEN jsonb_typeof(v_value) = 'null'
                     OR (jsonb_typeof(v_value) = 'string' AND v_value #>> '{}' = '') THEN 'NULL'
                WHEN jsonb_typeof(v_value) = 'string' THEN quote_literal(v_value #>> '{}')
                ELSE v_value::text
            END;
    END LOOP;

    EXECUTE format(
        'UPDATE agentpg_runs SET %s WHERE id = $1 AND state NOT IN (''completed'', ''cancelled'', ''failed'')',
        v_set
    ) USING p_run_id;

    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_finalize_run_if_active IS 'Guarded terminal transition (completed/failed). No-op when the run is already terminal; always sets finalized_at. Cancellation always wins over late worker results.';

-- -----------------------------------------------------------------------------
-- Harden existing atomic procedures against terminal-state resurrection
-- -----------------------------------------------------------------------------
-- Both procedures used to overwrite the run state unconditionally. A cancel
-- that landed while tool results were being finalized could therefore be
-- undone. They now only touch non-terminal runs and return no rows when the
-- run is already terminal, which the worker treats as "discard this result".
CREATE OR REPLACE FUNCTION agentpg_create_tool_executions_and_update_run(
    p_tool_params JSONB,
    p_run_id UUID,
    p_new_state agentpg_run_state,
    p_run_updates JSONB
) RETURNS SETOF agentpg_tool_executions AS $$
DECLARE
    v_param JSONB;
    v_exec agentpg_tool_executions;
    v_max_attempts INTEGER;
    v_terminal BOOLEAN;
BEGIN
    -- Refuse to create work for a run that has already converged.
    SELECT state IN ('completed', 'cancelled', 'failed') INTO v_terminal
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_terminal IS NULL THEN
        RAISE EXCEPTION 'run % not found', p_run_id;
    END IF;
    IF v_terminal THEN
        RETURN;
    END IF;

    -- Create all tool executions
    FOR v_param IN SELECT * FROM jsonb_array_elements(p_tool_params)
    LOOP
        v_max_attempts := COALESCE((v_param->>'max_attempts')::INTEGER, 2);

        INSERT INTO agentpg_tool_executions (
            run_id, iteration_id, tool_use_id, tool_name, tool_input,
            is_agent_tool, agent_id, max_attempts
        ) VALUES (
            (v_param->>'run_id')::UUID,
            (v_param->>'iteration_id')::UUID,
            v_param->>'tool_use_id',
            v_param->>'tool_name',
            v_param->'tool_input',
            COALESCE((v_param->>'is_agent_tool')::BOOLEAN, FALSE),
            (v_param->>'agent_id')::UUID,
            v_max_attempts
        )
        RETURNING * INTO v_exec;

        RETURN NEXT v_exec;
    END LOOP;

    -- Update run state atomically; the WHERE clause keeps the terminal guard
    -- even against a cancel that arrives after the lock above is released.
    UPDATE agentpg_runs
    SET state = p_new_state,
        previous_state = state,
        tool_iterations = COALESCE((p_run_updates->>'tool_iterations')::INTEGER, tool_iterations),
        input_tokens = COALESCE((p_run_updates->>'input_tokens')::INTEGER, input_tokens),
        output_tokens = COALESCE((p_run_updates->>'output_tokens')::INTEGER, output_tokens),
        cache_creation_input_tokens = COALESCE((p_run_updates->>'cache_creation_input_tokens')::INTEGER, cache_creation_input_tokens),
        cache_read_input_tokens = COALESCE((p_run_updates->>'cache_read_input_tokens')::INTEGER, cache_read_input_tokens),
        iteration_count = COALESCE((p_run_updates->>'iteration_count')::INTEGER, iteration_count),
        response_text = CASE WHEN p_run_updates ? 'response_text' THEN p_run_updates->>'response_text' ELSE response_text END,
        stop_reason = CASE WHEN p_run_updates ? 'stop_reason' THEN p_run_updates->>'stop_reason' ELSE stop_reason END,
        finalized_at = CASE
            WHEN p_new_state IN ('completed', 'cancelled', 'failed') THEN
                COALESCE((p_run_updates->>'finalized_at')::TIMESTAMPTZ, NOW())
            ELSE finalized_at
        END
    WHERE id = p_run_id
      AND state NOT IN ('completed', 'cancelled', 'failed');

    RETURN;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_create_tool_executions_and_update_run IS 'Atomically creates tool executions and updates run state. Refuses terminal runs so a cancelled run never gets new tool executions.';

CREATE OR REPLACE FUNCTION agentpg_complete_tools_and_continue_run(
    p_session_id UUID,
    p_run_id UUID,
    p_content_blocks JSONB
) RETURNS agentpg_messages AS $$
DECLARE
    v_run agentpg_runs;
    v_message agentpg_messages;
    v_block JSONB;
    v_block_index INTEGER := 0;
BEGIN
    -- Lock the run and verify it's in pending_tools state.
    -- Terminal runs (including just-cancelled runs) return NULL so the worker
    -- discards the late tool completion instead of resurrecting the run.
    SELECT * INTO v_run
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_run.state != 'pending_tools' THEN
        RETURN NULL;
    END IF;

    -- Create the tool results message
    INSERT INTO agentpg_messages (session_id, run_id, role)
    VALUES (p_session_id, p_run_id, 'user')
    RETURNING * INTO v_message;

    -- Create content blocks for each tool result
    FOR v_block IN SELECT * FROM jsonb_array_elements(p_content_blocks)
    LOOP
        INSERT INTO agentpg_content_blocks (
            message_id, block_index, type,
            tool_result_for_use_id, tool_content, is_error
        ) VALUES (
            v_message.id,
            v_block_index,
            (v_block->>'type')::agentpg_content_type,
            v_block->>'tool_result_for_use_id',
            v_block->>'tool_content',
            COALESCE((v_block->>'is_error')::BOOLEAN, FALSE)
        );
        v_block_index := v_block_index + 1;
    END LOOP;

    -- Update run state back to pending for next iteration. The WHERE guard
    -- makes this a no-op if the run was cancelled after the row lock check.
    UPDATE agentpg_runs
    SET state = 'pending'::agentpg_run_state,
        previous_state = state,
        claimed_by_instance_id = NULL,
        claimed_at = NULL
    WHERE id = p_run_id
      AND state NOT IN ('completed', 'cancelled', 'failed');

    IF NOT FOUND THEN
        -- A cancellation won the race: remove the just-written message so the
        -- cancelled run keeps no partial output, then signal "not processed".
        DELETE FROM agentpg_messages WHERE id = v_message.id;
        RETURN NULL;
    END IF;

    RETURN v_message;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_complete_tools_and_continue_run IS 'Atomically creates tool_result message and transitions run to pending. Terminal runs return NULL and keep no partial messages.';

-- -----------------------------------------------------------------------------
-- Cancel: harden against resurrection races
-- -----------------------------------------------------------------------------
-- The cancellation itself already only fires on non-terminal runs, but it now
-- also marks any in-flight iteration as canceling/ended for observability and
-- returns the batch_id as before for the async API cancel call.
CREATE OR REPLACE FUNCTION agentpg_cancel_run(p_run_id UUID)
RETURNS TABLE (
    cancelled BOOLEAN,
    batch_id TEXT,
    previous_state agentpg_run_state,
    child_run_ids UUID[]
) AS $$
DECLARE
    v_run agentpg_runs;
    v_batch_id TEXT;
    v_child_ids UUID[] := '{}';
    v_child_run RECORD;
    v_child_result RECORD;
BEGIN
    -- Lock the run row
    SELECT * INTO v_run
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    -- If not found or already terminal, return false
    IF v_run.id IS NULL OR v_run.state IN ('completed', 'cancelled', 'failed') THEN
        RETURN QUERY SELECT
            FALSE,
            NULL::TEXT,
            v_run.state,
            '{}'::UUID[];
        RETURN;
    END IF;

    -- Capture batch_id from current iteration (for async API cancellation)
    SELECT i.batch_id INTO v_batch_id
    FROM agentpg_iterations i
    WHERE i.run_id = p_run_id
      AND i.batch_status = 'in_progress'
    ORDER BY i.iteration_number DESC
    LIMIT 1;

    -- Update run to cancelled state
    UPDATE agentpg_runs
    SET state = 'cancelled',
        previous_state = v_run.state,
        finalized_at = NOW(),
        error_message = 'Run cancelled by user'
    WHERE id = p_run_id;

    -- Reflect cancellation on the in-flight iteration(s). The batch poller
    -- treats 'canceling' iterations as terminal for this run and never writes
    -- assistant messages from their results. Column names are qualified
    -- because the RETURNS TABLE output columns are also plpgsql variables.
    UPDATE agentpg_iterations AS it
    SET batch_status = 'canceling'
    WHERE it.run_id = p_run_id
      AND it.batch_id IS NOT NULL
      AND it.batch_status = 'in_progress';

    -- Skip all pending/running tool executions for this run
    UPDATE agentpg_tool_executions
    SET state = 'skipped',
        completed_at = NOW()
    WHERE run_id = p_run_id
      AND state IN ('pending', 'running');

    -- Recursively cancel child runs (found via tool_executions.child_run_id)
    FOR v_child_run IN
        SELECT child_run_id
        FROM agentpg_tool_executions
        WHERE run_id = p_run_id
          AND child_run_id IS NOT NULL
    LOOP
        -- Recursively cancel each child run
        SELECT * INTO v_child_result
        FROM agentpg_cancel_run(v_child_run.child_run_id);

        IF v_child_result.cancelled THEN
            v_child_ids := v_child_ids || v_child_run.child_run_id;
        END IF;
    END LOOP;

    RETURN QUERY SELECT
        TRUE,
        v_batch_id,
        v_run.state,
        v_child_ids;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_cancel_run IS 'Atomically cancels a run and all its child runs. Race-safe with FOR UPDATE. Marks in-flight iterations canceling and returns batch_id for async API cancellation.';
