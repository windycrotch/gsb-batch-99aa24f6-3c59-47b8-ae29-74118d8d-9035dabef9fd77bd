-- Rollback migration 002: restore the original lifecycle functions.

DROP FUNCTION IF EXISTS agentpg_finalize_run_if_active(UUID, agentpg_run_state, JSONB);
DROP FUNCTION IF EXISTS agentpg_transition_run_if_active(UUID, agentpg_run_state, JSONB);
DROP FUNCTION IF EXISTS agentpg_rescue_run(UUID);
DROP FUNCTION IF EXISTS agentpg_claim_runs(TEXT, INTEGER, agentpg_run_mode);
DROP FUNCTION IF EXISTS agentpg_get_iterations_for_poll(TEXT, INTERVAL, INTEGER);
DROP INDEX IF EXISTS agentpg_idx_runs_stuck_since;
ALTER TABLE agentpg_runs DROP COLUMN IF EXISTS stuck_since;

-- Original rescue behaviour: unconditional reset to pending.
CREATE OR REPLACE FUNCTION agentpg_rescue_run(p_run_id UUID)
RETURNS VOID AS $$
BEGIN
    UPDATE agentpg_runs
    SET state = 'pending'::agentpg_run_state,
        claimed_by_instance_id = NULL,
        claimed_at = NULL,
        started_at = NULL,
        rescue_attempts = rescue_attempts + 1,
        last_rescue_at = NOW()
    WHERE id = p_run_id;
END;
$$ LANGUAGE plpgsql;

-- Original stuck scan: only rescue-eligible runs.
CREATE OR REPLACE FUNCTION agentpg_get_stuck_runs(
    p_timeout INTERVAL DEFAULT '5 minutes',
    p_max_rescue_attempts INTEGER DEFAULT 3,
    p_limit INTEGER DEFAULT 100
) RETURNS SETOF agentpg_runs AS $$
BEGIN
    RETURN QUERY
    SELECT r.*
    FROM agentpg_runs r
    WHERE r.state IN ('batch_submitting', 'batch_pending', 'batch_processing', 'streaming', 'pending_tools')
      AND r.claimed_at IS NOT NULL
      AND r.claimed_at < NOW() - p_timeout
      AND r.rescue_attempts < p_max_rescue_attempts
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

-- Original claim function (no stuck_since handling).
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
    SELECT * FROM claimed;
END;
$$ LANGUAGE plpgsql;

-- Original poll function (no adoption of ownerless iterations).
CREATE OR REPLACE FUNCTION agentpg_get_iterations_for_poll(
    p_instance_id TEXT,
    p_poll_interval INTERVAL DEFAULT '30 seconds',
    p_max_count INTEGER DEFAULT 10
) RETURNS SETOF agentpg_iterations AS $$
BEGIN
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

-- Original cancel function (without iteration status update).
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
    SELECT * INTO v_run
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_run.id IS NULL OR v_run.state IN ('completed', 'cancelled', 'failed') THEN
        RETURN QUERY SELECT
            FALSE,
            NULL::TEXT,
            v_run.state,
            '{}'::UUID[];
        RETURN;
    END IF;

    SELECT i.batch_id INTO v_batch_id
    FROM agentpg_iterations i
    WHERE i.run_id = p_run_id
      AND i.batch_status = 'in_progress'
    ORDER BY i.iteration_number DESC
    LIMIT 1;

    UPDATE agentpg_runs
    SET state = 'cancelled',
        previous_state = v_run.state,
        finalized_at = NOW(),
        error_message = 'Run cancelled by user'
    WHERE id = p_run_id;

    UPDATE agentpg_tool_executions
    SET state = 'skipped',
        completed_at = NOW()
    WHERE run_id = p_run_id
      AND state IN ('pending', 'running');

    FOR v_child_run IN
        SELECT child_run_id
        FROM agentpg_tool_executions
        WHERE run_id = p_run_id
          AND child_run_id IS NOT NULL
    LOOP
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

-- Original unconditional tool execution + run state procedure.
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
BEGIN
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
    WHERE id = p_run_id;

    RETURN;
END;
$$ LANGUAGE plpgsql;

-- Original tools-continuation procedure (no terminal guard).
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
    SELECT * INTO v_run
    FROM agentpg_runs
    WHERE id = p_run_id
    FOR UPDATE;

    IF v_run.state != 'pending_tools' THEN
        RETURN NULL;
    END IF;

    INSERT INTO agentpg_messages (session_id, run_id, role)
    VALUES (p_session_id, p_run_id, 'user')
    RETURNING * INTO v_message;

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

    UPDATE agentpg_runs
    SET state = 'pending'::agentpg_run_state,
        previous_state = state,
        claimed_by_instance_id = NULL,
        claimed_at = NULL
    WHERE id = p_run_id;

    RETURN v_message;
END;
$$ LANGUAGE plpgsql;

-- Original poll function (no adoption of ownerless iterations).
CREATE OR REPLACE FUNCTION agentpg_get_iterations_for_poll(
    p_instance_id TEXT,
    p_poll_interval INTERVAL DEFAULT '30 seconds',
    p_max_count INTEGER DEFAULT 10
) RETURNS SETOF agentpg_iterations AS $$
BEGIN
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
