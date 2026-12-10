package agentpg

import (
	"context"
	"time"
)

// rescuer monitors and rescues stuck runs.
// It runs only on the leader instance to prevent duplicate rescue attempts.
//
// Lifecycle guarantees enforced here:
//   - A terminal run (completed/cancelled/failed) is never selected by the
//     stuck scan and therefore never resurrected.
//   - A rescued run is re-attached to its existing in-flight batch by the
//     database; it is never reset into a state that would submit a brand new
//     batch and duplicate messages/billing.
//   - When a run has exhausted its rescue budget it is failed directly (with
//     finalized_at set) rather than reset again.
type rescuer[TTx any] struct {
	client *Client[TTx]
}

func newRescuer[TTx any](c *Client[TTx]) *rescuer[TTx] {
	return &rescuer[TTx]{
		client: c,
	}
}

func (r *rescuer[TTx]) run(ctx context.Context) {
	config := r.client.config.RunRescueConfig
	if config == nil {
		config = &RunRescueConfig{
			RescueInterval:    time.Minute,
			RescueTimeout:     5 * time.Minute,
			MaxRescueAttempts: 3,
		}
	}

	ticker := time.NewTicker(config.RescueInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.rescueStuckRuns(ctx, config)
		}
	}
}

func (r *rescuer[TTx]) rescueStuckRuns(ctx context.Context, config *RunRescueConfig) {
	store := r.client.driver.Store()
	log := r.client.log()

	// Only run on leader to prevent duplicate rescue attempts
	isLeader, err := store.IsLeader(ctx, r.client.instanceID)
	if err != nil {
		log.Error("failed to check leader status", "error", err)
		return
	}
	if !isLeader {
		return
	}

	// The scan returns every stuck non-terminal run, including runs that have
	// already exhausted their rescue budget (those must be failed, not reset).
	runs, err := store.GetStuckRuns(ctx, config.RescueTimeout, config.MaxRescueAttempts, 100)
	if err != nil {
		log.Error("failed to get stuck runs", "error", err)
		return
	}

	if len(runs) == 0 {
		return
	}

	log.Info("found stuck runs to rescue", "count", len(runs))

	for _, run := range runs {
		// Re-read the run inside the same decision flow to make sure a cancel
		// that landed after the scan wins over any rescue action.
		current, getErr := store.GetRun(ctx, run.ID)
		if getErr != nil || current == nil {
			log.Error("failed to reload stuck run", "error", getErr, "run_id", run.ID)
			continue
		}
		if RunState(current.State).IsTerminal() {
			// Cancelled/completed/failed while the scan was running: leave it
			// alone so it converges to its terminal state.
			continue
		}

		if current.RescueAttempts >= config.MaxRescueAttempts {
			// Rescue budget exhausted: fail directly instead of resetting and
			// triggering another batch submission.
			log.Warn("run exceeded max rescue attempts, marking as failed",
				"run_id", run.ID,
				"agent_id", run.AgentID,
				"rescue_attempts", current.RescueAttempts,
				"max_rescue_attempts", config.MaxRescueAttempts,
			)
			if err := store.FailStuckRun(ctx, run.ID, "rescue_failed", "run exceeded maximum rescue attempts"); err != nil {
				log.Error("failed to mark run as failed", "error", err, "run_id", run.ID)
				continue
			}
			r.client.notifyFinalizedByUUID(ctx, run.ID)
			continue
		}

		// Rescue the run. The database function either re-attaches the run to
		// its existing in-flight batch (no duplicate request) or resets it to
		// pending for exactly one fresh claim. Terminal runs are untouched.
		log.Info("rescuing stuck run",
			"run_id", run.ID,
			"agent_id", run.AgentID,
			"state", current.State,
			"rescue_attempts", current.RescueAttempts+1,
			"claimed_by", current.ClaimedByInstanceID,
		)

		if err := store.RescueRun(ctx, run.ID); err != nil {
			log.Error("failed to rescue run", "error", err, "run_id", run.ID)
			continue
		}

		// Trigger run worker to pick up the rescued run (only relevant for the
		// pending path; the batch_pending path is picked up by the poller).
		if r.client.runWorker != nil {
			r.client.runWorker.trigger()
		}
	}
}
