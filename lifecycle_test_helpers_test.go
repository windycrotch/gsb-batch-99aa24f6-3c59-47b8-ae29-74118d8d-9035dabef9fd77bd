//go:build integration

package agentpg

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/youssefsiam38/agentpg/driver/pgxv5"
)

// testDatabaseURL returns the Postgres connection string used by the
// integration tests. Override with AGENTPG_TEST_DATABASE_URL.
func testDatabaseURL() string {
	if u := os.Getenv("AGENTPG_TEST_DATABASE_URL"); u != "" {
		return u
	}
	return "postgres://agentpg:agentpg@localhost:5432/agentpg?sslmode=disable"
}

// newTestPool opens a connection pool for a test database.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), testDatabaseURL())
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Fatalf("ping database: %v (start Postgres and apply migrations first)", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// resetDatabase wipes all application data between tests while keeping the
// schema and functions in place.
func resetDatabase(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		TRUNCATE
			agentpg_compaction_events,
			agentpg_message_archive,
			agentpg_content_blocks,
			agentpg_messages,
			agentpg_tool_executions,
			agentpg_iterations,
			agentpg_runs,
			agentpg_sessions,
			agentpg_instance_tools,
			agentpg_instances,
			agentpg_tools,
			agentpg_agents,
			agentpg_leader
		RESTART IDENTITY CASCADE
	`)
	if err != nil {
		t.Fatalf("reset database: %v", err)
	}
}

// testClientConfig builds a client config pointed at the fake batch service
// with short worker intervals so tests converge quickly.
func testClientConfig(fakeURL, instanceID string) *ClientConfig {
	return &ClientConfig{
		APIKey:                     "test-key",
		BaseURL:                    fakeURL,
		ID:                         instanceID,
		Name:                       instanceID,
		MaxConcurrentRuns:          50,
		MaxConcurrentStreamingRuns: 20,
		MaxConcurrentTools:         100,
		BatchPollInterval:          50 * time.Millisecond,
		RunPollInterval:            25 * time.Millisecond,
		ToolPollInterval:           25 * time.Millisecond,
		HeartbeatInterval:          100 * time.Millisecond,
		LeaderTTL:                  2 * time.Second,
		StuckRunTimeout:            5 * time.Minute,
		InstanceTTL:                30 * time.Second,
		CleanupInterval:            10 * time.Second,
		RunRescueConfig: &RunRescueConfig{
			RescueInterval:    50 * time.Millisecond,
			RescueTimeout:     250 * time.Millisecond,
			MaxRescueAttempts: 3,
		},
	}
}

// startTestClient builds and starts a client against the given pool/fake.
func startTestClient(t *testing.T, pool *pgxpool.Pool, fakeURL, instanceID string) *Client[pgx.Tx] {
	t.Helper()
	return startTestClientWithConfig(t, pool, testClientConfig(fakeURL, instanceID))
}

// startTestClientNoRescue starts a client whose background rescuer never fires
// during a test (30s timeout on a freshly created run). Tests that exercise
// rescue drive the store functions explicitly for deterministic timing, which
// also makes them independent of race-detector scheduling slowdown.
func startTestClientNoRescue(t *testing.T, pool *pgxpool.Pool, fakeURL, instanceID string) *Client[pgx.Tx] {
	t.Helper()
	cfg := testClientConfig(fakeURL, instanceID)
	cfg.RunRescueConfig = &RunRescueConfig{
		RescueInterval:    100 * time.Millisecond,
		RescueTimeout:     30 * time.Second,
		MaxRescueAttempts: 3,
	}
	return startTestClientWithConfig(t, pool, cfg)
}

// startTestClientWithConfig starts a client with a caller-supplied config.
func startTestClientWithConfig(t *testing.T, pool *pgxpool.Pool, cfg *ClientConfig) *Client[pgx.Tx] {
	t.Helper()
	drv := pgxv5.New(pool)
	client, err := NewClient[pgx.Tx](drv, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("start client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Stop(context.Background())
	})
	return client
}

// createTestAgent inserts a minimal agent directly through the store.
func createTestAgent(t *testing.T, client *Client[pgx.Tx], name string) uuid.UUID {
	t.Helper()
	agent, err := client.CreateAgent(context.Background(), &AgentDefinition{
		Name:         name,
		Model:        "claude-fake",
		SystemPrompt: "test",
	})
	if err != nil {
		t.Fatalf("create agent: %v", err)
	}
	return agent.ID
}

// waitForRunState polls until the run reaches one of the wanted states or the
// deadline expires.
func waitForRunState(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID, timeout time.Duration, states ...string) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if state := runState(t, pool, runID); containsString(states, state) {
			return state
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("run %s did not reach %v within %s (current=%s)",
		runID, states, timeout, runState(t, pool, runID))
	return ""
}

func runState(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) string {
	t.Helper()
	var state string
	if err := pool.QueryRow(context.Background(),
		"SELECT state FROM agentpg_runs WHERE id = $1", runID,
	).Scan(&state); err != nil {
		t.Fatalf("read run state: %v", err)
	}
	return state
}

// countAssistantMessages returns how many assistant messages exist for a run.
func countAssistantMessages(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM agentpg_messages WHERE run_id = $1 AND role = 'assistant'", runID,
	).Scan(&n); err != nil {
		t.Fatalf("count assistant messages: %v", err)
	}
	return n
}

// countUserMessages returns how many user messages exist for a run.
func countUserMessages(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM agentpg_messages WHERE run_id = $1 AND role = 'user'", runID,
	).Scan(&n); err != nil {
		t.Fatalf("count user messages: %v", err)
	}
	return n
}

// countInFlightBatches returns the number of iterations for the run that still
// reference an in-progress batch.
func countInFlightBatches(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT COUNT(*) FROM agentpg_iterations
		WHERE run_id = $1 AND batch_id IS NOT NULL AND batch_status = 'in_progress'
	`, runID).Scan(&n); err != nil {
		t.Fatalf("count in-flight batches: %v", err)
	}
	return n
}

// batchCountByRun returns how many distinct batch_ids were ever persisted for
// a run (used to assert no duplicate submissions after rescue).
func batchCountByRun(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT COUNT(DISTINCT batch_id) FROM agentpg_iterations
		WHERE run_id = $1 AND batch_id IS NOT NULL
	`, runID).Scan(&n); err != nil {
		t.Fatalf("count batches: %v", err)
	}
	return n
}

func containsString(xs []string, v string) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

func uniqueInstanceID(prefix string) string {
	return fmt.Sprintf("%s-%s", prefix, uuid.NewString()[:8])
}
