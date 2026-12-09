package pipeline

import (
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestPrensioShutdownLive is an optional, environment-gated integration check that
// drives the real PipelineManager against a live MySQL+Kafka environment
// (configuration directory supplied via PRENSIO_SHUTDOWN_CFG). It verifies
// that Stop() returns, Start() reports a clean shutdown, and no pipeline
// goroutines survive after all connections are closed.
//
// It is skipped unless PRENSIO_SHUTDOWN_LIVE=1, so the default
// `go test ./...` / `go test -race ./pipeline/...` runs never require the
// external environment.
func TestPrensioShutdownLive(t *testing.T) {
	if os.Getenv("PRENSIO_SHUTDOWN_LIVE") != "1" {
		t.Skip("set PRENSIO_SHUTDOWN_LIVE=1 and PRENSIO_SHUTDOWN_CFG=<dir> to run the live shutdown check")
	}
	cfgDir := os.Getenv("PRENSIO_SHUTDOWN_CFG")
	if cfgDir == "" {
		t.Fatal("PRENSIO_SHUTDOWN_CFG must point at a directory of .toml configs")
	}

	pm, err := NewPipelineManager(cfgDir)
	if err != nil {
		t.Fatalf("NewPipelineManager: %v", err)
	}

	startErr := make(chan error, 1)
	go func() {
		startErr <- pm.Start()
	}()

	// Wait for at least one pipeline to reach Running with its goroutines up.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pm.mu.Lock()
		n := len(pm.pipelines)
		running := 0
		for _, p := range pm.pipelines {
			if p.Status() == StatusRunning {
				running++
			}
		}
		pm.mu.Unlock()
		if n > 0 && running == n {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	pm.mu.Lock()
	if len(pm.pipelines) == 0 {
		pm.mu.Unlock()
		t.Fatal("manager started no pipelines")
	}
	t.Logf("manager running %d pipeline(s); NumGoroutine=%d", len(pm.pipelines), runtime.NumGoroutine())
	pm.mu.Unlock()

	// Let the pipelines establish connections and process any backlog.
	time.Sleep(8 * time.Second)

	stopDone := make(chan struct{})
	go func() {
		pm.Stop()
		close(stopDone)
	}()
	select {
	case <-stopDone:
		t.Log("pm.Stop() returned")
	case <-time.After(45 * time.Second):
		t.Fatal("pm.Stop() did not return within 45s")
	}

	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("pm.Start() returned error after Stop: %v", err)
		}
		t.Log("pm.Start() returned nil (clean shutdown)")
	case <-time.After(10 * time.Second):
		t.Fatal("pm.Start() did not return after Stop")
	}

	// Give deferred goroutine teardown a moment, then scan all stacks for
	// surviving pipeline lifecycle frames.
	time.Sleep(2 * time.Second)
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])

	leakMarkers := []string{
		"pipeline.(*CDCPipeline).Run",
		"pipeline.(*CDCPipeline).processEvents",
		"pipeline.(*CDCPipeline).teardown",
		"mysql_source.(*MySQLBinlogSource).Run",
		"canal.(*Canal).runSyncBinlog",
		"pipeline.(*PipelineManager).Start",
	}
	for _, marker := range leakMarkers {
		if strings.Contains(stacks, marker) {
			t.Errorf("leaked pipeline goroutine frame %q found in runtime stacks:\n%s", marker, stacks)
		}
	}
	t.Logf("after shutdown NumGoroutine=%d (stack dump %d bytes)", runtime.NumGoroutine(), n)
}
