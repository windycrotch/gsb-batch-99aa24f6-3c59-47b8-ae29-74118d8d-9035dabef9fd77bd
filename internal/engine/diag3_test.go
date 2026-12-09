package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"freud/internal/db"
)

func TestDiagSettle(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	wf, _ := buildFanoutTree(t, tmpDir, 20)
	store, _ := db.Open(filepath.Join(tmpDir, "d.db"))
	defer store.Close()
	f, _ := os.Create(filepath.Join(os.Getenv("DIAG_OUT"), "log.txt"))
	defer f.Close()
	for i := 0; i < 5; i++ {
		br := newBlockingAbortRunner()
		eng := newFanoutEngine(store, tmpDir, flowsDir, br)
		runID, doneCh, _ := eng.StartAsync(context.Background(), wf)
		br.waitForTasks(t, "root_hold", "branch_hold", "leaf_hold")
		ks := time.Now()
		_ = eng.Kill(runID)
		fmt.Fprintf(f, "iter=%d kill=%s\n", i, time.Since(ks).Round(time.Millisecond))
		select {
		case <-doneCh:
			fmt.Fprintf(f, "iter=%d settled total=%s\n", i, time.Since(ks).Round(time.Millisecond))
		case <-time.After(10 * time.Second):
			fmt.Fprintf(f, "iter=%d TIMEOUT total=%s\n", i, time.Since(ks).Round(time.Millisecond))
		}
		f.Sync()
		eng.Wait()
	}
}
