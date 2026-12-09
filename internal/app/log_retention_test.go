package app

import (
	"context"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/store"
)

func TestLogRetentionAppliesUpdatedSettings(t *testing.T) {
	a, _ := newConfigTestApp(t)
	now := time.Now()
	for _, entry := range []store.LogEntry{
		{TS: now.Add(-72 * time.Hour), Prompt: "expired"},
		{TS: now.Add(-24 * time.Hour), Prompt: "retained"},
	} {
		if err := a.Store.LogRequest(t.Context(), entry); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.runLogRetention(ctx)
	}()
	defer func() { cancel(); <-done }()
	if err := a.Cfg.Update(func(cfg *config.Config) error { cfg.LogRetentionDays = 2; return nil }); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		rows, total, err := a.Store.QueryLog(ctx, store.LogFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if total == 1 && len(rows) == 1 && rows[0].Prompt == "retained" {
			return
		}
	}
	t.Fatal("automatic retention did not remove the expired record")
}
