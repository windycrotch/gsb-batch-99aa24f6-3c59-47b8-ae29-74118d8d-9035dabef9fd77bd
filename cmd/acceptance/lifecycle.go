package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
)

// runLifecycle starts the real Runner + health HTTP server over the in-memory
// broker and blocks until SIGINT/SIGTERM. It performs the same ordered
// shutdown as cmd/engine and prints the signal->exit latency, exiting non-zero
// if the 5s budget is exceeded. A script can start it, curl /healthz, send a
// signal and measure process exit.
func runLifecycle(args []string) error {
	fs := flag.NewFlagSet("lifecycle", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:18080", "health listen address")
	dir := fs.String("dir", "", "state directory (default: temp dir)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	stateDir := *dir
	if stateDir == "" {
		d, err := os.MkdirTemp("", "kaflow-lifecycle-*")
		if err != nil {
			return err
		}
		stateDir = d
	}
	walPath := filepath.Join(stateDir, "join.wal")

	broker := join.NewBroker()
	broker.CreateTopic(join.SampleEventsTopic, 1)
	broker.CreateTopic(join.SampleProfilesTopic, 1)
	sink := join.NewMemorySink()
	rt, err := join.NewRuntime(join.Config{Plan: join.SamplePlan(), WALPath: walPath, Sink: sink})
	if err != nil {
		return err
	}

	mux := healthMux(rt)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "health server: %v\n", err)
		}
	}()

	// Seed one persisted profile and a small stream so the process has state.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := rt.ProcessBatch(ctx, []join.Event{{
		Topic: join.SampleProfilesTopic, Partition: 0, Offset: 0, Time: time.Now(),
		Data: map[string]any{"user_id": "u-life", "plan": "pro", "name": "Life"},
	}}); err != nil {
		return err
	}
	src := join.NewBrokerSource(broker, join.SampleEventsTopic, 0, 0)
	runner := join.NewRunner(rt, src, join.WithBatchSize(64), join.WithBatchWait(5*time.Millisecond))
	go func() { _ = runner.Run(ctx) }()

	// Optional load generator: push events for u-life continuously.
	go func() {
		i := 0
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				broker.ProducePartition(join.SampleEventsTopic, 0, "u-life",
					map[string]any{"user_id": "u-life", "i": i}, time.Now())
				i++
			}
		}
	}()

	// Wait for the health server to accept connections.
	deadline := time.Now().Add(2 * time.Second)
	for httpGet("http://"+*addr+"/healthz") == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	rt.MarkHealthy()
	fmt.Printf("LIFECYCLE READY health=http://%s/healthz state=%s sink_outputs=%d\n", *addr, walPath, sink.Count())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	signalAt := time.Now()
	fmt.Printf("received signal %v at %v; beginning ordered shutdown\n", sig, signalAt.Format(time.RFC3339Nano))

	// 1) Health turns unhealthy immediately.
	rt.BeginDrain()
	if code := httpGet("http://" + *addr + "/healthz"); code != http.StatusServiceUnavailable {
		fmt.Printf("WARNING: health after drain = %d (want 503)\n", code)
	}

	// Hard watchdog: never exceed the 5s exit budget.
	watchdog := time.AfterFunc(5*time.Second, func() {
		fmt.Fprintln(os.Stderr, "shutdown exceeded 5s budget; forcing exit")
		os.Exit(1)
	})
	defer watchdog.Stop()

	// 2) Stop receiving new events and finish the in-flight batch.
	cancel()
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer stopCancel()
	if err := runner.Drain(stopCtx); err != nil {
		fmt.Fprintf(os.Stderr, "drain error: %v\n", err)
	}
	// 3) Persist/close state and resources.
	if err := rt.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "runtime close: %v\n", err)
	}
	shutdownCtx, sc := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer sc()
	_ = srv.Shutdown(shutdownCtx)

	elapsed := time.Since(signalAt)
	fmt.Printf("SHUTDOWN COMPLETE signal->exit=%v (budget 5s) outputs=%d\n", elapsed, sink.Count())
	if elapsed > 5*time.Second {
		return fmt.Errorf("shutdown took %v", elapsed)
	}
	return nil
}
