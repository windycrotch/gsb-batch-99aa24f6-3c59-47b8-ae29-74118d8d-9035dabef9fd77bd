// Command engine is the KaflowSQL real-time join service. It loads pipeline
// definitions, wires the Kafka sources/sink to the crash-consistent join
// runtime (pkg/join via pkg/engine facade) and runs the ordered lifecycle:
//
//	start:  load plan/state/schema/producer -> open durable WAL -> start
//	        per-topic runners -> health becomes healthy;
//	stop:   on SIGINT/SIGTERM the health probe flips to unhealthy FIRST, then
//	        new events are stopped (context cancel), in-flight batches finish,
//	        pending outputs are drained/acked, and state/producer/consumer
//	        resources close. A 5s watchdog guarantees process exit within the
//	        acceptance budget.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/siqueiraa/KaflowSQL/pkg/config"
	"github.com/siqueiraa/KaflowSQL/pkg/duck"
	"github.com/siqueiraa/KaflowSQL/pkg/engine"
	"github.com/siqueiraa/KaflowSQL/pkg/join"
	"github.com/siqueiraa/KaflowSQL/pkg/kafka"
	"github.com/siqueiraa/KaflowSQL/pkg/pipeline"
	"github.com/siqueiraa/KaflowSQL/pkg/state"
	"github.com/siqueiraa/KaflowSQL/pkg/transport/kafka"
)

const (
	defaultDirMode     = 0o755
	shutdownBudget     = 5 * time.Second
	shutdownDrainWait  = 3500 * time.Millisecond
	healthShutdownWait = 500 * time.Millisecond
	defaultHealthAddr  = ":8080"
)

// healthState is the process-wide probe state shared by all pipelines.
type healthState struct {
	status atomic.Int32 // 0 starting, 1 healthy, 2 draining
}

func (h *healthState) handler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if h.status.Load() == 1 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"healthy"}`))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	state := "starting"
	if h.status.Load() == 2 {
		state = "draining"
	}
	_, _ = fmt.Fprintf(w, `{"status":%q}`, state)
}

func (h *healthState) markHealthy() { h.status.Store(1) }
func (h *healthState) beginDrain()  { h.status.Store(2) }

// managedPipeline holds everything that must be stopped for one pipeline.
type managedPipeline struct {
	name      string
	topics    []string
	eng       *engine.Engine
	runners   []*join.Runner
	consumers []*kafka.Consumer
	producer  *kafka.Producer
	state     *state.RocksDBState
	duck      *duck.DBEngine
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Println("[Engine] Starting KaflowSQL join service...")

	cfg := loadConfig()

	pipelines, err := loadPipelines("pipelines")
	if err != nil {
		log.Fatalf("[Engine] Failed to load pipelines: %v", err)
	}
	if len(pipelines) == 0 {
		log.Fatalf("[Engine] No pipeline YAML files found under pipelines/")
	}
	log.Printf("[Engine] Loaded %d pipeline(s)", len(pipelines))

	rootCtx, cancelRoot := context.WithCancel(context.Background())
	defer cancelRoot()

	health := &healthState{}
	healthSrv := startHealthServer(envOr("HEALTH_ADDR", defaultHealthAddr), health.handler)

	var managed []*managedPipeline
	for i := range pipelines {
		p := &pipelines[i]
		mp, err := startPipeline(rootCtx, p, &cfg)
		if err != nil {
			log.Fatalf("[Engine] Pipeline %s failed to start: %v", p.Name, err)
		}
		managed = append(managed, mp)
		log.Printf("[Engine] Pipeline %s is running (topics=%v)", p.Name, mp.topics)
	}
	health.markHealthy()
	log.Printf("[Engine] All pipelines healthy; health endpoint on %s/healthz", envOr("HEALTH_ADDR", defaultHealthAddr))

	// ---- termination handling: ordered shutdown within 5s ----------------
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	signalAt := time.Now()
	log.Printf("[Engine] Received signal %v; beginning ordered shutdown", sig)

	// 1) Health becomes unhealthy immediately — before any drain work.
	health.beginDrain()
	for _, mp := range managed {
		mp.eng.Runtime().BeginDrain()
	}

	// Hard backstop: never let the process exceed the 5s exit budget.
	watchdog := time.AfterFunc(shutdownBudget, func() {
		log.Printf("[Engine] shutdown exceeded %v; forcing exit", shutdownBudget)
		os.Exit(1)
	})
	defer watchdog.Stop()

	// 2) Stop accepting new events: cancel source reads / runner loops.
	cancelRoot()

	// 3) Drain in-flight batches, flush pending outputs, close sources.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), shutdownDrainWait)
	defer stopCancel()
	var wg sync.WaitGroup
	for _, mp := range managed {
		wg.Add(1)
		go func(mp *managedPipeline) {
			defer wg.Done()
			mp.shutdown(stopCtx)
		}(mp)
	}
	wg.Wait()

	// 4) Close HTTP server.
	shutdownHTTP(healthSrv)

	elapsed := time.Since(signalAt)
	log.Printf("[Engine] Shutdown complete in %v (budget %v)", elapsed, shutdownBudget)
	if elapsed > shutdownBudget {
		os.Exit(1)
	}
}

// loadConfig resolves CONFIG_PATH (default config.yaml); when the default file
// is absent it falls back to built-in local defaults so the binary can start
// for local verification without a mounted config.
func loadConfig() config.AppConfig {
	path := envOr("CONFIG_PATH", "config.yaml")
	if _, err := os.Stat(path); err != nil {
		if path == "config.yaml" {
			log.Printf("[Config] %s not found; using built-in defaults (Kafka localhost:9092, JSON)", path)
			return defaultConfig()
		}
		log.Fatalf("[Config] config file not found: %s", path)
	}
	return config.Load(path)
}

func defaultConfig() config.AppConfig {
	cfg := config.AppConfig{}
	cfg.Kafka.Brokers = []string{"localhost:9092"}
	cfg.Kafka.SchemaRegistry = "http://localhost:8081"
	cfg.Kafka.UseAvro = false
	cfg.State.TTL = time.Hour
	cfg.State.RocksDB.Path = filepath.Join(".state", "rocksdb")
	cfg.State.RocksDB.Checkpoint.Enabled = false
	cfg.Emitter.Interval = time.Second
	return cfg
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func startHealthServer(addr string, handler http.HandlerFunc) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", handler)
	mux.HandleFunc("/readyz", handler)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[Health] server on %s stopped: %v", addr, err)
		}
	}()
	return srv
}

func shutdownHTTP(srv *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), healthShutdownWait)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

// startPipeline wires one pipeline definition into the running service.
func startPipeline(ctx context.Context, p *pipeline.Pipeline, cfg *config.AppConfig) (*managedPipeline, error) {
	plan, err := pipeline.NewQueryPlan(p.Query)
	if err != nil {
		return nil, fmt.Errorf("parse query: %w", err)
	}
	p.Query = plan.SQL

	ttlByTopic, slowDims, fastDims := configurePipelineSettings(p, plan)
	stateManager := initializeStateManager(p.Name, cfg, ttlByTopic)
	schemaManager, duckEngine := initializeComponents(p.Name)
	srClient := setupSchemaRegistry(ctx, cfg, plan, schemaManager, duckEngine, p)

	producer, err := kafka.NewProducer(ctx, cfg.Kafka)
	if err != nil {
		_ = stateManager.Close()
		return nil, fmt.Errorf("create producer: %w", err)
	}

	buffer := duck.NewBuffer(p.Name)
	eng, err := engine.NewEngine(
		*p, plan, stateManager, buffer, schemaManager, duckEngine,
		producer, plan.Tables, slowDims, fastDims, srClient,
	)
	if err != nil {
		_ = producer.Close()
		_ = stateManager.Close()
		return nil, err
	}

	mp := &managedPipeline{
		name:     p.Name,
		topics:   append([]string(nil), plan.Tables...),
		eng:      eng,
		producer: producer,
		state:    stateManager,
		duck:     duckEngine,
	}

	// One consumer + runner per input topic. The WAL checkpoint is the
	// authoritative seek position on rebalance; the Kafka group commit is a
	// secondary progress marker.
	for _, topic := range plan.Tables {
		groupID := p.Name + "-" + sanitizeGroup(topic)
		reader := kafka.NewConsumer(
			ctx,
			cfg.Kafka.Brokers,
			topic,
			groupID,
			cfg.Kafka,
			stateManager,
		)
		reader.SetOffsetResolver(eng.Runtime().NextOffset)
		src := kafkatransport.NewSource(reader, topic)
		runner := join.NewRunner(
			eng.Runtime(), src,
			join.WithBatchSize(100),
			join.WithBatchWait(10*time.Millisecond),
		)
		mp.consumers = append(mp.consumers, reader)
		mp.runners = append(mp.runners, runner)

		go func(r *join.Runner, t string) {
			if err := r.Run(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[Kafka] runner for %s exited: %v", t, err)
			}
		}(runner, topic)
	}
	return mp, nil
}

// shutdown runs the ordered resource teardown for one pipeline.
func (mp *managedPipeline) shutdown(ctx context.Context) {
	for _, r := range mp.runners {
		// Drain waits for the Run loop, flushes pending outputs and closes
		// the source consumer.
		_ = r.Drain(ctx)
	}
	if mp.eng != nil {
		_ = mp.eng.Close()
	}
	if mp.producer != nil {
		// Flush/close the downstream writer (bounded by the process watchdog).
		if err := mp.producer.Close(); err != nil {
			log.Printf("[Engine] producer close for %s: %v", mp.name, err)
		}
	}
	if mp.state != nil {
		if err := mp.state.Close(); err != nil {
			log.Printf("[State] close for %s: %v", mp.name, err)
		}
	}
	if mp.duck != nil {
		_ = mp.duck.Cleanup()
	}
	log.Printf("[Engine] pipeline %s resources closed", mp.name)
}

func sanitizeGroup(topic string) string {
	r := strings.NewReplacer(".", "_", "/", "_", "-", "_")
	return r.Replace(topic)
}
