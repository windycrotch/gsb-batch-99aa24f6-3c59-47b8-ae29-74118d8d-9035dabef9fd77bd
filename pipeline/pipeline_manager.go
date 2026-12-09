package pipeline

import (
	"context"
	"runtime/debug"
	"sync"
	"time"

	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
)

// PipelineManager owns the set of independent pipelines loaded from a
// configuration directory. Each pipeline runs in its own goroutine with its
// own lifecycle context and WaitGroup accounting: a terminal failure or panic
// in one pipeline only stops that pipeline; the others keep delivering.
//
// Start blocks until every pipeline Run goroutine has exited (either because
// all pipelines failed on their own or because Stop canceled the root
// context). Stop triggers a graceful shutdown of all pipelines and waits for
// their goroutines and connections to be released.
type PipelineManager struct {
	pipelines []*CDCPipeline
	cdcConfs  []config.CDCConfig

	wg     sync.WaitGroup
	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
}

func NewPipelineManager(confPath string) (*PipelineManager, error) {
	// iterate over confPath, find any toml file and create a pipeline for each one
	log.Infof("loading cfg files from '%s'", confPath)
	cdcConfs, err := config.NewCDCConfigList(confPath)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())

	pm := &PipelineManager{
		pipelines: make([]*CDCPipeline, 0),
		cdcConfs:  cdcConfs,
		ctx:       ctx,
		cancel:    cancel,
	}

	return pm, nil
}

// Start creates and runs all configured pipelines and blocks until they have
// all stopped. It returns the first terminal pipeline error when at least one
// pipeline failed on its own; a signal-driven Stop results in a nil error.
func (pm *PipelineManager) Start() error {
	for i := range pm.cdcConfs {
		pm.startNewPipeline(pm.cdcConfs[i])
	}

	log.Infof("pipeline(s) creation finished successfully; count=%d", len(pm.cdcConfs))

	pm.wg.Wait()

	pm.mu.Lock()
	pipelines := make([]*CDCPipeline, len(pm.pipelines))
	copy(pipelines, pm.pipelines)
	pm.mu.Unlock()

	var firstErr error
	failed := 0
	for _, p := range pipelines {
		if p.Status() == StatusFailed {
			failed++
			if firstErr == nil {
				firstErr = p.Err()
			}
		}
	}

	if failed > 0 {
		log.Errorf("pipeline manager exiting: %d/%d pipeline(s) stopped with a terminal failure",
			failed, len(pipelines))
		return firstErr
	}

	log.Info("all pipelines stopped cleanly")
	return nil
}

// Stop requests graceful shutdown of every pipeline and waits (bounded) for
// the manager's Run goroutines to finish. Safe to call from a signal handler.
func (pm *PipelineManager) Stop() {
	log.Info("pipeline manager shutdown requested")
	pm.cancel()

	pm.mu.Lock()
	pipelines := make([]*CDCPipeline, len(pm.pipelines))
	copy(pipelines, pm.pipelines)
	pm.mu.Unlock()

	for _, p := range pipelines {
		p.Close()
	}

	done := make(chan struct{})
	go func() {
		pm.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info("pipeline manager stopped: all pipeline goroutines exited")
	case <-time.After(shutdownWait + 10*time.Second):
		log.Error("pipeline manager stop timed out waiting for pipeline goroutines")
	}
}

func (pm *PipelineManager) startNewPipeline(conf config.CDCConfig) {
	name := conf.Mysql.Name
	log.Infof(
		"creating new pipeline for source=%s, sink=%s",
		name, conf.KafkaSink.Name)

	// Construction (e.g. user transform script compilation) can panic for a
	// single bad config; isolate it so sibling pipelines still start.
	var newPipeline CDCPipeline
	func() {
		defer func() {
			if r := recover(); r != nil {
				log.Errorf("[%s] pipeline construction panicked: %v\n%s", name, r, debug.Stack())
			}
		}()
		// NewCDCPipeline keeps the historical value-returning API; take the
		// address of the local copy so the manager owns a stable pointer.
		newPipeline = NewCDCPipeline(name, &conf)
	}()

	// A construction panic leaves the zero value behind; detect it via the
	// nil lifecycle context created by newCDCPipeline.
	if newPipeline.ctx == nil {
		log.Errorf("[%s] pipeline could not be constructed; skipping, other pipelines continue", name)
		return
	}

	if err := newPipeline.Init(); err != nil {
		log.Errorf("[%s] pipeline initialization failed: %v; skipping this pipeline, others continue",
			name, err)
		newPipeline.Close()
		return
	}

	pm.mu.Lock()
	pm.pipelines = append(pm.pipelines, &newPipeline)
	pm.mu.Unlock()

	pm.wg.Add(1)
	go func() {
		defer pm.wg.Done()
		defer func() {
			if r := recover(); r != nil {
				// Last-resort isolation: an unexpected panic in one pipeline
				// must never take down the process or the other pipelines.
				log.Errorf("[%s] pipeline run panicked: %v\n%s", name, r, debug.Stack())
				newPipeline.Close()
			}
		}()

		if err := newPipeline.Run(pm.ctx); err != nil {
			log.Errorf("[%s] pipeline run ended with error: %v", name, err)
		}
	}()
}
