package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/siddontang/go-log/log"
	"github.com/urfave/cli/v2"
	"github.com/vnvo/prensio/pipeline"
)

func main() {

	app := &cli.App{
		Name:        "prensio",
		HelpName:    "prensio",
		Usage:       "a CDC tool for mysql and kafka with flexible transfomations",
		Description: "a change data capture tool for mysql and kafka. It can apply a user supplied transformer logic on each event.",
		Commands: []*cli.Command{
			{
				Name:  "run",
				Usage: "start the cdc pipeline(s) using provided configurations",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "conf",
						Value:   "/etc/prensio/default-pipeline.toml",
						Aliases: []string{"c"},
						EnvVars: []string{"PRENSIO_PIPELINE_CONF"},
						Usage:   "configuration `FILE` or directory of .toml files for the pipeline(s)",
					},
				},
				Action: func(cCtx *cli.Context) error {
					cfgPath := cCtx.String("conf")
					log.Infof("conf: %s", cfgPath)
					code := run(cfgPath)
					return cli.Exit("", code)
				},
			},
		},
	}

	if err := app.Run(os.Args); err != nil {
		// cli.Exit(code) carries the process exit code and is handled here
		// (HandleExitCoder calls os.Exit); any other error is a real failure.
		cli.HandleExitCoder(err)
		log.Errorf("prensio exited with error: %v", err)
		os.Exit(1)
	}
}

// run builds the manager, wires termination signals to a graceful manager
// stop, and returns the process exit code: 0 for a clean signal-driven
// shutdown (or all pipelines stopping without failure), 1 when one or more
// pipelines terminated with a terminal error.
func run(cfgPath string) int {
	initLogger()

	pm, err := pipeline.NewPipelineManager(cfgPath)
	if err != nil {
		log.Errorf("failed to create pipeline manager: %v", err)
		return 2
	}

	// Ctrl+C / SIGTERM (and the Windows interrupt equivalent) trigger the
	// same graceful path: cancel root context, stop every pipeline, release
	// MySQL/Kafka/state connections and let all goroutines exit.
	sigCtx, stopSignals := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	go func() {
		<-sigCtx.Done()
		log.Info("termination signal received; stopping all pipelines")
		pm.Stop()
	}()

	if err := pm.Start(); err != nil {
		log.Errorf("pipeline manager stopped with failure: %v", err)
		// Make sure resources are released even if Start returned via the
		// failure path (each pipeline already tears itself down on terminal
		// failure; Stop is a no-op-ish safety net for any remaining ones).
		pm.Stop()
		return 1
	}

	log.Info("prensio finished and exited cleanly")
	return 0
}

func initLogger() {
	logLevel, ok := os.LookupEnv("LOG_LEVEL")
	if !ok {
		// Default to info: the per-event debug traces (including per-column
		// logging) must not dominate the hot path or flood stdout in
		// production. Set LOG_LEVEL=debug for troubleshooting.
		logLevel = "info"
	}

	log.SetLevelByName(logLevel)
}
