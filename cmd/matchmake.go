package cmd

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/tengen-io/server/matchmake"
)

func init() {
	rootCmd.AddCommand(matchmakeCmd)
}

var matchmakeCmd = &cobra.Command{
	Use:   "matchmake",
	Short: "runs the tengen.io matchmaker",
	Run: func(cmd *cobra.Command, args []string) {
		runMatchmake()
	},
}

func runMatchmake() {
	stop := make(chan struct{})
	go func() {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
		<-signals
		close(stop)
	}()

	matchmake.Start(stop)
}
