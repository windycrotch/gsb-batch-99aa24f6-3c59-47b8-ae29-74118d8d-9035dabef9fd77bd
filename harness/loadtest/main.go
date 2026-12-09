// Command loadtest is the reproducible acceptance harness for PgGate.
//
// Subcommands:
//
//	mock  Run a mock PostgreSQL backend (with a small stats HTTP endpoint).
//	load  Run the 200-client x 500-round mixed workload against a PgGate.
//	e2e   One-shot acceptance: start mock backends in-process, build and run
//	      the real pggate binary, execute the full acceptance scenario
//	      (steady ratio/latency, replica kill convergence, leak check,
//	      recovery, SET/RESET pinning) and print a verdict.
//
// The harness uses only the Go standard library for its own protocol code;
// the e2e orchestrator additionally links the repository's internal/testpg
// mock package.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "mock":
		err = runMock(args)
	case "load":
		err = runLoad(args)
	case "e2e":
		err = runE2E(args)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `PgGate acceptance harness

Usage:
  go run ./harness/loadtest <mock|load|e2e> [flags]

Run "go run ./harness/loadtest e2e -h" for the one-shot acceptance test.
`)
}
