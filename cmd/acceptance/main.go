// Command acceptance is a black-box verification harness for the expose
// relay convergence fix. It drives the REAL compiled relay process and REAL
// TCP clients over the documented JSON handshake protocol to reproduce the
// three required timings:
//
//   - functional  : active control disconnect -> immediate 502, queued data
//     channels closed, same-subdomain reconnect within 2s with
//     a full fresh quota and no cross-generation reuse;
//   - heartbeat   : silent control connection hits the idle timeout and runs
//     the same convergence path, then recovers;
//   - contention  : 200 concurrent visitors against a quota of 10; every
//     request succeeds with a unique echo, P95/P99 budgets and
//     backend concurrency bounded by the quota;
//   - endurance   : 50 register/disconnect/reconnect loops; recovery 100%, no
//     zombie subdomain, relay resident-set growth <= 8 MiB;
//   - shutdown    : real termination signal (CTRL_BREAK on Windows, SIGTERM
//     elsewhere) completes listener close and connection
//     cleanup;
//   - smoke       : the actual `expose tunnel` client binary forwarding to a
//     real local HTTP backend through the real relay.
//
// By default the harness builds ./cmd/expose itself; pass --binary to use a
// prebuilt binary. Exit code is non-zero if any check fails.
package main

import (
	"flag"
	"fmt"
	"os"
	"sync"
	"time"
)

type reporter struct {
	mu       sync.Mutex
	checks   int
	failures []string
	section  string
}

func (r *reporter) Section(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.section = name
	fmt.Printf("\n========== %s ==========\n", name)
}

func (r *reporter) Check(ok bool, format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks++
	msg := fmt.Sprintf(format, args...)
	if ok {
		fmt.Printf("  PASS  %s\n", msg)
	} else {
		fmt.Printf("  FAIL  %s\n", msg)
		r.failures = append(r.failures, r.section+": "+msg)
	}
}

func (r *reporter) Log(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Printf("  ..    "+format+"\n", args...)
}

func (r *reporter) Failf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks++
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("  FAIL  %s\n", msg)
	r.failures = append(r.failures, r.section+": "+msg)
}

func (r *reporter) FailureCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.failures)
}

func (r *reporter) Summary() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Printf("\n========== SUMMARY: %d checks, %d failures ==========\n", r.checks, len(r.failures))
	for _, f := range r.failures {
		fmt.Printf("  - %s\n", f)
	}
	if len(r.failures) == 0 {
		fmt.Println("ALL ACCEPTANCE CHECKS PASSED")
		return 0
	}
	return 1
}

func main() {
	binary := flag.String("binary", os.Getenv("EXPOSE_BINARY"), "path to a prebuilt expose binary (default: build ./cmd/expose)")
	repo := flag.String("repo", ".", "repository root (used for the default go build)")
	mode := flag.String("mode", "all", "one of: all, functional, heartbeat, contention, endurance, shutdown, smoke")
	rounds := flag.Int("rounds", 50, "register/disconnect/reconnect rounds for endurance")
	visitors := flag.Int("visitors", 200, "concurrent visitors for contention")
	quota := flag.Int("quota", 10, "tenant data-channel quota")
	timeout := flag.Duration("scenario-timeout", 60*time.Second, "per-scenario overall timeout")
	omitControlTimeout := flag.Bool("omit-control-timeout", false, "do not pass --control-timeout to the relay (used for baseline comparisons against the pre-fix binary)")
	flag.Parse()

	omitControlTimeoutFlag = *omitControlTimeout

	rep := &reporter{}

	binPath, err := resolveBinary(*binary, *repo)
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve relay binary: %v\n", err)
		os.Exit(2)
	}
	fmt.Printf("Using relay binary: %s\n", binPath)

	modes := []string{*mode}
	if *mode == "all" {
		// Order matters only for log readability; each mode gets a fresh
		// relay process and random ports.
		modes = []string{"smoke", "functional", "heartbeat", "contention", "endurance", "shutdown"}
	}

	var failed bool
	for _, m := range modes {
		done := make(chan struct{})
		go func(m string) {
			defer close(done)
			runMode(m, binPath, *rounds, *visitors, *quota, rep)
		}(m)
		select {
		case <-done:
		case <-time.After(*timeout):
			rep.Failf("mode %s exceeded overall timeout %s", m, *timeout)
			failed = true
		}
		if len(rep.failures) > 0 {
			failed = true
		}
	}

	code := rep.Summary()
	if failed && code == 0 {
		code = 1
	}
	os.Exit(code)
}

// omitControlTimeoutFlag is set from --omit-control-timeout and honored by
// startRelay (used only for baseline comparisons).
var omitControlTimeoutFlag bool

func runMode(mode, bin string, rounds, visitors, quota int, rep *reporter) {
	switch mode {
	case "functional":
		runFunctional(bin, quota, rep)
	case "heartbeat":
		runHeartbeat(bin, quota, rep)
	case "contention":
		runContention(bin, visitors, quota, rep)
	case "endurance":
		runEndurance(bin, rounds, quota, rep)
	case "shutdown":
		runShutdown(bin, quota, rep)
	case "smoke":
		runSmoke(bin, rep)
	default:
		rep.Failf("unknown mode %q", mode)
	}
}
