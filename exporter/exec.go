//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package exporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

// processWaitDelay bounds how long a canceled or timed-out child process may
// linger after its context expired before the runtime reaps it by force.  It
// exists to guarantee that slow or hung conntrack invocations cannot leak
// processes (and therefore memory) when scrapes are canceled en masse during
// shutdown or client disconnects.
const processWaitDelay = 2 * time.Second

// killProcess is the exec.Cmd.Cancel hook.  It force-terminates the conntrack
// process immediately when its context is canceled (client gone, scrape
// deadline or shutdown budget exhausted).  Kill is a direct system call with
// no helper process in between, so cancellation latency stays bounded and
// predictable even when many scrapes are canceled simultaneously.  Both the
// real conntrack-tools binary and the local test mock are leaf processes, so
// killing the process itself is sufficient; Cmd.WaitDelay backstops any
// process that somehow fails to die.
func killProcess(cmd *exec.Cmd) func() error {
	return func() error {
		if cmd.Process == nil {
			return nil
		}

		return cmd.Process.Kill()
	}
}

// newConntrackCmd builds the conntrack tool invocation for args with the
// platform-specific kill behavior attached.  The returned command has not been
// started.
func newConntrackCmd(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "conntrack", args...)

	cmd.Cancel = killProcess(cmd)

	// WaitDelay makes exec.Cmd force-kill the process and close pipes if the
	// context is done but the process ignores termination, so a wedged tool can
	// never outlive the scrape that spawned it.
	cmd.WaitDelay = processWaitDelay

	return cmd
}

// runConntrack invokes the conntrack tool once, requesting both the per-CPU
// statistics and the current entry count.  The real conntrack-tools binary
// accumulates every requested operation in a single invocation and prints the
// count as its final plain-integer line, so one process (and one namespace
// switch) per scrape is enough.  This halves process-creation pressure, which
// is the dominant cost when many Prometheus instances scrape concurrently.
func runConntrack(ctx context.Context) ([]byte, error) {
	output, err := newConntrackCmd(ctx, "--stats", "--count").Output()
	if err != nil {
		return nil, fmt.Errorf(
			"error running the conntrack command with --stats --count: %w",
			withStderr(err),
		)
	}

	return output, nil
}

func withStderr(err error) error {
	var exitErr *exec.ExitError

	if errors.As(err, &exitErr) {
		if stderr := bytes.TrimSpace(exitErr.Stderr); len(stderr) > 0 {
			return fmt.Errorf("%w: %s", err, stderr)
		}
	}

	return err
}
