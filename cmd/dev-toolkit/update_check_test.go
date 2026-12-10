package main

import (
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/rios0rios0/dev-toolkit/internal/repo"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commandRunBy executes args against a command tree shaped like dev's, which
// cobra completes with its own completion commands, and returns the command
// cobra ran.
func commandRunBy(t *testing.T, args ...string) *cobra.Command {
	t.Helper()
	var ran *cobra.Command
	run := func(*cobra.Command, []string) {}
	root := &cobra.Command{
		Use:              "dev",
		PersistentPreRun: func(command *cobra.Command, _ []string) { ran = command },
		Run:              run,
	}
	root.AddCommand(&cobra.Command{Use: "self-update", Run: run})
	root.AddCommand(&cobra.Command{Use: "version", Run: run})
	repo := &cobra.Command{Use: "repo"}
	repo.AddCommand(&cobra.Command{Use: "clone", Run: run})
	root.AddCommand(repo)
	root.SetArgs(append([]string{}, args...))
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	require.NoError(t, root.Execute())
	require.NotNil(t, ran)
	return ran
}

// invocation spells args out the way a user types them.
func invocation(args []string) string {
	return strings.TrimSpace("dev " + strings.Join(args, " "))
}

func TestChecksForUpdates(t *testing.T) {
	t.Parallel()

	for _, args := range [][]string{{}, {"repo", "clone"}} {
		t.Run("should check for updates when running `"+invocation(args)+"`", func(t *testing.T) {
			t.Parallel()
			// given
			command := commandRunBy(t, args...)

			// when
			checks := checksForUpdates(command)

			// then
			assert.True(t, checks)
		})
	}

	for _, args := range [][]string{
		{"version"},
		{"self-update"},
		{"completion", "bash"},
		{"completion", "zsh"},
		{cobra.ShellCompRequestCmd, ""},
		{cobra.ShellCompNoDescRequestCmd, ""},
	} {
		t.Run("should not check for updates when running `"+invocation(args)+"`", func(t *testing.T) {
			t.Parallel()
			// given
			command := commandRunBy(t, args...)

			// when
			checks := checksForUpdates(command)

			// then
			assert.False(t, checks)
		})
	}
}

func TestWorktreeExitCode(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name string
		err  error
		want int
	}{
		{name: "should use 1 for a partial failure", err: repo.ErrWorktreePartial, want: 1},
		{name: "should use 2 when the user aborted", err: repo.ErrWorktreeAborted, want: 2},
		{name: "should use 2 when the abort is wrapped", err: fmt.Errorf("cleanup: %w", repo.ErrWorktreeAborted), want: 2},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// given
			err := tc.err

			// when
			code := worktreeExitCode(err)

			// then
			assert.Equal(t, tc.want, code)
			assert.NotEqual(t, 0, code, "a non-nil cleanup outcome must never look like success")
		})
	}
}
