package repo_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rios0rios0/dev-toolkit/internal/executable"
	"github.com/rios0rios0/dev-toolkit/internal/repo"
	"github.com/rios0rios0/dev-toolkit/internal/testutil/doubles"
)

func TestScanWorktreeRepo(t *testing.T) {
	t.Parallel()

	t.Run("should report a repository whose worktree list fails", func(t *testing.T) {
		t.Parallel()
		// given
		runner := doubles.NewGitRunnerStub().
			WithOutputError([]string{"worktree", "list", "--porcelain"}, "", errors.New("permission denied"))

		// when
		candidates, err := repo.ScanWorktreeRepo("/root/repo", "/root", runner)

		// then
		require.Error(t, err)
		assert.Contains(t, err.Error(), "permission denied")
		assert.Empty(t, candidates)
	})

	t.Run("should report an empty worktree list as a failure", func(t *testing.T) {
		t.Parallel()
		// given a valid repository always lists at least its main worktree
		runner := doubles.NewGitRunnerStub().
			WithOutput([]string{"worktree", "list", "--porcelain"}, "")

		// when
		candidates, err := repo.ScanWorktreeRepo("/root/repo", "/root", runner)

		// then
		require.Error(t, err)
		assert.Empty(t, candidates)
	})

	t.Run("should answer no candidates for a repository with its main worktree only", func(t *testing.T) {
		t.Parallel()
		// given
		runner := worktreeRunner(worktreeEntry("/root/repo", "main"))

		// when
		candidates, err := repo.ScanWorktreeRepo("/root/repo", "/root", runner)

		// then
		require.NoError(t, err)
		assert.Empty(t, candidates)
	})
}

func TestScanAllWorktreesWithErrors(t *testing.T) {
	t.Parallel()

	t.Run("should keep a failing repository in the failures instead of as empty", func(t *testing.T) {
		t.Parallel()
		// given two repositories, one whose git metadata cannot be read
		root := t.TempDir()
		createGitRepo(t, root+"/repo-ok")
		createGitRepo(t, root+"/repo-bad")
		runner := worktreeStateRunner(root+"/repo-ok",
			worktreeEntry(root+"/repo-ok", "main"),
			worktreeEntry(root+"/repo-ok-wt", "feat/x"),
		).WithOutputErrorForDir(root+"/repo-bad", []string{"worktree", "list", "--porcelain"},
			errors.New("permission denied"))

		// when
		scan := repo.ScanAllWorktreesWithErrors([]string{root + "/repo-ok", root + "/repo-bad"}, root, runner)

		// then
		require.Len(t, scan.Failures, 1)
		assert.Equal(t, "repo-bad", scan.Failures[0].Repo)
		assert.Contains(t, scan.Failures[0].Err.Error(), "permission denied")
		assert.Len(t, scan.Candidates, 2)
		assert.Equal(t, "repo-ok", scan.Candidates[0].Repo)
	})

	t.Run("should keep failures empty when every repository answers", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		createGitRepo(t, root+"/repo-ok")
		runner := worktreeStateRunner(root+"/repo-ok",
			worktreeEntry(root+"/repo-ok", "main"),
		)

		// when
		scan := repo.ScanAllWorktreesWithErrors([]string{root + "/repo-ok"}, root, runner)

		// then
		assert.Empty(t, scan.Failures)
		assert.Empty(t, scan.Candidates)
	})
}

func TestVerifyWorktree(t *testing.T) {
	t.Parallel()

	candidate := func(root string) repo.WorktreeCandidate {
		return repo.WorktreeCandidate{
			Repo:     "repo-a",
			RepoPath: root + "/repo-a",
			Worktree: repo.Worktree{Path: root + "/repo-a-wt", Branch: "feat/done"},
			Reason:   repo.WorktreeReasonMerged,
		}
	}

	t.Run("should keep a worktree that became dirty after the scan", func(t *testing.T) {
		t.Parallel()
		// given a scan candidate whose worktree now holds uncommitted work
		root := t.TempDir()
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
			worktreeEntry(root+"/repo-a-wt", "feat/done"),
		).
			WithOutput([]string{"branch", "--merged", "main"}, "* main\n+ feat/done").
			WithOutputForDir(root+"/repo-a-wt", []string{"status", "--porcelain"}, " M main.go")

		// when
		verdict, err := repo.VerifyWorktree(candidate(root), root, runner)

		// then
		require.NoError(t, err)
		assert.True(t, verdict.Keep)
		assert.Equal(t, repo.WorktreeKeepDirty, verdict.Reason)
	})

	t.Run("should treat a worktree that was already removed as gone", func(t *testing.T) {
		t.Parallel()
		// given the registration vanished between scan and judgment
		root := t.TempDir()
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
		)

		// when
		verdict, err := repo.VerifyWorktree(candidate(root), root, runner)

		// then
		require.NoError(t, err)
		assert.True(t, verdict.Gone)
		assert.Equal(t, repo.WorktreeKeepVanished, verdict.Reason)
	})
}

func TestProcessConfirmedRemovals(t *testing.T) {
	t.Parallel()

	// threeCandidates builds a repository holding three candidate worktrees.
	threeCandidates := func(root string) []repo.WorktreeCandidate {
		candidates := make([]repo.WorktreeCandidate, 0, 3)
		for i, branch := range []string{"one", "two", "three"} {
			candidates = append(candidates, repo.WorktreeCandidate{
				Repo:     "repo-a",
				RepoPath: root + "/repo-a",
				Worktree: repo.Worktree{Path: root + "/repo-a-wt" + itoa(i+1), Branch: "feat/" + branch},
				Reason:   repo.WorktreeReasonMerged,
			})
		}
		return candidates
	}

	t.Run("should stop and report the abort when input runs out", func(t *testing.T) {
		t.Parallel()
		// given two candidates and a single answer, for the first one only
		root := t.TempDir()
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
			worktreeEntry(root+"/repo-a-wt1", "feat/one"),
			worktreeEntry(root+"/repo-a-wt2", "feat/two"),
		)
		candidates := threeCandidates(root)[:2]
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{RootDir: root, Runner: runner, Output: &buf, Input: strings.NewReader("n\n")}

		// when
		stats := repo.ProcessConfirmedRemovals(candidates, cfg, repo.ConfirmInteractive, repo.NewLogger(&buf))

		// then
		assert.True(t, stats.Aborted)
		assert.Equal(t, 2, stats.Kept)
		assert.Equal(t, 0, stats.Removed)
	})

	t.Run("should confirm every prompt from one shared reader without swallowing input", func(t *testing.T) {
		t.Parallel()
		// given three candidates and three answers: keep, remove, keep
		root := t.TempDir()
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
			worktreeEntry(root+"/repo-a-wt1", "feat/one"),
			worktreeEntry(root+"/repo-a-wt2", "feat/two"),
			worktreeEntry(root+"/repo-a-wt3", "feat/three"),
		).WithOutput([]string{"branch", "--merged", "main"}, "* main\n+ feat/one\n+ feat/two\n+ feat/three")
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{RootDir: root, Runner: runner, Output: &buf, Input: strings.NewReader("n\ny\nn\n")}

		// when
		stats := repo.ProcessConfirmedRemovals(threeCandidates(root), cfg, repo.ConfirmInteractive, repo.NewLogger(&buf))

		// then
		assert.False(t, stats.Aborted)
		assert.Equal(t, 1, stats.Removed)
		assert.Equal(t, 2, stats.Kept)
		assert.NotContains(t, runner.Output(root+"/repo-a", "worktree", "list", "--porcelain"), "repo-a-wt2")
	})

	t.Run("should keep a candidate that became dirty even after the user answered yes", func(t *testing.T) {
		t.Parallel()
		// given the answer is yes, but the worktree holds uncommitted work by then
		root := t.TempDir()
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
			worktreeEntry(root+"/repo-a-wt", "feat/done"),
		).
			WithOutput([]string{"branch", "--merged", "main"}, "* main\n+ feat/done").
			WithOutputForDir(root+"/repo-a-wt", []string{"status", "--porcelain"}, " M main.go")
		candidate := repo.WorktreeCandidate{
			Repo: "repo-a", RepoPath: root + "/repo-a",
			Worktree: repo.Worktree{Path: root + "/repo-a-wt", Branch: "feat/done"},
			Reason:   repo.WorktreeReasonMerged,
		}
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{RootDir: root, Runner: runner, Output: &buf, Input: strings.NewReader("y\n")}

		// when
		stats := repo.ProcessConfirmedRemovals([]repo.WorktreeCandidate{candidate}, cfg, repo.ConfirmInteractive, repo.NewLogger(&buf))

		// then
		assert.Equal(t, 0, stats.Removed)
		assert.Equal(t, 1, stats.Kept)
		assert.Contains(t, buf.String(), repo.WorktreeKeepDirty)
	})
}

func TestRunWorktreePruneOutcomes(t *testing.T) {
	t.Parallel()

	t.Run("should fail partially when a repository cannot be scanned", func(t *testing.T) {
		t.Parallel()
		// given two repositories, one of which git cannot read
		root := t.TempDir()
		createGitRepo(t, root+"/repo-ok")
		createGitRepo(t, root+"/repo-bad")
		runner := worktreeStateRunner(root+"/repo-ok",
			worktreeEntry(root+"/repo-ok", "main"),
			worktreeEntry(root+"/repo-ok-wt", "feat/x"),
		).WithOutputErrorForDir(root+"/repo-bad", []string{"worktree", "list", "--porcelain"},
			errors.New("permission denied"))
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{RootDir: root, AssumeYes: true, Runner: runner, Output: &buf}

		// when
		err := repo.RunWorktreePrune(cfg)

		// then
		require.ErrorIs(t, err, repo.ErrWorktreePartial)
		output := buf.String()
		assert.Contains(t, output, "could not scan repository for worktrees")
		assert.Contains(t, output, "repo-bad")
		assert.Contains(t, output, "repo_failed=1")
	})

	t.Run("should keep every candidate, without aborting, when input is not a terminal", func(t *testing.T) {
		t.Parallel()
		// given a reader that is not a terminal: RunWorktreePrune must not prompt or
		// interpret its content as answers
		root := t.TempDir()
		createGitRepo(t, root+"/repo-a")
		runner := worktreeStateRunner(root+"/repo-a",
			worktreeEntry(root+"/repo-a", "main"),
			worktreeEntry(root+"/repo-a-wt", "feat/done"),
		).WithOutput([]string{"branch", "--merged", "main"}, "* main\n+ feat/done")
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{RootDir: root, Runner: runner, Output: &buf, Input: strings.NewReader("")}

		// when
		err := repo.RunWorktreePrune(cfg)

		// then
		require.NoError(t, err)
		output := buf.String()
		assert.Contains(t, output, "non-interactive")
		assert.Contains(t, output, "kept=1")
		assert.Contains(t, output, "removed=0")
	})
}

// TestWorktreePruneAgainstRealGit drives the whole workflow against real git repositories,
// because the guarantees under test -- a final judgment before removal, a verified removal,
// and a summary that matches the disk -- depend on git's own behavior, not on a stub.
func TestWorktreePruneAgainstRealGit(t *testing.T) {
	t.Parallel()

	newRealRunner := func(t *testing.T) *repo.DefaultGitRunner {
		t.Helper()
		if _, err := executable.Resolve("git"); err != nil {
			t.Skipf("git is not available: %v", err)
		}
		return &repo.DefaultGitRunner{}
	}

	// newWorkspace creates a directory outside the package directory -- git resolves a
	// worktree path relative to the repository it is added to, not to the process, so a
	// workspace inside another repository would register worktrees in that one instead --
	// and returns its root together with a repository initialized inside it.
	newWorkspace := func(t *testing.T, runner *repo.DefaultGitRunner) (string, string) {
		t.Helper()
		root, err := os.MkdirTemp("", "dev-toolkit-worktree-")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(root) })
		repoPath := filepath.Join(root, "repo-a")
		gitIn(t, runner, root, "init", repoPath)
		commitEmpty(t, runner, repoPath)
		return root, repoPath
	}

	t.Run("should remove every disposable worktree and match the summary to the disk", func(t *testing.T) {
		runner := newRealRunner(t)
		root, repoPath := newWorkspace(t, runner)
		for i := 1; i <= 3; i++ {
			gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "-b", "feat/x"+itoa(i),
				filepath.Join(root, "repo-a-wt"+itoa(i)))
		}
		for i := 1; i <= 3; i++ {
			gitQuiet(t, runner, "-C", repoPath, "merge", "--ff-only", "feat/x"+itoa(i))
		}

		var buf bytes.Buffer
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: runner, Output: &buf,
		}))

		output := buf.String()
		assert.Contains(t, output, "worktrees=3")
		assert.Contains(t, output, "removed=3")
		assert.Contains(t, output, "kept=0")
		assert.Contains(t, output, "failed=0")
		assert.NotContains(t, runner.Output(repoPath, "worktree", "list", "--porcelain"), "repo-a-wt")
		for i := 1; i <= 3; i++ {
			assert.NoDirExists(t, filepath.Join(root, "repo-a-wt"+itoa(i)))
		}
	})

	t.Run("should not offer a removed worktree again on the next run", func(t *testing.T) {
		runner := newRealRunner(t)
		root, repoPath := newWorkspace(t, runner)
		gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "-b", "feat/x1", filepath.Join(root, "repo-a-wt"))
		gitQuiet(t, runner, "-C", repoPath, "merge", "--ff-only", "feat/x1")

		var first bytes.Buffer
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: runner, Output: &first,
		}))

		var second bytes.Buffer
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: runner, Output: &second,
		}))
		assert.NotContains(t, second.String(), "repo-a-wt")
		assert.Contains(t, second.String(), "worktrees=0")
	})

	t.Run("should never remove a locked, detached, dirty or unpushed worktree", func(t *testing.T) {
		runner := newRealRunner(t)
		root, repoPath := newWorkspace(t, runner)

		// locked: merged branch, but locked
		gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "-b", "feat/locked", filepath.Join(root, "wt-locked"))
		gitQuiet(t, runner, "-C", repoPath, "merge", "--ff-only", "feat/locked")
		gitQuiet(t, runner, "-C", repoPath, "worktree", "lock", filepath.Join(root, "wt-locked"))
		// detached: a checkout of HEAD with no branch
		gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "--detach", filepath.Join(root, "wt-detached"))
		// dirty: uncommitted change, merged branch otherwise
		gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "-b", "feat/dirty", filepath.Join(root, "wt-dirty"))
		writeFile(t, filepath.Join(root, "wt-dirty", "file.txt"), "change")
		gitQuiet(t, runner, "-C", repoPath, "merge", "--ff-only", "feat/dirty")
		// unpushed: outside the root (so a removal rule would take it) but its branch holds
		// a commit of its own that the default branch lacks
		outside, err := os.MkdirTemp("", "dev-toolkit-outside-")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(outside) })
		aheadPath := filepath.Join(outside, "wt-ahead")
		gitQuiet(t, runner, "-C", repoPath, "worktree", "add", "-b", "feat/ahead", aheadPath)
		writeFile(t, filepath.Join(aheadPath, "file.txt"), "new")
		gitQuiet(t, runner, "-C", aheadPath, "add", "file.txt")
		gitQuiet(t, runner, "-C", aheadPath, "commit", "-q", "-m", "ahead")

		var buf bytes.Buffer
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: runner, Output: &buf,
		}))

		output := buf.String()
		for _, reason := range []string{
			repo.WorktreeKeepLocked, repo.WorktreeKeepDetached,
			repo.WorktreeKeepDirty, repo.WorktreeKeepUnpushed,
		} {
			assert.Contains(t, output, reason)
		}
		assert.Contains(t, output, "removed=0")
		for _, dir := range []string{
			filepath.Join(root, "wt-locked"),
			filepath.Join(root, "wt-detached"),
			filepath.Join(root, "wt-dirty"),
			aheadPath,
		} {
			assert.DirExists(t, dir)
		}
	})

	t.Run("should scan forty repositories with three worktrees each within the budget", func(t *testing.T) {
		runner := newRealRunner(t)
		root, err := os.MkdirTemp("", "dev-toolkit-scan-")
		require.NoError(t, err)
		t.Cleanup(func() { _ = os.RemoveAll(root) })

		const repos, worktreesPerRepo = 40, 3
		reposPaths := make([]string, 0, repos)
		for i := range repos {
			path := filepath.Join(root, "repo-"+itoa(i))
			gitIn(t, runner, root, "init", path)
			commitEmpty(t, runner, path)
			reposPaths = append(reposPaths, path)
		}
		for i := range reposPaths {
			for j := 1; j <= worktreesPerRepo; j++ {
				gitQuiet(t, runner, "-C", reposPaths[i], "worktree", "add", "-b", "feat/"+itoa(i)+"_"+itoa(j),
					filepath.Join(root, "repo-"+itoa(i)+"-wt"+itoa(j)))
			}
		}

		start := time.Now()
		scan := repo.ScanAllWorktreesWithErrors(reposPaths, root, runner)
		elapsed := time.Since(start)

		assert.Empty(t, scan.Failures)
		assert.Len(t, scan.Candidates, repos*(worktreesPerRepo+1))
		t.Logf("scan of %d repositories took %s", repos, elapsed)
		assert.Less(t, elapsed, 2*time.Second, "scan took %s", elapsed)
	})
}

// gitQuiet runs a git command and fails the test when it does not succeed.
func gitQuiet(t *testing.T, runner *repo.DefaultGitRunner, args ...string) {
	t.Helper()
	require.NoError(t, runner.Run("", args...), "git %v", args)
}

// gitIn runs a git command from dir, failing the test when it does not succeed.
func gitIn(t *testing.T, runner *repo.DefaultGitRunner, dir string, args ...string) {
	t.Helper()
	require.NoError(t, runner.Run(dir, args...), "git %v in %s", args, dir)
}

// commitEmpty creates the initial commit of a freshly initialized repository.
func commitEmpty(t *testing.T, runner *repo.DefaultGitRunner, dir string) {
	t.Helper()
	gitQuiet(t, runner, "-C", dir, "config", "user.email", "test@example.com")
	gitQuiet(t, runner, "-C", dir, "config", "user.name", "test")
	gitQuiet(t, runner, "-C", dir, "commit", "-q", "--allow-empty", "-m", "init")
}

// writeFile writes content to path, creating it if needed.
func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

// itoa renders a small non-negative integer.
func itoa(n int) string {
	return fmt.Sprintf("%d", n)
}
