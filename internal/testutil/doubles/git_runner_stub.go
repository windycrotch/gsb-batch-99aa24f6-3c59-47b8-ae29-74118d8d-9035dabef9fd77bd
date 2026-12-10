package doubles

import (
	"fmt"
	"path/filepath"
	"strings"
)

// GitRunnerStub is a test double for repo.GitRunner with configurable behavior.
type GitRunnerStub struct {
	RunFunc       func(dir string, args ...string) error
	OutputFunc    func(dir string, args ...string) string
	OutputErrFunc func(dir string, args ...string) (string, error)
	CloneFunc     func(url, target string) error

	// worktreeStates holds each repository's live `git worktree list --porcelain`
	// records once a test opted in with [GitRunnerStub.WithWorktreeState], so a removal
	// the stub accepts also removes the registration, as real git would.
	worktreeStates map[string][]worktreeRecord
}

// worktreeRecord is one registration of a repository's fake worktree state.
type worktreeRecord struct {
	path     string
	prunable bool
	block    string
}

func NewGitRunnerStub() *GitRunnerStub {
	stub := &GitRunnerStub{}
	stub.RunFunc = func(_ string, _ ...string) error { return nil }
	stub.OutputFunc = func(dir string, args ...string) string {
		output, _ := stub.OutputErrFunc(dir, args...)
		return output
	}
	stub.OutputErrFunc = func(_ string, _ ...string) (string, error) { return "", nil }
	stub.CloneFunc = func(_, _ string) error { return nil }
	return stub
}

// WithWorktreeState makes the stub model a repository's registrations: `worktree list
// --porcelain` reports the given blocks, and a removal the stub accepts drops the matching
// registration -- so a removal is visible to the next scan exactly as it would be with git.
// Each block is one [repo_test.worktreeEntry]-style record, without the trailing blank line.
func (s *GitRunnerStub) WithWorktreeState(repoPath string, blocks []string) *GitRunnerStub {
	if s.worktreeStates == nil {
		s.worktreeStates = make(map[string][]worktreeRecord)
	}
	records := make([]worktreeRecord, 0, len(blocks))
	for _, block := range blocks {
		records = append(records, worktreeRecord{
			path:     worktreeBlockPath(block),
			prunable: strings.Contains(block, "prunable"),
			block:    block,
		})
	}
	s.worktreeStates[filepath.Clean(repoPath)] = records
	return s
}

// worktreeBlockPath reads the `worktree <path>` line of a porcelain block.
func worktreeBlockPath(block string) string {
	for line := range strings.SplitSeq(block, "\n") {
		if path, found := strings.CutPrefix(line, "worktree "); found {
			return strings.TrimSpace(path)
		}
	}
	return ""
}

// renderWorktreeState renders the repository's live registrations as porcelain output.
func (s *GitRunnerStub) renderWorktreeState(repoPath string) string {
	records, ok := s.worktreeStates[filepath.Clean(repoPath)]
	if !ok {
		return ""
	}
	blocks := make([]string, 0, len(records))
	for i, record := range records {
		block := record.block
		if record.prunable && !strings.Contains(block, "prunable") {
			block += "\nprunable gitdir file points to non-existent location"
		}
		if i == 0 {
			// The main worktree always carries an extra blank line before the next record.
			block += "\n"
		}
		blocks = append(blocks, block)
	}
	return strings.Join(blocks, "\n")
}

// dropWorktree removes one registration, as `git worktree remove` does.
func (s *GitRunnerStub) dropWorktree(repoPath, path string) {
	records := s.worktreeStates[filepath.Clean(repoPath)]
	for i := range records {
		if records[i].path == path {
			s.worktreeStates[filepath.Clean(repoPath)] = append(records[:i], records[i+1:]...)
			return
		}
	}
}

// dropPrunableWorktrees removes every stale registration, as `git worktree prune` does.
func (s *GitRunnerStub) dropPrunableWorktrees(repoPath string) {
	records := s.worktreeStates[filepath.Clean(repoPath)]
	kept := records[:0]
	for _, record := range records {
		if !record.prunable {
			kept = append(kept, record)
		}
	}
	s.worktreeStates[filepath.Clean(repoPath)] = kept
}

func (s *GitRunnerStub) WithRunError(args []string, err error) *GitRunnerStub {
	prev := s.RunFunc
	s.RunFunc = func(dir string, a ...string) error {
		if matchArgs(args, a) {
			return err
		}
		return prev(dir, a...)
	}
	return s
}

// WithOutputError makes the exact command answer output for stdout and fail with err,
// for callers that must tell a failing command from an empty answer.
func (s *GitRunnerStub) WithOutputError(args []string, output string, err error) *GitRunnerStub {
	prev := s.OutputErrFunc
	s.OutputErrFunc = func(dir string, a ...string) (string, error) {
		if matchArgs(args, a) {
			return output, err
		}
		return prev(dir, a...)
	}
	return s
}

// WithOutputErrorForDir makes the exact command fail only in one directory, so a test can
// fail one repository of a batch while its siblings still answer.
func (s *GitRunnerStub) WithOutputErrorForDir(dir string, args []string, err error) *GitRunnerStub {
	prev := s.OutputErrFunc
	s.OutputErrFunc = func(d string, a ...string) (string, error) {
		if d == dir && matchArgs(args, a) {
			return "", err
		}
		return prev(d, a...)
	}
	return s
}

func (s *GitRunnerStub) WithOutput(args []string, output string) *GitRunnerStub {
	prev := s.OutputErrFunc
	s.OutputErrFunc = func(dir string, a ...string) (string, error) {
		if matchArgs(args, a) {
			return output, nil
		}
		return prev(dir, a...)
	}
	return s
}

// WithOutputForDir configures output for a command only when it runs in a specific
// directory, so callers that fan the same command across sibling checkouts (e.g.
// worktrees) can be given per-directory answers.
func (s *GitRunnerStub) WithOutputForDir(dir string, args []string, output string) *GitRunnerStub {
	prev := s.OutputErrFunc
	s.OutputErrFunc = func(d string, a ...string) (string, error) {
		if d == dir && matchArgs(args, a) {
			return output, nil
		}
		return prev(d, a...)
	}
	return s
}

// WithRef makes a fully qualified ref resolve, as `git rev-parse --verify <ref>` does for a
// branch that exists.
func (s *GitRunnerStub) WithRef(ref string) *GitRunnerStub {
	return s.WithOutput([]string{"rev-parse", "--verify", ref}, "abc123")
}

// WithRemoteHEAD records branch as the default branch of remote the way git clone does:
// refs/remotes/<remote>/HEAD points at refs/remotes/<remote>/<branch>, which exists.
func (s *GitRunnerStub) WithRemoteHEAD(remote, branch string) *GitRunnerStub {
	ref := "refs/remotes/" + remote + "/" + branch
	return s.
		WithOutput([]string{"symbolic-ref", "refs/remotes/" + remote + "/HEAD"}, ref).
		WithRef(ref)
}

func (s *GitRunnerStub) Run(dir string, args ...string) error {
	err := s.RunFunc(dir, args...)
	if err != nil {
		return err
	}
	s.mirrorWorktreeState(dir, args)
	return nil
}

// mirrorWorktreeState applies the disk effect of a removal the stub accepted, so the
// registrations it reports afterwards reflect it instead of letting a "removed" worktree
// reappear, as a stub that only records the call would.
func (s *GitRunnerStub) mirrorWorktreeState(dir string, args []string) {
	if len(s.worktreeStates) == 0 {
		return
	}
	switch {
	case len(args) == 2 && args[0] == "worktree" && args[1] == "prune":
		s.dropPrunableWorktrees(dir)
	case len(args) == 3 && args[0] == "worktree" && args[1] == "remove":
		s.dropWorktree(dir, args[2])
	}
}

func (s *GitRunnerStub) Output(dir string, args ...string) string {
	output, _ := s.OutputErr(dir, args...)
	return output
}

// OutputErr answers the configured output-and-error pair, which [GitRunnerStub.Output]
// discards the error from.
func (s *GitRunnerStub) OutputErr(dir string, args ...string) (string, error) {
	if _, tracked := s.worktreeStates[filepath.Clean(dir)]; tracked && len(args) == 3 &&
		args[0] == "worktree" && args[1] == "list" && args[2] == "--porcelain" {
		return s.renderWorktreeState(dir), nil
	}
	return s.OutputErrFunc(dir, args...)
}

func (s *GitRunnerStub) Clone(url, target string) error {
	return s.CloneFunc(url, target)
}

func (s *GitRunnerStub) WithCloneError(err error) *GitRunnerStub {
	s.CloneFunc = func(_, _ string) error { return err }
	return s
}

func matchArgs(expected, actual []string) bool {
	if len(expected) != len(actual) {
		return false
	}
	for i := range expected {
		if expected[i] != actual[i] {
			return false
		}
	}
	return true
}

// RunErrorf creates a formatted error matching git command output style.
func RunErrorf(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}
