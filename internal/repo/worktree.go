package repo

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	logger "github.com/sirupsen/logrus"
)

// Removal reasons: why a linked worktree is considered disposable.
const (
	WorktreeReasonStale    = "stale registration"
	WorktreeReasonOrphaned = "outside root"
	WorktreeReasonMerged   = "branch merged"
	WorktreeReasonGone     = "upstream gone"
)

// Keep reasons: why a linked worktree is never removed automatically.
const (
	WorktreeKeepMain     = "main worktree"
	WorktreeKeepLocked   = "locked"
	WorktreeKeepDetached = "detached HEAD"
	WorktreeKeepDirty    = "uncommitted changes"
	WorktreeKeepUnpushed = "unpushed commits"
	WorktreeKeepActive   = "active"
)

// WorktreeKeepVanished explains a candidate that disappeared from the repository's
// registration between the scan and its final judgment; it still counts as removed
// because the directory is gone.
const WorktreeKeepVanished = "already gone"

const (
	logFieldWorktree = "worktree"
	logFieldReason   = "reason"
	logFieldBranch   = "branch"

	logFieldRepos     = "repos"
	logFieldRepoFails = "repo_failed"
	logFieldFound     = "worktrees"
	logFieldRemoved   = "removed"
	logFieldKept      = "kept"
	logFieldFailed    = "failed"
)

// ErrWorktreePartial reports that cleanup finished, but some repositories could not be
// scanned or some worktrees could not be removed. The command exits 1 for it.
var ErrWorktreePartial = errors.New("worktree cleanup finished with failures")

// ErrWorktreeAborted reports that the user stopped answering the confirmation prompts,
// so the remaining worktrees were left in place. The command exits 2 for it.
var ErrWorktreeAborted = errors.New("worktree cleanup aborted by the user")

// Field keys emitted by `git worktree list --porcelain`.
const (
	worktreeFieldPath   = "worktree"
	worktreeFieldHead   = "HEAD"
	worktreeFieldBranch = "branch"
)

// Worktree describes a single entry of `git worktree list --porcelain`.
type Worktree struct {
	Path     string
	Branch   string
	Head     string
	IsMain   bool
	Bare     bool
	Detached bool
	Locked   bool
	Prunable bool
}

// WorktreeCandidate is a classified worktree along with the repository it belongs to.
type WorktreeCandidate struct {
	Repo     string
	RepoPath string
	Worktree Worktree
	Keep     bool
	Reason   string
}

// RepoFailure names a repository whose worktrees could not be scanned, and why. It is
// reported on its own rather than folded into "no worktrees".
type RepoFailure struct {
	Repo string
	Err  error
}

// WorktreeScan is the outcome of scanning a set of repositories: the ones that answered,
// the worktrees they hold, and the ones that could not be scanned.
type WorktreeScan struct {
	Repos      []string
	Candidates []WorktreeCandidate
	Failures   []RepoFailure
}

// WorktreeRunStats counts the worktree-level outcomes of a cleanup run. Removed counts
// worktrees verified absent afterwards, kept counts worktrees verified still on disk, and
// failed counts worktrees whose removal did not take effect.
type WorktreeRunStats struct {
	Removed int
	Kept    int
	Failed  int
	Aborted bool
}

// WorktreePruneConfig holds all dependencies for a worktree cleanup operation.
type WorktreePruneConfig struct {
	RootDir   string
	DryRun    bool
	AssumeYes bool
	Runner    GitRunner
	Output    io.Writer
	Input     io.Reader
	Logger    logger.FieldLogger
}

func (c *WorktreePruneConfig) log() logger.FieldLogger {
	if c.Logger == nil {
		c.Logger = NewLogger(c.Output)
	}
	return c.Logger
}

// reader returns the configured input, defaulting to an empty one so a run that is not
// asked to prompt (dry-run, --yes, non-terminal stdin) never touches a nil reader.
func (c *WorktreePruneConfig) reader() io.Reader {
	if c.Input == nil {
		return strings.NewReader("")
	}
	return c.Input
}

//nolint:gochecknoglobals // read-only configuration lookup table
var worktreeFieldSetters = map[string]func(w *Worktree, value string){
	worktreeFieldHead:   func(w *Worktree, v string) { w.Head = v },
	worktreeFieldBranch: func(w *Worktree, v string) { w.Branch = strings.TrimPrefix(v, "refs/heads/") },
	"detached":          func(w *Worktree, _ string) { w.Detached = true },
	"bare":              func(w *Worktree, _ string) { w.Bare = true },
	"locked":            func(w *Worktree, _ string) { w.Locked = true },
	"prunable":          func(w *Worktree, _ string) { w.Prunable = true },
}

// ParseWorktreeList parses the output of `git worktree list --porcelain`.
// The first entry is always the main worktree.
func ParseWorktreeList(output string) []Worktree {
	var worktrees []Worktree
	var current *Worktree

	flush := func() {
		if current != nil {
			worktrees = append(worktrees, *current)
			current = nil
		}
	}

	for rawLine := range strings.SplitSeq(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			flush()
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		if key == worktreeFieldPath {
			flush()
			current = &Worktree{Path: value, IsMain: len(worktrees) == 0}
			continue
		}
		if setter, ok := worktreeFieldSetters[key]; ok && current != nil {
			setter(current, value)
		}
	}
	flush()

	return worktrees
}

// worktreeEnv carries the per-repository facts that classification rules consult.
type worktreeEnv struct {
	rootDir       string
	merged        map[string]struct{}
	gone          map[string]struct{}
	branches      map[string]worktreeBranchState
	runner        GitRunner
	defaultBranch string
}

// isInsideRoot reports whether the worktree lives under the scanned root. Git always
// reports absolute worktree paths, so the root is resolved to an absolute path too:
// [filepath.Rel] fails when only one side is relative, which would otherwise mark
// every worktree as living outside the root.
func (e worktreeEnv) isInsideRoot(w Worktree) bool {
	rel, err := filepath.Rel(e.rootDir, absPathOrOriginal(w.Path))
	if err != nil {
		// Fail safe: a path that cannot be compared must never be reported as disposable.
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// absPathOrOriginal resolves a path against the working directory, falling back to
// the input when resolution fails.
func absPathOrOriginal(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		return path
	}
	return abs
}

// isDirty reports whether the worktree holds uncommitted changes. A status command that
// fails leaves the question unanswered, so the worktree is treated as dirty: losing work
// must not follow from a git error.
func (e worktreeEnv) isDirty(w Worktree) bool {
	output, err := e.runner.OutputErr(w.Path, "status", "--porcelain")
	return err != nil || output != ""
}

// isAhead reports whether the worktree branch holds commits the default branch does not.
// Its upstream is not used: a worktree working on an isolated branch -- the common case --
// has no upstream at all, so `@{upstream}..HEAD` would fail on every such branch. The answer
// comes from the repository's branch snapshot, taken once per scan, so no git call runs per
// worktree. With no detected default branch nothing can be shown to be merged, so the
// answer is "assume ahead" and the worktree is kept.
func (e worktreeEnv) isAhead(w Worktree) bool {
	if e.defaultBranch == "" {
		return true
	}
	state, known := e.branches[w.Branch]
	if !known {
		// A branch the snapshot did not list cannot be compared: assume it holds commits
		// so a reading error never leads to discarding work.
		return true
	}
	// A branch whose upstream was deleted is surfaced by the "upstream gone" rule and
	// confirmed there; it is not additionally treated as holding unpushed commits.
	return state.aheadOfDefault && !state.gone
}

func (e worktreeEnv) isMerged(w Worktree) bool {
	_, ok := e.merged[w.Branch]
	return ok
}

func (e worktreeEnv) isGone(w Worktree) bool {
	_, ok := e.gone[w.Branch]
	return ok
}

// worktreeBranchState is the per-branch fact the classification guards need: whether the
// branch's upstream was deleted, whether it holds commits the default branch does not, and
// whether it is merged into the default branch. All three come from the repository's one
// branch snapshot, instead of a `rev-list` or `branch --merged` per worktree.
type worktreeBranchState struct {
	aheadOfDefault    bool
	gone              bool
	mergedIntoDefault bool
}

// WorktreeSnapshotSeparator divides the fields of the one-line-per-branch snapshot
// `branchSnapshot` reads.
const WorktreeSnapshotSeparator = "\t"

// BranchSnapshotLookup describes the one command [branchSnapshot] runs, so a test double can
// answer it exactly.
type BranchSnapshotLookup struct {
	Format  string
	Pattern string
}

// BranchSnapshotFormat returns the `--format` [branchSnapshot] passes for the given default
// branch.
func BranchSnapshotFormat(defaultBranch string) string {
	return "--format=%(refname:short)" + WorktreeSnapshotSeparator +
		"%(upstream:track)" + WorktreeSnapshotSeparator +
		"%(ahead-behind:" + defaultBranch + ")"
}

// branchSnapshot reads every local branch's relation to the default branch in one git call.
// The format prints three fields per branch:
//
//	<name>	<upstream:[gone] ...>	<ahead> <behind>
//
// `%(ahead-behind:<default>)` yields "<ahead> <behind>", so a branch that is not ahead has
// been merged into the default branch, and one whose upstream was deleted reports `[gone]`.
func branchSnapshot(
	repoPath, defaultBranch string, runner GitRunner,
) map[string]worktreeBranchState {
	states := make(map[string]worktreeBranchState)
	format := BranchSnapshotFormat(defaultBranch)
	output := runner.Output(repoPath, "for-each-ref", format, "refs/heads")
	for line := range strings.SplitSeq(output, "\n") {
		fields := strings.Split(line, WorktreeSnapshotSeparator)
		if len(fields) != 3 || fields[0] == "" {
			continue
		}
		counts := strings.Fields(fields[2])
		if len(counts) != 2 {
			continue
		}
		name := strings.TrimSpace(fields[0])
		isGone := strings.Contains(fields[1], "[gone]")
		states[name] = worktreeBranchState{
			aheadOfDefault: counts[0] != "0",
			gone:           isGone,
			// A branch whose upstream was deleted is reported as gone, not as merged, so
			// its removal is explained by the reason the user needs to see.
			mergedIntoDefault: counts[0] == "0" && !isGone,
		}
	}
	return states
}

// worktreeRule pairs a classification reason with the predicate that detects it.
type worktreeRule struct {
	reason string
	match  func(w Worktree, env worktreeEnv) bool
}

// worktreeGuardRules protect a worktree from automatic removal. The ones that need no git
// call are checked before a removal rule matches, so an active worktree costs no command;
// the remaining guards are evaluated only for a worktree a removal rule would take, and
// still before the removal, so losing work always wins over cleaning up.
//
//nolint:gochecknoglobals // read-only configuration lookup table
var worktreeGuardRules = []worktreeRule{
	{reason: WorktreeKeepLocked, match: func(w Worktree, _ worktreeEnv) bool { return w.Locked }},
	{reason: WorktreeKeepDetached, match: func(w Worktree, _ worktreeEnv) bool { return w.Detached || w.Branch == "" }},
}

// worktreeLossRules protect a worktree whose contents would be lost by removal. They
// require git calls, so they run only once a removal rule has matched.
//
//nolint:gochecknoglobals // read-only configuration lookup table
var worktreeLossRules = []worktreeRule{
	{reason: WorktreeKeepDirty, match: func(w Worktree, env worktreeEnv) bool { return env.isDirty(w) }},
	{reason: WorktreeKeepUnpushed, match: func(w Worktree, env worktreeEnv) bool { return env.isAhead(w) }},
}

// worktreeRemovalRules mark a worktree as disposable, evaluated in order.
//
//nolint:gochecknoglobals // read-only configuration lookup table
var worktreeRemovalRules = []worktreeRule{
	{reason: WorktreeReasonOrphaned, match: func(w Worktree, env worktreeEnv) bool { return !env.isInsideRoot(w) }},
	{reason: WorktreeReasonMerged, match: func(w Worktree, env worktreeEnv) bool { return env.isMerged(w) }},
	{reason: WorktreeReasonGone, match: func(w Worktree, env worktreeEnv) bool { return env.isGone(w) }},
}

// classifyWorktree decides whether a worktree is disposable and records why.
func classifyWorktree(w Worktree, env worktreeEnv) WorktreeCandidate {
	candidate := WorktreeCandidate{Worktree: w}

	if w.IsMain {
		candidate.Keep, candidate.Reason = true, WorktreeKeepMain
		return candidate
	}

	// A stale registration has no directory left on disk, so no guard can apply and
	// dropping it only touches the parent repository's metadata.
	if w.Prunable {
		candidate.Reason = WorktreeReasonStale
		return candidate
	}

	for _, guard := range worktreeGuardRules {
		if guard.match(w, env) {
			candidate.Keep, candidate.Reason = true, guard.reason
			return candidate
		}
	}

	removalReason := ""
	for _, rule := range worktreeRemovalRules {
		if rule.match(w, env) {
			removalReason = rule.reason
			break
		}
	}
	if removalReason == "" {
		candidate.Keep, candidate.Reason = true, WorktreeKeepActive
		return candidate
	}

	for _, guard := range worktreeLossRules {
		if guard.match(w, env) {
			candidate.Keep, candidate.Reason = true, guard.reason
			return candidate
		}
	}

	candidate.Reason = removalReason
	return candidate
}

// newWorktreeEnv gathers the per-repository facts classification rules consult. Everything is
// read in two local git calls -- one to find the default branch from the refs on disk, one
// to read every branch's relation to it -- never from the remote: a batch scan of many
// repositories must not wait on the network for each of them, nor run a command per branch.
func newWorktreeEnv(repoPath, rootDir string, runner GitRunner) worktreeEnv {
	defaultBranch, err := DetectDefaultBranchLocal(repoPath, runner)
	if err != nil {
		defaultBranch = ""
	}
	env := worktreeEnv{
		rootDir:       absPathOrOriginal(rootDir),
		merged:        map[string]struct{}{},
		gone:          map[string]struct{}{},
		branches:      map[string]worktreeBranchState{},
		runner:        runner,
		defaultBranch: defaultBranch,
	}
	if defaultBranch == "" {
		// Nothing can be compared, and nothing can be shown to be merged: keep the
		// conservative picture, where no worktree is removed on the strength of a guess.
		return env
	}
	for name, state := range branchSnapshot(repoPath, defaultBranch, runner) {
		env.branches[name] = state
		if state.gone {
			env.gone[name] = struct{}{}
		}
		if state.mergedIntoDefault {
			env.merged[name] = struct{}{}
		}
	}
	return env
}

// listWorktreesInRepo reads the repository's worktree registrations. Unlike the output of
// `git worktree list`, an empty answer is suspicious rather than normal -- a valid
// repository always lists at least its main worktree -- so it is reported as an error:
// a repository whose git metadata cannot be read must not pass as one without worktrees.
func listWorktreesInRepo(repoPath string, runner GitRunner) ([]Worktree, error) {
	output, err := runner.OutputErr(repoPath, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, fmt.Errorf("worktree list: %w", err)
	}
	worktrees := ParseWorktreeList(output)
	if len(worktrees) == 0 {
		return nil, errors.New("worktree list returned no worktrees")
	}
	return worktrees, nil
}

// ScanWorktreeRepo classifies every worktree registered in a single repository, and reports
// the repository's failure separately when git cannot list them.
func ScanWorktreeRepo(repoPath, rootDir string, runner GitRunner) ([]WorktreeCandidate, error) {
	worktrees, err := listWorktreesInRepo(repoPath, runner)
	if err != nil {
		return nil, err
	}
	if len(worktrees) <= 1 {
		return nil, nil
	}

	name, err := filepath.Rel(rootDir, repoPath)
	if err != nil {
		name = repoPath
	}

	env := newWorktreeEnv(repoPath, rootDir, runner)

	candidates := make([]WorktreeCandidate, 0, len(worktrees))
	for _, w := range worktrees {
		candidate := classifyWorktree(w, env)
		candidate.Repo, candidate.RepoPath = name, repoPath
		candidates = append(candidates, candidate)
	}
	return candidates, nil
}

// ScanWorktrees classifies every worktree registered in a single repository. A repository
// git cannot list yields nothing, for callers that do not report per-repository failures.
func ScanWorktrees(repoPath, rootDir string, runner GitRunner) []WorktreeCandidate {
	candidates, _ := ScanWorktreeRepo(repoPath, rootDir, runner)
	return candidates
}

// ScanAllWorktrees classifies the worktrees of every repository in parallel, preserving the
// repository order for deterministic reporting. Repositories whose scan fails are left out
// of the result; use [ScanAllWorktreesWithErrors] to receive them.
func ScanAllWorktrees(repos []string, rootDir string, runner GitRunner) []WorktreeCandidate {
	scan := ScanAllWorktreesWithErrors(repos, rootDir, runner)
	return scan.Candidates
}

// ScanAllWorktreesWithErrors classifies the worktrees of every repository in parallel and
// keeps each repository's failure on its own, so a repository whose git command fails is
// reported instead of being counted as one without worktrees.
func ScanAllWorktreesWithErrors(repos []string, rootDir string, runner GitRunner) WorktreeScan {
	workers := runtime.NumCPU()
	sem := make(chan struct{}, workers)
	results := make([][]WorktreeCandidate, len(repos))
	failures := make([]*RepoFailure, len(repos))
	var wg sync.WaitGroup

	for i, repoPath := range repos {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, path string) {
			defer wg.Done()
			defer func() { <-sem }()
			candidates, err := ScanWorktreeRepo(path, rootDir, runner)
			results[idx] = candidates
			if err != nil {
				name, relErr := filepath.Rel(rootDir, path)
				if relErr != nil {
					name = path
				}
				failures[idx] = &RepoFailure{Repo: name, Err: err}
			}
		}(i, repoPath)
	}

	wg.Wait()

	scan := WorktreeScan{Repos: repos}
	for i := range results {
		scan.Candidates = append(scan.Candidates, results[i]...)
		if failures[i] != nil {
			scan.Failures = append(scan.Failures, *failures[i])
		}
	}
	return scan
}

// FilterRemovableWorktrees returns only the candidates marked for removal.
func FilterRemovableWorktrees(candidates []WorktreeCandidate) []WorktreeCandidate {
	var removable []WorktreeCandidate
	for _, c := range candidates {
		if !c.Keep {
			removable = append(removable, c)
		}
	}
	return removable
}

// CountLinkedWorktrees returns how many candidates are linked worktrees, excluding the
// main worktree each repository always has.
func CountLinkedWorktrees(candidates []WorktreeCandidate) int {
	linked := 0
	for _, c := range candidates {
		if !c.Worktree.IsMain {
			linked++
		}
	}
	return linked
}

// RemoveWorktree drops a worktree through git so the parent repository's metadata
// stays consistent. Stale registrations are cleared with `worktree prune`; live ones
// go through `worktree remove`, which refuses to discard uncommitted work.
func RemoveWorktree(c WorktreeCandidate, runner GitRunner) error {
	if c.Reason == WorktreeReasonStale {
		if err := runner.Run(c.RepoPath, "worktree", "prune"); err != nil {
			return fmt.Errorf("worktree prune: %w", err)
		}
		return nil
	}
	if err := runner.Run(c.RepoPath, "worktree", "remove", c.Worktree.Path); err != nil {
		return fmt.Errorf("worktree remove: %w", err)
	}
	return nil
}

// WorktreeVerdict is the final judgment of a candidate, taken again just before acting on
// it. Everything a guard depends on -- locked, detached, dirty, unpushed, still registered --
// is re-read at that moment, so a worktree changed after the scan is judged on its actual
// state and not on a stale answer.
type WorktreeVerdict struct {
	Gone     bool
	Keep     bool
	Reason   string
	Worktree Worktree
}

// VerifyWorktree re-reads the repository's registrations and classifies the candidate's
// worktree with fresh facts.
func VerifyWorktree(c WorktreeCandidate, rootDir string, runner GitRunner) (WorktreeVerdict, error) {
	worktrees, err := listWorktreesInRepo(c.RepoPath, runner)
	if err != nil {
		return WorktreeVerdict{}, err
	}

	var found *Worktree
	for i := range worktrees {
		if samePath(worktrees[i].Path, c.Worktree.Path) {
			found = &worktrees[i]
			break
		}
	}
	if found == nil {
		return WorktreeVerdict{Gone: true, Reason: WorktreeKeepVanished}, nil
	}

	fresh := classifyWorktree(*found, newWorktreeEnv(c.RepoPath, rootDir, runner))
	return WorktreeVerdict{
		Keep:     fresh.Keep,
		Reason:   fresh.Reason,
		Worktree: fresh.Worktree,
	}, nil
}

// worktreeRegistered reports whether the path is still a worktree registration of the
// repository, so a removal can be confirmed against git's own view rather than assumed.
func worktreeRegistered(repoPath, path string, runner GitRunner) (bool, error) {
	worktrees, err := listWorktreesInRepo(repoPath, runner)
	if err != nil {
		return false, err
	}
	for _, w := range worktrees {
		if samePath(w.Path, path) {
			return true, nil
		}
	}
	return false, nil
}

// samePath reports whether two paths name the same worktree. git prints its registrations
// with forward slashes even on Windows, while a directory check receives the platform's own
// separators, so both sides are resolved and compared on their cleaned absolute form.
func samePath(a, b string) bool {
	return filepath.Clean(absPathOrOriginal(a)) == filepath.Clean(absPathOrOriginal(b))
}

// RunWorktreeList reports every worktree found under rootDir with its classification.
func RunWorktreeList(rootDir string, runner GitRunner, output io.Writer) error {
	log := NewLogger(output)

	repos, walkFailures := FindAllReposWithErrors(rootDir)
	if len(repos) == 0 {
		log.WithField("dir", rootDir).Warn("no git repositories found")
		if len(walkFailures) > 0 {
			logScanFailures(walkFailures, log)
			return ErrWorktreePartial
		}
		return nil
	}

	scan := ScanAllWorktreesWithErrors(repos, rootDir, runner)
	for _, c := range scan.Candidates {
		if c.Worktree.IsMain {
			continue
		}
		log.WithFields(logger.Fields{
			logFieldRepo:     c.Repo,
			logFieldWorktree: c.Worktree.Path,
			logFieldBranch:   c.Worktree.Branch,
			logFieldReason:   c.Reason,
			"removable":      !c.Keep,
		}).Info("worktree")
	}

	logScanFailures(walkFailures, log)
	logScanFailures(scan.Failures, log)

	log.WithFields(logger.Fields{
		logFieldRepos:     len(scan.Repos),
		logFieldRepoFails: len(walkFailures) + len(scan.Failures),
		logFieldFound:     CountLinkedWorktrees(scan.Candidates),
		"removable":       len(FilterRemovableWorktrees(scan.Candidates)),
	}).Info("summary")

	if len(walkFailures) > 0 || len(scan.Failures) > 0 {
		return ErrWorktreePartial
	}
	return nil
}

// RunWorktreePrune removes disposable worktrees under rootDir. Scanning runs in parallel;
// removal is sequential so each worktree can be confirmed interactively. Every removal
// candidate is judged again immediately before it is acted on, and the outcome is checked
// against git's registration afterwards, so the summary and the disk agree.
//
// It returns nil when everything succeeded, [ErrWorktreePartial] when some repositories
// could not be scanned or some worktrees could not be removed, and [ErrWorktreeAborted]
// when the user stopped answering the prompts.
func RunWorktreePrune(cfg WorktreePruneConfig) error {
	log := cfg.log()

	repos, walkFailures := FindAllReposWithErrors(cfg.RootDir)
	if len(repos) == 0 {
		log.WithField("dir", cfg.RootDir).Warn("no git repositories found")
		if len(walkFailures) > 0 {
			logScanFailures(walkFailures, log)
			return ErrWorktreePartial
		}
		return nil
	}

	log.WithField("count", len(repos)).Info("scanning repositories for worktrees")
	if cfg.DryRun {
		log.Info("dry-run mode enabled")
	}

	scan := ScanAllWorktreesWithErrors(repos, cfg.RootDir, cfg.Runner)
	logScanFailures(walkFailures, log)
	logScanFailures(scan.Failures, log)
	LogGuardedWorktrees(scan.Candidates, log)

	discovered := CountLinkedWorktrees(scan.Candidates)
	removable := FilterRemovableWorktrees(scan.Candidates)
	if len(removable) == 0 {
		log.Info("no disposable worktrees found")
	}

	stats := WorktreeRunStats{}
	if len(removable) > 0 {
		stats = ProcessRemovalCandidates(removable, cfg, log)
	}

	kept := discovered - stats.Removed - stats.Failed
	if kept < 0 {
		kept = 0
	}
	log.WithFields(logger.Fields{
		logFieldRepos:     len(scan.Repos),
		logFieldRepoFails: len(walkFailures) + len(scan.Failures),
		logFieldFound:     discovered,
		logFieldRemoved:   stats.Removed,
		logFieldKept:      kept,
		logFieldFailed:    stats.Failed,
	}).Info("summary")

	switch {
	case stats.Aborted:
		return ErrWorktreeAborted
	case stats.Failed > 0 || len(walkFailures) > 0 || len(scan.Failures) > 0:
		return ErrWorktreePartial
	default:
		return nil
	}
}

// logScanFailures names every repository or directory that could not be scanned, so a
// failure is never folded into the repositories that simply have no worktrees.
func logScanFailures(failures []RepoFailure, log logger.FieldLogger) {
	for _, failure := range failures {
		log.WithField(logFieldRepo, failure.Repo).WithError(failure.Err).
			Error("could not scan repository for worktrees")
	}
}

// LogGuardedWorktrees reports worktrees that were protected for a notable reason,
// so a dirty or locked worktree never disappears silently from the report.
func LogGuardedWorktrees(candidates []WorktreeCandidate, log logger.FieldLogger) {
	for _, c := range candidates {
		if !c.Keep || c.Reason == WorktreeKeepMain || c.Reason == WorktreeKeepActive {
			continue
		}
		log.WithFields(logger.Fields{
			logFieldRepo:     c.Repo,
			logFieldWorktree: c.Worktree.Path,
			logFieldReason:   c.Reason,
		}).Info("kept worktree")
	}
}

// ConfirmationPolicy says how a removal candidate is confirmed. RunWorktreePrune chooses
// it from the flags and the terminal; tests can drive the same flow directly.
type ConfirmationPolicy int

const (
	// ConfirmInteractive asks before each removal and stops on end of input.
	ConfirmInteractive ConfirmationPolicy = iota
	// ConfirmAssume keeps the old --yes behavior: remove without asking.
	ConfirmAssume
	// ConfirmDryRun reports what would be removed and removes nothing.
	ConfirmDryRun
	// ConfirmNone keeps every candidate without asking, for non-terminal input.
	ConfirmNone
)

// confirmationPolicy resolves the configured flags: dry-run and --yes need no prompt, and
// anything else prompts when input is a terminal.
func (c WorktreePruneConfig) confirmationPolicy() ConfirmationPolicy {
	switch {
	case c.DryRun:
		return ConfirmDryRun
	case c.AssumeYes:
		return ConfirmAssume
	case !isTerminal(c.reader()):
		return ConfirmNone
	default:
		return ConfirmInteractive
	}
}

// ProcessConfirmedRemovals is the removal pass with the confirmation policy given
// explicitly, so the policy can be driven without a real terminal.
func ProcessConfirmedRemovals(
	removable []WorktreeCandidate, cfg WorktreePruneConfig, policy ConfirmationPolicy, log logger.FieldLogger,
) WorktreeRunStats {
	return processRemovalCandidates(removable, cfg, policy, log)
}

// ProcessRemovalCandidates is the single pass that turns removal candidates into results.
// Each candidate gets one final judgment right before action, and the action is verified
// afterwards, so a worktree is never reported removed while still on disk (or kept while
// gone).
func ProcessRemovalCandidates(
	removable []WorktreeCandidate, cfg WorktreePruneConfig, log logger.FieldLogger,
) WorktreeRunStats {
	return processRemovalCandidates(removable, cfg, cfg.confirmationPolicy(), log)
}

// processRemovalCandidates is the single pass over the candidates under the given policy.
func processRemovalCandidates(
	removable []WorktreeCandidate, cfg WorktreePruneConfig, policy ConfirmationPolicy,
	log logger.FieldLogger,
) WorktreeRunStats {
	scanner := bufio.NewScanner(cfg.reader())
	stats := WorktreeRunStats{}

	for index, c := range removable {
		entry := c.fields(log)

		switch {
		case policy == ConfirmDryRun:
			entry.Info("would remove worktree")
			stats.Kept++
		case policy == ConfirmAssume:
			stats.apply(c.finalize(cfg, entry))
		case policy == ConfirmNone:
			entry.Warn("disposable worktree (kept, non-interactive)")
			stats.Kept++
		default:
			confirmed, aborted := PromptWorktreeAnswer(c, scanner, cfg.Output)
			if aborted {
				// End of input: the remaining prompts cannot be answered, so every
				// worktree from here on is left in place rather than guessed at.
				stats.Kept += len(removable) - index
				stats.Aborted = true
				return stats
			}
			if !confirmed {
				entry.Info("kept worktree")
				stats.Kept++
				continue
			}
			stats.apply(c.finalize(cfg, entry))
		}
	}

	return stats
}

// fields returns the log entry describing this candidate.
func (c WorktreeCandidate) fields(log logger.FieldLogger) logger.FieldLogger {
	return log.WithFields(logger.Fields{
		logFieldRepo:     c.Repo,
		logFieldWorktree: c.Worktree.Path,
		logFieldBranch:   c.Worktree.Branch,
		logFieldReason:   c.Reason,
	})
}

// finalize judges a candidate once more and acts on that verdict. It reports whether the
// worktree was removed, kept, or failed, updating the counts.
func (s *WorktreeRunStats) apply(outcome worktreeOutcome) {
	switch outcome.status {
	case worktreeOutcomeRemoved:
		s.Removed++
	case worktreeOutcomeKept:
		s.Kept++
	case worktreeOutcomeFailed:
		s.Failed++
	}
}

// worktreeOutcome is the verified result of acting on one candidate.
type worktreeOutcome struct {
	status string
}

const (
	worktreeOutcomeRemoved = "removed"
	worktreeOutcomeKept    = "kept"
	worktreeOutcomeFailed  = "failed"
)

// finalize judges a candidate once more and then acts on that verdict.
//
//nolint:gocognit // the steps are a linear state machine over verified outcomes
func (c WorktreeCandidate) finalize(cfg WorktreePruneConfig, entry logger.FieldLogger) worktreeOutcome {
	verdict, err := VerifyWorktree(c, cfg.RootDir, cfg.Runner)
	if err != nil {
		entry.WithError(err).Error("could not verify worktree before removing it")
		return worktreeOutcome{status: worktreeOutcomeFailed}
	}

	switch {
	case verdict.Gone:
		// The registration disappeared after the scan -- pruned with a sibling, or removed
		// by someone else. Nothing is left on disk, so it counts as removed, with the
		// directory's absence as the evidence.
		entry.Info("worktree already gone")
		return worktreeOutcome{status: worktreeOutcomeRemoved}
	case verdict.Keep:
		entry.WithField(logFieldReason, verdict.Reason).Warn("kept worktree changed before removal")
		return worktreeOutcome{status: worktreeOutcomeKept}
	}

	verified := WorktreeCandidate{
		Repo:     c.Repo,
		RepoPath: c.RepoPath,
		Worktree: verdict.Worktree,
		Reason:   verdict.Reason,
	}
	if err := RemoveWorktree(verified, cfg.Runner); err != nil {
		entry.WithError(err).Error("could not remove worktree")
		return worktreeOutcome{status: worktreeOutcomeFailed}
	}

	if present, checkErr := worktreeStillOnDisk(verified, cfg.Runner); checkErr != nil || present {
		if checkErr != nil {
			entry.WithError(checkErr).Error("could not confirm worktree removal")
		} else {
			// git accepted the removal but the directory is still there: report that
			// plainly rather than claiming it was removed, and count it as failed.
			entry.Error("worktree reported removed but is still on disk")
		}
		return worktreeOutcome{status: worktreeOutcomeFailed}
	}

	entry.Info("removed worktree")
	return worktreeOutcome{status: worktreeOutcomeRemoved}
}

// worktreeStillOnDisk reports whether anything of the worktree is still present: its
// registration in the repository, or its directory. A removal is only reported once both
// are gone, so "removed" and "still on disk" can never be said together.
func worktreeStillOnDisk(c WorktreeCandidate, runner GitRunner) (bool, error) {
	registered, err := worktreeRegistered(c.RepoPath, c.Worktree.Path, runner)
	if err != nil {
		return false, err
	}
	if registered {
		return true, nil
	}
	if c.Reason == WorktreeReasonStale {
		return false, nil
	}
	if _, statErr := os.Lstat(c.Worktree.Path); statErr == nil {
		return true, nil
	} else if !os.IsNotExist(statErr) {
		return false, statErr
	}
	return false, nil
}

// PromptRemoveWorktree asks the user to confirm removal of a single worktree.
// The scanner is shared across prompts so buffered input is not discarded between them.
func PromptRemoveWorktree(c WorktreeCandidate, scanner *bufio.Scanner, output io.Writer) bool {
	confirmed, _ := PromptWorktreeAnswer(c, scanner, output)
	return confirmed
}

// PromptWorktreeAnswer asks for one confirmation and reports both the answer and whether
// input ran out. End of input is an abort, distinct from a "no": a "no" keeps this
// worktree and lets the next prompt run, while exhausted input means no further prompt can
// be answered.
func PromptWorktreeAnswer(c WorktreeCandidate, scanner *bufio.Scanner, output io.Writer) (bool, bool) {
	branch := c.Worktree.Branch
	if branch == "" {
		branch = c.Worktree.Head
	}
	fmt.Fprintf(output, "[dev] worktree \"%s\" of \"%s\" (branch %s) is %s. Remove? [y/N] ",
		c.Worktree.Path, c.Repo, branch, c.Reason)
	if !scanner.Scan() {
		return false, true
	}
	return strings.EqualFold(strings.TrimSpace(scanner.Text()), "y"), false
}
