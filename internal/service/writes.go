package service

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"freud/internal/workflow"
)

var fileWriteMu sync.Mutex

// WriteMode controls existence and optimistic concurrency checks during file writes.
type WriteMode int

const (
	// WriteModeUpsert creates or overwrites unconditionally (used by API/MCP agent_madness).
	WriteModeUpsert WriteMode = iota
	// WriteModeCreateOnly fails with ErrConflict if the target file already exists.
	WriteModeCreateOnly
	// WriteModeOptimistic requires target existence and a matching ContentSHA256 before writing.
	WriteModeOptimistic
)

// NormalizeLF normalizes CRLF / CR browser line endings to Unix LF.
func NormalizeLF(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.ReplaceAll(s, "\r", "\n")
}

// ContentSHA256 returns the lowercase hex SHA-256 digest of line-normalized content.
func ContentSHA256(s string) string {
	sum := sha256.Sum256([]byte(NormalizeLF(s)))
	return hex.EncodeToString(sum[:])
}

func checkTargetForWrite(target string, sentinel error, displayName string, mode WriteMode, expectedBaseSHA string) (created bool, err error) {
	info, statErr := os.Lstat(target)
	if os.IsNotExist(statErr) {
		if mode == WriteModeOptimistic {
			return false, fmt.Errorf("%w: %q was deleted or moved; save as a new file instead", ErrConflict, displayName)
		}
		return true, nil
	}
	if statErr != nil {
		return false, statErr
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("%w: symlinks are not allowed (%q)", sentinel, displayName)
	}
	if info.IsDir() {
		return false, fmt.Errorf("%w: %q is a directory", sentinel, displayName)
	}

	switch mode {
	case WriteModeCreateOnly:
		return false, fmt.Errorf("%w: %q already exists", ErrConflict, displayName)
	case WriteModeOptimistic:
		if strings.TrimSpace(expectedBaseSHA) == "" {
			return false, fmt.Errorf("%w: missing base version checksum for %q; reload before saving", ErrConflict, displayName)
		}
		diskBytes, readErr := os.ReadFile(target)
		if readErr != nil {
			return false, readErr
		}
		if ContentSHA256(string(diskBytes)) != expectedBaseSHA {
			return false, fmt.Errorf("%w: %q was modified by another user or process; reload to avoid overwriting their changes", ErrConflict, displayName)
		}
	}
	return false, nil
}

func validateFlatFlowFileName(fileName string) (string, error) {
	trimmed := strings.TrimSpace(fileName)
	if trimmed == "" || strings.HasPrefix(trimmed, ".") || strings.ContainsAny(trimmed, "/\\ \t\r\n") {
		return "", fmt.Errorf("%w: invalid flow filename %q", ErrInvalidFlow, fileName)
	}
	ext := strings.ToLower(filepath.Ext(trimmed))
	if ext != ".yaml" && ext != ".yml" {
		return "", fmt.Errorf("%w: flow filename %q must end with .yaml or .yml", ErrInvalidFlow, fileName)
	}
	return trimmed, nil
}

func writeFileAtomic(dst string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".freud-write-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, dst)
}

// SaveFlow pre-validates rawYAML via workflow.Parse and atomically writes flowsDir/fileName.
func SaveFlow(flowsDir, fileName, rawYAML string) (created bool, cleanName string, wf *workflow.Workflow, err error) {
	return SaveFlowWithMode(flowsDir, fileName, rawYAML, WriteModeUpsert, "")
}

// SaveFlowWithMode validates rawYAML, normalizes CRLF to LF, enforces mode/SHA checks, and atomically writes flowsDir/fileName.
func SaveFlowWithMode(flowsDir, fileName, rawYAML string, mode WriteMode, expectedBaseSHA string) (created bool, cleanName string, wf *workflow.Workflow, err error) {
	cleanName, err = validateFlatFlowFileName(fileName)
	if err != nil {
		return false, "", nil, err
	}
	normalized := NormalizeLF(rawYAML)
	if strings.TrimSpace(normalized) == "" {
		return false, "", nil, fmt.Errorf("%w: yaml content is required", ErrInvalidFlow)
	}
	wf, err = workflow.Parse([]byte(normalized))
	if err != nil {
		return false, "", nil, fmt.Errorf("%w: %v", ErrInvalidFlow, err)
	}

	target := filepath.Join(flowsDir, cleanName)
	fileWriteMu.Lock()
	defer fileWriteMu.Unlock()

	created, err = checkTargetForWrite(target, ErrInvalidFlow, cleanName, mode, expectedBaseSHA)
	if err != nil {
		return false, "", nil, err
	}

	if err := writeFileAtomic(target, []byte(normalized)); err != nil {
		return false, "", nil, err
	}
	return created, cleanName, wf, nil
}

// DeleteFlow safely removes a workflow YAML file from flowsDir.
func DeleteFlow(flowsDir, fileName string) (string, error) {
	cleanName, err := validateFlatFlowFileName(fileName)
	if err != nil {
		return "", err
	}
	target := filepath.Join(flowsDir, cleanName)

	fileWriteMu.Lock()
	defer fileWriteMu.Unlock()

	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return "", fmt.Errorf("%w: %q", ErrFlowNotFound, cleanName)
		}
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: symlinks are not allowed (%q)", ErrInvalidFlow, cleanName)
	}
	if info.IsDir() {
		return "", fmt.Errorf("%w: %q is a directory", ErrInvalidFlow, cleanName)
	}
	if err := os.Remove(target); err != nil {
		return "", err
	}
	return cleanName, nil
}

func resolveSafeIncludeWritePath(includesDir, rel string) (absRoot, absTarget, cleanSlash string, err error) {
	absRoot, err = filepath.Abs(includesDir)
	if err != nil {
		return "", "", "", err
	}
	trimmed := strings.TrimSpace(rel)
	if strings.ContainsAny(trimmed, "\\\x00") {
		return "", "", "", fmt.Errorf("%w: invalid file path %q", ErrInvalidInclude, rel)
	}
	trimmed = strings.TrimPrefix(filepath.ToSlash(trimmed), "includes/")
	cleanRel := filepath.Clean(filepath.FromSlash(trimmed))
	if trimmed == "" || filepath.IsAbs(cleanRel) || cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return "", "", "", fmt.Errorf("%w: invalid file path %q", ErrInvalidInclude, rel)
	}
	cleanSlash = filepath.ToSlash(cleanRel)
	for _, seg := range strings.Split(cleanSlash, "/") {
		if seg == "" || strings.HasPrefix(seg, ".") {
			return "", "", "", fmt.Errorf("%w: hidden or dot paths (%q) are not allowed", ErrInvalidInclude, rel)
		}
	}

	absTarget = filepath.Join(absRoot, cleanRel)
	checkRel, err := filepath.Rel(absRoot, absTarget)
	if err != nil || checkRel == ".." || strings.HasPrefix(checkRel, ".."+string(filepath.Separator)) {
		return "", "", "", fmt.Errorf("%w: file path %q escapes includes directory", ErrInvalidInclude, rel)
	}
	cleanSlash = filepath.ToSlash(checkRel)
	if err := ensureNoSymlinksUnderRoot(absRoot, cleanSlash, ErrInvalidInclude); err != nil {
		return "", "", "", err
	}
	return absRoot, absTarget, cleanSlash, nil
}

func ensureNoSymlinksUnderRoot(absRoot, cleanSlash string, invalidSentinel error) error {
	realRoot, rootErr := filepath.EvalSymlinks(absRoot)
	cur := absRoot
	deepestExisting := ""
	if rootErr == nil {
		deepestExisting = realRoot
	}

	segs := strings.Split(cleanSlash, "/")
	for i, seg := range segs {
		cur = filepath.Join(cur, seg)
		fi, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				break
			}
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlinks are not allowed (%q)", invalidSentinel, cleanSlash)
		}
		if i < len(segs)-1 && !fi.IsDir() {
			return fmt.Errorf("%w: parent path %q is not a directory", invalidSentinel, filepath.ToSlash(strings.Join(segs[:i+1], "/")))
		}
		if fi.IsDir() && rootErr == nil {
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return evalErr
			}
			deepestExisting = resolved
		}
	}

	if rootErr == nil && deepestExisting != "" && deepestExisting != realRoot && !strings.HasPrefix(deepestExisting, realRoot+string(filepath.Separator)) {
		return fmt.Errorf("%w: path %q escapes root directory via symlink", invalidSentinel, cleanSlash)
	}
	return nil
}

// SaveInclude atomically writes content under includesDir up to MaxIncludePreviewBytes.
func SaveInclude(includesDir, relPath, content string) (created bool, cleanPath string, size int64, err error) {
	return SaveIncludeWithMode(includesDir, relPath, content, WriteModeUpsert, "")
}

// SaveIncludeWithMode normalizes CRLF to LF, enforces size/path/mode/SHA checks, and atomically writes content under includesDir.
func SaveIncludeWithMode(includesDir, relPath, content string, mode WriteMode, expectedBaseSHA string) (created bool, cleanPath string, size int64, err error) {
	normalized := NormalizeLF(content)
	if int64(len(normalized)) > MaxIncludePreviewBytes {
		return false, "", 0, fmt.Errorf("%w: content exceeds %d byte limit", ErrInvalidInclude, MaxIncludePreviewBytes)
	}
	_, target, cleanPath, err := resolveSafeIncludeWritePath(includesDir, relPath)
	if err != nil {
		return false, "", 0, err
	}

	fileWriteMu.Lock()
	defer fileWriteMu.Unlock()

	created, err = checkTargetForWrite(target, ErrInvalidInclude, cleanPath, mode, expectedBaseSHA)
	if err != nil {
		return false, "", 0, err
	}

	if err := writeFileAtomic(target, []byte(normalized)); err != nil {
		return false, "", 0, err
	}
	return created, cleanPath, int64(len(normalized)), nil
}

// DeleteInclude safely removes a shared file inside includesDir.
func DeleteInclude(includesDir, relPath string) (string, error) {
	_, target, cleanPath, err := resolveSafeIncludeWritePath(includesDir, relPath)
	if err != nil {
		return "", err
	}

	fileWriteMu.Lock()
	defer fileWriteMu.Unlock()

	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return "", fmt.Errorf("%w: %q", ErrIncludeNotFound, relPath)
		}
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: symlinks are not allowed (%q)", ErrInvalidInclude, relPath)
	}
	if info.IsDir() {
		return "", fmt.Errorf("%w: %q is a directory", ErrInvalidInclude, relPath)
	}
	if err := os.Remove(target); err != nil {
		return "", err
	}
	return cleanPath, nil
}
