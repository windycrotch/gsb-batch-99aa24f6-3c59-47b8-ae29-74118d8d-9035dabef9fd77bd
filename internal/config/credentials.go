package config

import (
	"fmt"
	"os"
	"strings"
)

// isAbsolutePath reports whether path is absolute in a platform-independent
// way. It accepts both POSIX root paths ("/etc/...") and Windows drive-rooted
// paths ("C:\...") so configuration written for either platform validates
// consistently in tests and on the host OS.
func isAbsolutePath(path string) bool {
	if strings.HasPrefix(path, "/") || strings.HasPrefix(path, `\`) {
		return true
	}
	// Windows drive letter root, e.g. C:\ or C:/.
	if len(path) >= 3 && path[1] == ':' && (path[2] == '\\' || path[2] == '/') {
		return true
	}
	return false
}

// validateFilePath guards secret file paths against directory traversal and
// non-absolute locations. An empty path is rejected: callers that treat "no
// file configured" as valid must check for emptiness before calling.
func validateFilePath(path string) error {
	if path == "" {
		return fmt.Errorf("invalid file path: path is empty")
	}

	// Reject null bytes which can confuse OS-level path handling.
	if strings.ContainsRune(path, 0) {
		return fmt.Errorf("invalid file path: contains null byte")
	}

	// Every referenced secret file must be absolute so its location cannot
	// depend on the process working directory.
	if !isAbsolutePath(path) {
		return fmt.Errorf("file path must be absolute: %q", path)
	}

	// Reject any traversal segment rather than relying on lexical Clean,
	// which would otherwise collapse ".." into a different target.
	if strings.Contains(path, "..") {
		return fmt.Errorf("invalid file path: directory traversal not allowed: %q", path)
	}

	return nil
}

// readSecretFile reads and trims a secret from an absolute file path. An
// empty path means no file source is configured and yields no value/error.
func readSecretFile(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	if err := validateFilePath(path); err != nil {
		return "", err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read secret file %q: %w", path, err)
	}

	// Trim surrounding whitespace/newlines so a trailing newline in the
	// secret file does not become part of the credential.
	return strings.TrimSpace(string(data)), nil
}

// ResolveSecret resolves a secret value from, in priority order:
//  1. the explicit value
//  2. the contents of the file at filePath
//  3. the environment variable named envVar
//
// An envVar that is explicitly named but unset/empty is an error, mirroring
// the failure mode of a misconfigured explicit file path.
func ResolveSecret(value, envVar, filePath string) (string, error) {
	// An explicit value always wins.
	if value != "" {
		return value, nil
	}

	// A configured file takes precedence over the environment variable.
	if filePath != "" {
		secret, err := readSecretFile(filePath)
		if err != nil {
			return "", err
		}
		return secret, nil
	}

	// Fall back to the named environment variable.
	if envVar != "" {
		secret, ok := os.LookupEnv(envVar)
		if !ok || secret == "" {
			return "", fmt.Errorf("environment variable %q is set but empty", envVar)
		}
		return secret, nil
	}

	return "", nil
}

// ResolveSecretWithFallback behaves like ResolveSecret but consults
// fallbackEnv when none of the primary sources yield a value. A fallback
// environment variable that is empty simply yields an empty secret rather
// than an error. A primary-source file error is suppressed only when the
// fallback variable is set to a non-empty value; with no usable fallback the
// original file error is returned.
func ResolveSecretWithFallback(value, envVar, filePath, fallbackEnv string) (string, error) {
	// An explicit value always wins, including over the fallback.
	if value != "" {
		return value, nil
	}

	// A configured file takes precedence over environment sources.
	if filePath != "" {
		secret, err := readSecretFile(filePath)
		if err == nil {
			return secret, nil
		}
		// The file could not be read. Use the fallback only if it actually
		// carries a value; otherwise surface the underlying file error.
		if fallbackEnv != "" {
			if fallback, ok := os.LookupEnv(fallbackEnv); ok && fallback != "" {
				return fallback, nil
			}
		}
		return "", err
	}

	// A named primary environment variable wins over the fallback when it
	// carries a value; an empty one falls through to the fallback.
	if envVar != "" {
		if secret, ok := os.LookupEnv(envVar); ok && secret != "" {
			return secret, nil
		}
	}

	// Last resort: the fallback environment variable. An empty value is fine.
	if fallbackEnv != "" {
		return os.Getenv(fallbackEnv), nil
	}

	return "", nil
}
