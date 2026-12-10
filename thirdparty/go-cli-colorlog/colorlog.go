// Package clog is a minimal local replacement for
// github.com/dualface/go-cli-colorlog (v0.0.1).
//
// The upstream module only provides leveled, colorized wrappers around
// log.Printf. The build environment for this repository has no network
// access to fetch external modules, so this package re-implements the
// exact API surface used by go-gbc (PrintInfo / PrintWarn / PrintError)
// with plain leveled logging. Behavior is identical minus ANSI colors.
package clog

import (
    "fmt"
    "log"
    "os"
)

var logger = log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)

// PrintInfo logs an informational message.
func PrintInfo(format string, a ...interface{}) {
    logger.Printf("[INFO] %s", fmt.Sprintf(format, a...))
}

// PrintWarn logs a warning message.
func PrintWarn(format string, a ...interface{}) {
    logger.Printf("[WARN] %s", fmt.Sprintf(format, a...))
}

// PrintError logs an error message.
func PrintError(format string, a ...interface{}) {
    logger.Printf("[ERR ] %s", fmt.Sprintf(format, a...))
}
