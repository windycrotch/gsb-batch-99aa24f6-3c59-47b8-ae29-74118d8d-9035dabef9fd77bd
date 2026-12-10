//go:build !windows

package main

import "time"

// nowNanos returns a monotonic timestamp in nanoseconds.
func nowNanos() int64 { return time.Now().UnixNano() }
