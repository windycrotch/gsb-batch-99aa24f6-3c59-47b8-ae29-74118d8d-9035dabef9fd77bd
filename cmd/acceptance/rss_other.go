//go:build !windows

package main

import (
	"os"
	"strconv"
	"strings"
)

// residentBytes returns VmRSS from /proc/self/status on Linux; elsewhere it
// returns 0 (the bench report still includes Go heap stats).
func residentBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}
	return 0
}
