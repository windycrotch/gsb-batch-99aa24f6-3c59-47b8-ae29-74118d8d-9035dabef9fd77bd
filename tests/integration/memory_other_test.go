//go:build integration && !windows
// +build integration,!windows

package integration

// processWorkingSetBytes is only implemented on Windows, where the evaluation
// runs. On other platforms the load test falls back to the test process's
// own heap growth.
func processWorkingSetBytes(pid int) (int64, bool) {
	_ = pid
	return 0, false
}
