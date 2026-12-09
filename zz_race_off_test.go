//go:build !race

package zero_test

// raceDetector is false for normal builds. Timing SLO assertions use the
// strict acceptance budgets in that mode.
const raceDetector = false
