//go:build race

package ibm

// raceDetector is true when the test binary was built with the race detector
// (go test -race). Performance assertions scale their thresholds in that
// mode because instrumentation distorts wall-clock timings; the canonical
// SLO thresholds are enforced in the normal (non-race) test run and by
// BenchmarkMultiRegion output.
const raceDetector = true
