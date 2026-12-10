//go:build race

package warnlist

// awRaceEnabled reports whether the test binary was built with the race
// detector. Race instrumentation adds large per-operation overhead, so the
// strict latency budget assertion is skipped under it; the race-enabled probe
// still runs all concurrency and lifecycle tests repeatedly.
const awRaceEnabled = true
