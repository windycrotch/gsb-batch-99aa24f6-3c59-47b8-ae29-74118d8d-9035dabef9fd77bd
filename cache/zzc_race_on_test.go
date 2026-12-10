//go:build race

package cache

// zzcUnderRace is true when the test binary was built with the race detector.
// Timing budgets that describe production (non-instrumented) latency are
// relaxed under -race because instrumentation inflates scheduling and I/O.
const zzcUnderRace = true
