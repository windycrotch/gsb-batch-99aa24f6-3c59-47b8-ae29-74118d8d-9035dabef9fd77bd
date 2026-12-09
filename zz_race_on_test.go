//go:build race

package zero_test

// raceDetector is true when the test binary is built with -race. The race
// instrumentation substantially slows scheduling and timers, so wall-clock
// SLO assertions (latency percentiles, idle-timeout bounds) are relaxed in
// this mode; correctness and the absence of data races are still verified.
const raceDetector = true
