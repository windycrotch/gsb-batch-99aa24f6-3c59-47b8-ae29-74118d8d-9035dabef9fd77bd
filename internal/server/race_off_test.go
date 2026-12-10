//go:build !race

package server_test

// raceEnabled reports whether the test binary was built with the race
// detector. The detector's instrumentation inflates latency several-fold, so
// timing-budget tests relax their budgets when it is on.
const raceEnabled = false
