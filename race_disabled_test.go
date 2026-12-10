//go:build !race

package warnlist

// awRaceEnabled is false for ordinary (non-race) test builds.
const awRaceEnabled = false
