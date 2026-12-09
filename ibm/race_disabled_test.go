//go:build !race

package ibm

// raceDetector is false for ordinary (non-race) test builds.
const raceDetector = false
