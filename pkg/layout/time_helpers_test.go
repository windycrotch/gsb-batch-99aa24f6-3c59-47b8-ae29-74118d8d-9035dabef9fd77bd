package layout_test

import "time"

// timeReflow runs fn once and returns its elapsed duration in nanoseconds.
func timeReflow(fn func()) int64 {
	start := time.Now()
	fn()
	return time.Since(start).Nanoseconds()
}
