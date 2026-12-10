// Package tier2_v3 — interceptor.go
// NetworkHit carries a scored XHR/Fetch request candidate.
// The actual interception logic is in worker.go via rod.HijackRequests —
// this file only defines the shared data type used across the package.
package tier2_v3

// NetworkHit is a captured API request that passed the Stage 1 classifier.
type NetworkHit struct {
	URL        string
	Method     string
	Headers    map[string]string
	PostData   string
	Confidence float64

	// Seq is the request's arrival order within one probe window. It is
	// assigned when the request is first observed (before its response is
	// loaded) and is the deterministic tie-breaker when two candidates have
	// exactly equal confidence: the lower Seq arrived first and wins.
	Seq int64
}
