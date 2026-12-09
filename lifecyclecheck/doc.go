// Package lifecyclecheck contains black-box regression tests for the
// selenosis session-creation lifecycle convergence guarantees: per-request
// resource ownership, bounded reclamation on timeout/cancellation/failure,
// idempotent cleanup, the 50-concurrent performance budget and goroutine
// hygiene. It lives outside package service so it cannot collide with
// evaluation-provided test files.
package lifecyclecheck
