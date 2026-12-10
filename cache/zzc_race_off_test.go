//go:build !race

package cache

// zzcUnderRace is false in ordinary (production-like) test builds, where the
// P95 first-byte budget is enforced at its full 300ms threshold.
const zzcUnderRace = false
