package flow

import (
	"context"
	"time"
)

// sweepInterval is how often the background janitor reclaims expired and
// invalidated flow records. It is a constant because the value is a health
// bound, not a security control: invalidation itself is transactional at
// the storage boundary, so a slower janitor cannot re-open a closed window.
const sweepInterval = time.Minute

// SweepOnce reclaims expired records and records invalidated by a
// connection lifecycle change. The storage janitor does both in one call, so
// one sweep always converges to "no stale records" regardless of how a
// record was orphaned. It returns the number removed.
func (s *Service) SweepOnce(ctx context.Context) (int64, error) {
	return s.store.DeleteExpired(ctx, s.now().Unix())
}

// RunSweeper reclaims expired and invalidated records every sweepInterval
// until ctx is done. It never fails the server: a sweep error is a cleaning
// problem, not a reason to stop serving logins, so the loop keeps going and
// the next cycle retries.
func (s *Service) RunSweeper(ctx context.Context) {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.SweepOnce(ctx)
		}
	}
}
