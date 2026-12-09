package ports

import (
	"context"
)

// WALReader consumes the PostgreSQL replication stream and drives a
// BatchDriver, assigning each ordered unit a gap-free sequence number and
// confirming the replication position only once the driver's frontier reaches
// the unit that carries it.
type WALReader interface {
	Start(ctx context.Context, driver BatchDriver) error
	Stop(ctx context.Context) error
	CurrentLSN() string
}
