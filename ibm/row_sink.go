package ibm

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// queryRowSink adapts *plugin.QueryData to the inventory.RowSink interface
// used by the retry-aware paginated listers. The production streaming and
// row-limit/cancellation semantics are preserved exactly: StreamItem forwards
// to QueryData.StreamListItem and RowsRemaining reads the SDK query status
// (which also returns 0 when the context is cancelled).
type queryRowSink struct {
	d *plugin.QueryData
}

func (s queryRowSink) StreamItem(ctx context.Context, item any) {
	s.d.StreamListItem(ctx, item)
}

func (s queryRowSink) RowsRemaining(ctx context.Context) int64 {
	return s.d.RowsRemaining(ctx)
}
