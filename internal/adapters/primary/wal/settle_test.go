package wal

import (
	"log/slog"
	"testing"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/jackc/pglogrepl"
)

func newSettleReader() *Reader {
	return &Reader{
		logger: slog.Default(),
	}
}

func TestSettlePendingConfirmsOnlyUpToFrontier(t *testing.T) {
	r := newSettleReader()

	var confirmed []pglogrepl.LSN
	confirm := func(lsn pglogrepl.LSN) { confirmed = append(confirmed, lsn) }

	pending := []pendingUnit{
		{seq: 1, ack: pglogrepl.LSN(100)},
		{seq: 2, ack: pglogrepl.LSN(200)},
		{seq: 3, ack: pglogrepl.LSN(300)},
		{seq: 4, ack: pglogrepl.LSN(400)},
	}

	// Frontier at 2: only the first two units may confirm, in order.
	out := r.settlePending(pending, 2, confirm)
	if len(out) != 2 || out[0].seq != 3 || out[1].seq != 4 {
		t.Fatalf("expected seqs 3,4 to remain pending, got %+v", out)
	}
	if got, want := len(confirmed), 2; got != want {
		t.Fatalf("confirmed %d LSNs, want %d", got, want)
	}
	if confirmed[0] != pglogrepl.LSN(100) || confirmed[1] != pglogrepl.LSN(200) {
		t.Errorf("confirms out of order: %v", confirmed)
	}

	// Frontier never moves backward; settling again at 2 changes nothing.
	out2 := r.settlePending(out, 2, confirm)
	if len(out2) != 2 {
		t.Fatalf("idempotent settle must not release more, got %+v", out2)
	}
	if len(confirmed) != 2 {
		t.Errorf("no further confirms expected, got %v", confirmed)
	}

	// Catch up fully.
	out3 := r.settlePending(out2, 4, confirm)
	if len(out3) != 0 {
		t.Fatalf("all units should settle, got %+v", out3)
	}
	if len(confirmed) != 4 || confirmed[3] != pglogrepl.LSN(400) {
		t.Errorf("final confirms wrong: %v", confirmed)
	}
}

func TestSettlePendingAckOnlyUnitWaitsForPrecedingEvents(t *testing.T) {
	r := newSettleReader()

	var confirmed []pglogrepl.LSN
	confirm := func(lsn pglogrepl.LSN) { confirmed = append(confirmed, lsn) }

	// An ack-only unit (seq 0) sitting behind an event unit must not confirm
	// until the event unit settles.
	pending := []pendingUnit{
		{seq: 1, ack: pglogrepl.LSN(100)},
		{seq: 0, ack: pglogrepl.LSN(150)}, // ack riding after event 1
		{seq: 2, ack: pglogrepl.LSN(200)},
	}

	out := r.settlePending(pending, 1, confirm)
	// Both seq 1 and the head ack-only unit settle; seq 2 remains.
	if len(out) != 1 || out[0].seq != 2 {
		t.Fatalf("expected only seq 2 to remain, got %+v", out)
	}
	if len(confirmed) != 2 || confirmed[0] != 100 || confirmed[1] != 150 {
		t.Errorf("ack-only unit must confirm after preceding event, got %v", confirmed)
	}
}

func TestSettlePendingReportsWatermarkOnce(t *testing.T) {
	var delivered [][]byte
	r := &Reader{
		logger: slog.Default(),
		config: Config{Controller: &watermarkController{onDelivered: func(c []byte) {
			delivered = append(delivered, c)
		}}},
	}
	confirm := func(pglogrepl.LSN) {}

	wm := []byte("chunk-7")
	pending := []pendingUnit{
		{seq: 1, watermark: wm},
		{seq: 2},
	}

	out := r.settlePending(pending, 1, confirm)
	if len(out) != 1 {
		t.Fatalf("seq 2 should remain, got %+v", out)
	}
	if len(delivered) != 1 || string(delivered[0]) != "chunk-7" {
		t.Errorf("watermark must be reported exactly once on settle, got %v", delivered)
	}

	// Settling the rest must not redeliver the already-fired watermark.
	_ = r.settlePending(out, 2, confirm)
	if len(delivered) != 1 {
		t.Errorf("watermark redelivered, got %v", delivered)
	}
}

// watermarkController is a minimal BackfillController for settlement tests.
type watermarkController struct {
	onDelivered func([]byte)
}

func (c *watermarkController) ObserveEvent(domain.CDCEvent)                     {}
func (c *watermarkController) HandleWatermark(string, []byte) []domain.CDCEvent { return nil }
func (c *watermarkController) WatermarkDelivered(content []byte) {
	if c.onDelivered != nil {
		c.onDelivered(content)
	}
}
func (c *watermarkController) OnStreamStart() {}
func (c *watermarkController) OnStreamStop()  {}
