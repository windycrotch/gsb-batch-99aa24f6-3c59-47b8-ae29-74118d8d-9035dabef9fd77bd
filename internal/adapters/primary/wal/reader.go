package wal

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/core/ports"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// WatermarkPrefix is the pg_logical_emit_message prefix used for backfill
// watermarks.
const WatermarkPrefix = "gtc-backfill"

type Config struct {
	DatabaseURL         string
	SlotName            string
	PublicationName     string
	StandbyTimeout      time.Duration
	ReconnectBackoff    time.Duration
	MaxReconnectBackoff time.Duration
	AutoCreateSlot      bool
	AutoCreatePub       bool
	SlotRetryInterval   time.Duration
	SlotRetryTimeout    time.Duration
	// Controller, when set, interleaves backfill chunks with the live
	// stream (see ports.BackfillController).
	Controller ports.BackfillController
	// SchemaObserver, when set, is notified of DDL changes detected on
	// published tables.
	SchemaObserver ports.SchemaObserver
	// StreamStarted, when set, is called after replication is (re)established.
	// slotCreated reports whether this run created the replication slot —
	// true only on the very first start against a fresh database.
	StreamStarted func(slotCreated bool)
	// MaxBatchEvents caps the events handed to the sinks at once.
	MaxBatchEvents int
	// BatchLinger is the longest an event waits for its batch to fill
	// before the batch is handed over anyway.
	BatchLinger time.Duration
}

const (
	defaultMaxBatchEvents = 5000
	defaultBatchLinger    = 10 * time.Millisecond
)

type Reader struct {
	config      Config
	logger      *slog.Logger
	conn        *pgconn.PgConn
	decoder     *Decoder
	clientLSN   atomic.Uint64
	streaming   atomic.Bool
	slotCreated bool
	shutdown    chan struct{}
	done        chan struct{}
	stopOnce    sync.Once
}

func NewReader(cfg Config, logger *slog.Logger) *Reader {
	return &Reader{
		config:   cfg,
		logger:   logger.With(slog.String("component", "wal_reader")),
		decoder:  NewDecoder(),
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
	}
}

func (r *Reader) Start(ctx context.Context, driver ports.BatchDriver) error {
	defer close(r.done)
	defer r.closeConnection()

	r.logger.Info("starting WAL reader",
		slog.String("slot_name", r.config.SlotName),
		slog.String("publication", r.config.PublicationName),
		slog.Duration("standby_timeout", r.config.StandbyTimeout),
	)

	backoff := r.config.ReconnectBackoff
	if backoff == 0 {
		backoff = time.Second
	}
	maxBackoff := r.config.MaxReconnectBackoff
	if maxBackoff == 0 {
		maxBackoff = 30 * time.Second
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.shutdown:
			return nil
		default:
		}

		if err := r.connect(ctx); err != nil {
			r.logger.Error("connection failed", slog.String("error", err.Error()))
			r.waitWithBackoff(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		if err := r.setupReplication(ctx); err != nil {
			r.logger.Error("replication setup failed", slog.String("error", err.Error()))
			r.closeConnection()
			r.waitWithBackoff(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		backoff = r.config.ReconnectBackoff
		if backoff == 0 {
			backoff = time.Second
		}

		if r.config.StreamStarted != nil {
			r.config.StreamStarted(r.slotCreated)
		}

		r.logger.Info("WAL streaming started, listening for changes")
		if err := r.streamLoop(ctx, driver); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("stream loop failed, will reconnect and replay from last confirmed LSN",
				slog.String("error", err.Error()),
				slog.Duration("backoff", backoff),
			)
			r.closeConnection()
			r.waitWithBackoff(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		return nil
	}
}

func (r *Reader) waitWithBackoff(ctx context.Context, backoff time.Duration) {
	select {
	case <-ctx.Done():
	case <-r.shutdown:
	case <-time.After(backoff):
	}
}

func (r *Reader) closeConnection() {
	if r.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = r.conn.Close(ctx)
		cancel()
		r.conn = nil
	}
}

func (r *Reader) connect(ctx context.Context) error {
	r.logger.Debug("connecting to PostgreSQL")

	conn, err := pgconn.Connect(ctx, r.config.DatabaseURL)
	if err != nil {
		return fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	r.conn = conn
	r.logger.Info("connected to PostgreSQL")
	return nil
}

func (r *Reader) setupReplication(ctx context.Context) error {
	r.logger.Debug("identifying system")

	sysident, err := pglogrepl.IdentifySystem(ctx, r.conn)
	if err != nil {
		return fmt.Errorf("identify system failed: %w", err)
	}

	r.logger.Info("system identified",
		slog.String("system_id", sysident.SystemID),
		slog.Int("timeline", int(sysident.Timeline)),
		slog.String("xlog_pos", sysident.XLogPos.String()),
		slog.String("db_name", sysident.DBName),
	)

	if err := r.ensurePublication(ctx); err != nil {
		return err
	}

	startLSN, err := r.ensureReplicationSlot(ctx)
	if err != nil {
		return err
	}

	if err := r.startReplicationWithRetry(ctx, startLSN); err != nil {
		return err
	}

	r.clientLSN.Store(uint64(startLSN))
	r.logger.Info("replication started", slog.String("lsn", startLSN.String()))
	return nil
}

// quoteLiteral makes a string safe to embed in a simple-protocol query.
// Replication connections reject the extended query protocol (parameterized
// queries), so catalog checks on r.conn must be plain SQL.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// readSimpleQuery runs one simple-protocol query and returns its rows.
func readSimpleQuery(ctx context.Context, conn *pgconn.PgConn, sql string) ([][][]byte, error) {
	results, err := conn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, nil
	}
	return results[0].Rows, nil
}

func (r *Reader) ensurePublication(ctx context.Context) error {
	rows, err := readSimpleQuery(ctx, r.conn, fmt.Sprintf(
		"SELECT 1 FROM pg_publication WHERE pubname = %s",
		quoteLiteral(r.config.PublicationName),
	))
	if err != nil {
		return fmt.Errorf("check publication failed: %w", err)
	}

	if len(rows) > 0 {
		r.logger.Info("publication exists", slog.String("publication", r.config.PublicationName))
		return nil
	}

	if !r.config.AutoCreatePub {
		return fmt.Errorf(
			"publication %q does not exist and auto-create is disabled",
			r.config.PublicationName,
		)
	}

	r.logger.Info("creating publication", slog.String("publication", r.config.PublicationName))
	result := r.conn.Exec(ctx, fmt.Sprintf(
		"CREATE PUBLICATION %s FOR ALL TABLES",
		pgx.Identifier{r.config.PublicationName}.Sanitize(),
	))
	if _, err := result.ReadAll(); err != nil {
		return fmt.Errorf("create publication failed: %w", err)
	}

	r.logger.Info("publication created", slog.String("publication", r.config.PublicationName))
	return nil
}

func (r *Reader) ensureReplicationSlot(ctx context.Context) (pglogrepl.LSN, error) {
	rows, err := readSimpleQuery(ctx, r.conn, fmt.Sprintf(
		"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = %s",
		quoteLiteral(r.config.SlotName),
	))
	if err != nil {
		return 0, fmt.Errorf("check replication slot failed: %w", err)
	}

	if len(rows) > 0 && len(rows[0]) > 0 {
		lsnStr := string(rows[0][0])
		startLSN, parseErr := pglogrepl.ParseLSN(lsnStr)
		if parseErr != nil {
			return 0, fmt.Errorf("parse confirmed_flush_lsn failed: %w", parseErr)
		}
		r.logger.Info("replication slot exists",
			slog.String("slot_name", r.config.SlotName),
			slog.String("confirmed_flush_lsn", startLSN.String()),
		)
		return startLSN, nil
	}

	if !r.config.AutoCreateSlot {
		return 0, fmt.Errorf(
			"replication slot %q does not exist and auto-create is disabled",
			r.config.SlotName,
		)
	}

	r.logger.Info("creating replication slot", slog.String("slot_name", r.config.SlotName))
	slotResult, err := pglogrepl.CreateReplicationSlot(
		ctx,
		r.conn,
		r.config.SlotName,
		"pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: false},
	)
	if err != nil {
		return 0, fmt.Errorf("create replication slot failed: %w", err)
	}
	r.slotCreated = true

	startLSN, err := pglogrepl.ParseLSN(slotResult.ConsistentPoint)
	if err != nil {
		return 0, fmt.Errorf("parse consistent_point failed: %w", err)
	}

	r.logger.Info("replication slot created",
		slog.String("slot_name", r.config.SlotName),
		slog.String("consistent_point", startLSN.String()),
	)
	return startLSN, nil
}

func (r *Reader) startReplicationWithRetry(ctx context.Context, startLSN pglogrepl.LSN) error {
	// Streaming of in-progress transactions is deliberately not requested:
	// streamed changes can belong to transactions that later abort, and
	// delivering them to sinks before commit would publish phantom data.
	// Logical decoding messages are enabled for backfill watermarks.
	pluginArguments := []string{
		"proto_version '2'",
		fmt.Sprintf("publication_names '%s'", r.config.PublicationName),
		"messages 'true'",
	}

	deadline := time.Now().Add(r.config.SlotRetryTimeout)

	for {
		r.logger.Debug("starting replication", slog.String("start_lsn", startLSN.String()))

		err := pglogrepl.StartReplication(
			ctx,
			r.conn,
			r.config.SlotName,
			startLSN,
			pglogrepl.StartReplicationOptions{PluginArgs: pluginArguments},
		)
		if err == nil {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("start replication failed after timeout: %w", err)
		}

		r.logger.Warn("replication slot busy, retrying",
			slog.String("error", err.Error()),
			slog.Duration("retry_in", r.config.SlotRetryInterval),
		)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.config.SlotRetryInterval):
		}
	}
}

// pendingUnit is one ordered item the reader has dispatched but not yet
// confirmed. Event units carry a sequence the driver reports through its
// frontier; ack-only units (seq 0, no events) become confirmable once every
// preceding event unit has settled.
type pendingUnit struct {
	seq       uint64
	ack       pglogrepl.LSN // 0: nothing to confirm
	watermark []byte        // reported delivered once the frontier reaches seq
}

// streamLoop reads the replication stream and dispatches ordered units to the
// sink driver. A batch closes when it reaches MaxBatchEvents, when BatchLinger
// has passed since its first event, or before a backfill watermark is handled;
// under load the socket backlog fills each batch, and when the stream is quiet
// the linger bounds the added latency. A batch may span transactions and may
// hold part of a large one.
//
// Each unit gets a gap-free sequence number. The driver fans each unit out to
// independent per-sink lanes: an unavailable sink stalls only its own lane and
// applies backpressure only when that lane's bounded queue fills, while this
// goroutine keeps sole use of the connection and keeps sending keepalives.
// Positions are confirmed only after the frontier reaches the unit carrying
// them, so every event before a confirmed LSN was applied by every sink and
// delivery stays at-least-once.
func (r *Reader) streamLoop(ctx context.Context, driver ports.BatchDriver) error {
	r.streaming.Store(true)
	defer r.streaming.Store(false)

	if r.config.Controller != nil {
		r.config.Controller.OnStreamStart()
		defer r.config.Controller.OnStreamStop()
	}

	maxBatch := r.config.MaxBatchEvents
	if maxBatch <= 0 {
		maxBatch = defaultMaxBatchEvents
	}
	linger := r.config.BatchLinger
	if linger <= 0 {
		linger = defaultBatchLinger
	}

	confirm := func(lsn pglogrepl.LSN) {
		if uint64(lsn) > r.clientLSN.Load() {
			r.clientLSN.Store(uint64(lsn))
			metrics.LastProcessedLSN.Set(float64(lsn))
		}
	}

	// Frontier bookkeeping. pending holds units in sequence order; nextSeq is
	// the gap-free sequence of the last event unit dispatched.
	var (
		pending     []pendingUnit
		nextSeq     uint64
		eventsProcd int64
		frontierCh  = driver.Frontier()
	)

	// settle advances confirmation up to the latest frontier by delegating to
	// the connection-free settlePending helper, which also fires any backfill
	// watermark riding on a now-confirmed unit.
	settle := func(frontier uint64) {
		pending = r.settlePending(pending, frontier, confirm)
	}

	nextDeadline := time.Now().Add(r.config.StandbyTimeout)
	keepalive := func() error {
		if err := r.sendStandbyStatus(ctx); err != nil {
			r.logger.Error("failed to send standby status", slog.String("error", err.Error()))
			return err
		}
		nextDeadline = time.Now().Add(r.config.StandbyTimeout)
		return nil
	}

	// dispatch hands one unit to the driver and records it as pending. Event
	// units get a gap-free sequence; an ack-only unit (no events) is queued
	// without a sequence and settles after every earlier unit. When a stalled
	// sink lane exerts backpressure (its bounded queue is full), Dispatch
	// blocks; this wrapper keeps sending PostgreSQL keepalives while it waits,
	// so however long the outage lasts the replication connection never times
	// out and the slot keeps the unconfirmed changes.
	dispatch := func(events []domain.CDCEvent, ack pglogrepl.LSN, watermark []byte) error {
		u := pendingUnit{ack: ack, watermark: watermark}
		if len(events) > 0 {
			nextSeq++
			u.seq = nextSeq
			if err := r.dispatchWithKeepalive(ctx, driver, u.seq, events, keepalive, func() time.Time {
				return nextDeadline
			}); err != nil {
				return err
			}
			eventsProcd += int64(len(events))
		}
		pending = append(pending, u)
		return nil
	}

	var (
		batch      []domain.CDCEvent
		flushAt    time.Time     // when the open batch must be handed over
		pendingAck pglogrepl.LSN // confirmable once everything before it is handled
	)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		events := batch
		// A fresh slice: the sink lanes own the old one (shared read-only).
		batch = nil
		flushAt = time.Time{}
		ack := pendingAck
		pendingAck = 0
		return dispatch(events, ack, nil)
	}

	for {
		// Apply any frontier advances before deciding what to do next.
		select {
		case frontier := <-frontierCh:
			settle(frontier)
		default:
		}

		select {
		case <-r.shutdown:
			r.logger.Info(
				"shutdown signal received",
				slog.Int64("events_processed", eventsProcd),
			)
			return nil
		case <-ctx.Done():
			r.logger.Info("context cancelled", slog.Int64("events_processed", eventsProcd))
			return ctx.Err()
		default:
		}

		now := time.Now()
		if len(batch) > 0 && !now.Before(flushAt) {
			if err := flush(); err != nil {
				return err
			}
		}

		if !now.Before(nextDeadline) {
			if err := keepalive(); err != nil {
				return err
			}
		}

		receiveBy := nextDeadline
		if len(batch) > 0 && flushAt.Before(receiveBy) {
			receiveBy = flushAt
		}
		// Wake promptly when there is something to confirm or a frontier may
		// advance, while still bounding the wait by the keepalive deadline.
		if (pendingAck > 0 && len(batch) == 0) || len(pending) > 0 {
			if soon := now.Add(50 * time.Millisecond); soon.Before(receiveBy) {
				receiveBy = soon
			}
		}
		msgCtx, cancel := context.WithDeadline(ctx, receiveBy)
		rawMsg, err := r.conn.ReceiveMessage(msgCtx)
		cancel()

		if err != nil {
			if ctx.Err() != nil {
				// Shutdown: not a stream failure.
				return ctx.Err()
			}
			if pgconn.Timeout(err) {
				// A timeout may just mean no WAL arrived; still drain a pending
				// frontier advance before looping.
				select {
				case frontier := <-frontierCh:
					settle(frontier)
				default:
				}
				continue
			}
			r.logger.Error("receive message failed", slog.String("error", err.Error()))
			return fmt.Errorf("receive message failed: %w", err)
		}

		if errMsg, ok := rawMsg.(*pgproto3.ErrorResponse); ok {
			r.logger.Error("postgres WAL error",
				slog.String("severity", errMsg.Severity),
				slog.String("code", errMsg.Code),
				slog.String("message", errMsg.Message),
				slog.String("detail", errMsg.Detail),
			)
			return fmt.Errorf("postgres WAL error: %s", errMsg.Message)
		}

		result, err := r.decoder.Decode(rawMsg)
		if err != nil {
			r.logger.Error("decode failed", slog.String("error", err.Error()))
			return fmt.Errorf("decode failed: %w", err)
		}

		// Schema changes are advisory and never fail the stream: they
		// cannot be re-derived on redelivery, so a failing observer would
		// stall replication forever without recovering the notification.
		if r.config.SchemaObserver != nil {
			for _, change := range result.SchemaChanges {
				r.config.SchemaObserver.OnSchemaChange(ctx, change)
			}
		}

		for _, event := range result.Events {
			if r.config.Controller != nil {
				r.config.Controller.ObserveEvent(event)
			}
			if len(batch) == 0 {
				batch = make([]domain.CDCEvent, 0, min(maxBatch, 256))
				flushAt = time.Now().Add(linger)
			}
			batch = append(batch, event)
			if len(batch) >= maxBatch {
				if err := flush(); err != nil {
					return err
				}
			}
		}

		if msg := result.Message; msg != nil && msg.Prefix == WatermarkPrefix && r.config.Controller != nil {
			// Backfill chunk rows are emitted at the high-watermark position,
			// dispatched behind every live event streamed before it. If the
			// stream is torn down before the frontier reaches the watermark,
			// the coordinator retries the chunk with fresh watermarks.
			if err := flush(); err != nil {
				return err
			}
			events := r.config.Controller.HandleWatermark(msg.LSN.String(), msg.Content)
			for start := 0; ; start += maxBatch {
				end := min(start+maxBatch, len(events))
				part := events[start:end]
				var wm []byte
				if end == len(events) {
					wm = msg.Content
				}
				if err := dispatch(part, 0, wm); err != nil {
					return err
				}
				if end == len(events) {
					break
				}
			}
		}

		if result.AckLSN > 0 && result.AckLSN > pendingAck {
			pendingAck = result.AckLSN
		}
		// An ack with no open batch is rideable on a zero-event unit so it can
		// be confirmed once every earlier unit is applied.
		if pendingAck > 0 && len(batch) == 0 {
			ack := pendingAck
			pendingAck = 0
			if err := dispatch(nil, ack, nil); err != nil {
				return err
			}
		}
		if result.ServerWALEnd > 0 {
			if lag := int64(uint64(result.ServerWALEnd) - r.clientLSN.Load()); lag >= 0 {
				metrics.WALLagBytes.Set(float64(lag))
			}
		}

		if result.RequestReply {
			if err := keepalive(); err != nil {
				return err
			}
		}
	}
}

// settlePending releases every pending unit the frontier has reached, in
// order. Event units (seq > 0) are released once the frontier reaches their
// sequence; an ack-only unit (seq 0) is released as soon as it reaches the
// head, because every preceding event unit has by then settled. Released
// watermarks are reported delivered and released LSNs confirmed through the
// supplied callback. It returns the units still unconfirmed. This is the
// at-least-once guarantee: a position is confirmed only when every event up to
// it was applied by every sink lane.
func (r *Reader) settlePending(pending []pendingUnit, frontier uint64, confirm func(pglogrepl.LSN)) []pendingUnit {
	for len(pending) > 0 {
		u := pending[0]
		if u.seq > frontier {
			return pending
		}
		pending = pending[1:]
		if u.watermark != nil && r.config.Controller != nil {
			r.config.Controller.WatermarkDelivered(u.watermark)
		}
		if u.ack > 0 {
			confirm(u.ack)
		}
	}
	return pending
}

// dispatchWithKeepalive calls driver.Dispatch but keeps the replication
// connection alive when a stalled sink lane applies backpressure. Dispatch
// runs on a goroutine; this goroutine services the standby-status deadline
// until the unit is accepted, the context ends, or a keepalive fails. The
// driver's own offer() also returns on context cancellation, so shutdown still
// interrupts the wait promptly.
func (r *Reader) dispatchWithKeepalive(
	ctx context.Context,
	driver ports.BatchDriver,
	seq uint64,
	events []domain.CDCEvent,
	keepalive func() error,
	deadline func() time.Time,
) error {
	accepted := make(chan error, 1)
	go func() { accepted <- driver.Dispatch(ctx, seq, events) }()

	var result error
	for {
		wait := time.Until(deadline())
		if wait < 0 {
			wait = 0
		}
		timer := time.NewTimer(wait)
		select {
		case err := <-accepted:
			timer.Stop()
			return err
		case <-ctx.Done():
			timer.Stop()
			result = ctx.Err()
		case <-r.shutdown:
			timer.Stop()
			result = nil
		case <-timer.C:
			if err := keepalive(); err != nil {
				result = err
			}
		}
		// On shutdown/context/keepalive failure the Dispatch goroutine unwinds
		// through the same cancellation (the driver's offer selects on it);
		// wait for it so it never leaks, then surface the cause.
		if result != nil {
			<-accepted
			return result
		}
	}
}

func (r *Reader) sendStandbyStatus(ctx context.Context) error {
	lsn := pglogrepl.LSN(r.clientLSN.Load())

	r.logger.Debug("sending standby status", slog.String("lsn", lsn.String()))

	return pglogrepl.SendStandbyStatusUpdate(
		ctx,
		r.conn,
		pglogrepl.StandbyStatusUpdate{WALWritePosition: lsn},
	)
}

// Stop signals the reader to shut down and waits for the streaming goroutine
// to exit (bounded by ctx). The connection is owned and closed by Start's
// goroutine; closing it here would race with an in-flight ReceiveMessage.
func (r *Reader) Stop(ctx context.Context) error {
	r.logger.Info("stopping WAL reader")
	r.stopOnce.Do(func() { close(r.shutdown) })

	select {
	case <-r.done:
		r.logger.Info("WAL reader stopped")
		return nil
	case <-ctx.Done():
		r.logger.Warn("timed out waiting for WAL reader to stop")
		return ctx.Err()
	}
}

func (r *Reader) CurrentLSN() string {
	return pglogrepl.LSN(r.clientLSN.Load()).String()
}

// Streaming reports whether the reader currently has a live replication
// stream. Used for readiness checks.
func (r *Reader) Streaming() bool {
	return r.streaming.Load()
}
