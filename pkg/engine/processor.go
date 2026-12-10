// Package engine is the KaflowSQL processing facade.
//
// The consistency-critical join protocol now lives in the transport-independent
// pkg/join package (durable WAL commit, deterministic result identities,
// coordinate deduplication, ordered lifecycle). This file keeps the historical
// Engine surface used by cmd/engine and the package's unit tests: the legacy
// row/edge structures, the emission bitmask helpers and the same NewEngine
// signature. ProcessIncomingEvent delegates to the join runtime, so the fixed
// semantics (at-most-once per coordinate, crash recovery via WAL, idempotent
// output) apply through this API as well.
package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/riferrei/srclient"

	"github.com/siqueiraa/KaflowSQL/pkg/duck"
	"github.com/siqueiraa/KaflowSQL/pkg/join"
	"github.com/siqueiraa/KaflowSQL/pkg/kafka"
	"github.com/siqueiraa/KaflowSQL/pkg/pipeline"
	"github.com/siqueiraa/KaflowSQL/pkg/schema"
	"github.com/siqueiraa/KaflowSQL/pkg/state"
	"github.com/siqueiraa/KaflowSQL/pkg/transport/kafka"
	"github.com/siqueiraa/KaflowSQL/pkg/ttlindex"
)

const (
	numShards = 256  // Number of shards for the legacy join index
	shardMask = 0xff // Bit mask for shard calculation (256-1)
)

/*─────────────────────────────────────────────────────────────────────────────*
|  Legacy types kept for the package tests and external callers               |
*─────────────────────────────────────────────────────────────────────────────*/

// Row is the immutable payload record for one Kafka event in the legacy
// in-memory row store.
type Row struct {
	Table        uint8          `json:"t"`
	Data         map[string]any `json:"d"`
	DedupeKey    string         `json:"k"`
	PresenceMask uint64         `json:"m"`
	Tombstone    bool           `json:"x"`
}

// joinKey is a pre-hashed 64-bit composite join key (legacy index).
type joinKey = uint64

// EdgeEntry keeps left/right rowID slices for one join key.
type EdgeEntry struct {
	mu       sync.RWMutex
	leftIDs  []uint64
	rightIDs []uint64
}

// edgeShard is a hash-table shard.
type edgeShard struct {
	mu    sync.RWMutex
	table map[joinKey]*EdgeEntry
}

/*─────────────────────────────────────────────────────────────────────────────*
|  Engine                                                                     |
*─────────────────────────────────────────────────────────────────────────────*/

// Engine wires the legacy-looking surface to the reliable join runtime.
type Engine struct {
	// static config
	pipeline pipeline.Pipeline
	plan     *pipeline.QueryPlan
	topics   []string
	slowDims map[string]bool
	fastDims map[string]bool

	stateManager  *state.RocksDBState
	buffer        *duck.Buffer
	schemaManager *schema.Manager
	duckEngine    *duck.DBEngine
	producer      *kafka.Producer
	schemaClient  *srclient.SchemaRegistryClient

	/* legacy zero-copy row store (kept for tests/inspection) */
	rows   map[uint64]*Row
	rowsMu sync.RWMutex
	nextID uint64

	/* legacy join index – still initialized and addressable by tests */
	edges [numShards]edgeShard

	/* TTL indices (legacy diagnostics; expiry is handled by the join window) */
	memoryTTLIndex     *ttlindex.Index
	persistentTTLIndex *ttlindex.Index

	/* emission bitmask */
	requireMask uint64
	field2bit   map[string]uint64

	/* legacy monotonic offset gate */
	processedOffsets sync.Map

	/* lifecycle */
	shutdown  chan struct{}
	closeOnce sync.Once

	/* reliable core */
	rt   *join.Runtime
	sink join.Sink
}

/*─────────────────────────────────────────────────────────────────────────────*
|  Constructor (same signature expected by main and the existing tests)        |
*─────────────────────────────────────────────────────────────────────────────*/

// NewEngine creates the facade, builds the join plan from the query plan,
// opens the durable WAL under the state directory and starts the shutdown
// watcher. When prod is a real connected-capable producer the Kafka sink is
// wired; zero-value producers (unit tests) get an in-memory idempotent sink.
func NewEngine(
	p pipeline.Pipeline,
	plan *pipeline.QueryPlan,
	sm *state.RocksDBState,
	buf *duck.Buffer,
	scm *schema.Manager,
	duckDB *duck.DBEngine,
	prod *kafka.Producer,
	topics []string,
	slow, fast []string,
	sr *srclient.SchemaRegistryClient,
) (*Engine, error) {
	e := &Engine{
		pipeline:           p,
		plan:               plan,
		topics:             topics,
		slowDims:           sliceToSet(slow),
		fastDims:           sliceToSet(fast),
		stateManager:       sm,
		buffer:             buf,
		schemaManager:      scm,
		duckEngine:         duckDB,
		producer:           prod,
		schemaClient:       sr,
		rows:               make(map[uint64]*Row),
		memoryTTLIndex:     ttlindex.New(),
		persistentTTLIndex: ttlindex.New(),
		field2bit:          make(map[string]uint64),
		shutdown:           make(chan struct{}),
	}
	for i := range e.edges {
		e.edges[i].table = make(map[joinKey]*EdgeEntry)
	}

	// Emission bitmask (legacy helper behavior used by tests).
	requireFields := []string{}
	if p.Emission != nil {
		requireFields = p.Emission.Require
	}
	for i, f := range requireFields {
		if i < 64 {
			e.field2bit[f] = uint64(i)
			e.requireMask |= uint64(1) << uint(i)
		}
	}

	jp := joinPlanFromPipeline(p, plan)

	// Output sink: real Kafka when a usable producer is supplied, otherwise a
	// recording memory sink so tests and embedded use never touch a nil writer.
	if prod != nil && prod.Available() {
		e.sink = kafkatransport.NewSink(prod, p.Output.Topic, p.Output.Key)
	} else {
		e.sink = join.NewMemorySink()
	}

	walPath := "join-runtime.wal"
	if sm != nil {
		walPath = filepath.Join(sm.BasePath(), "join-runtime.wal")
	}
	rt, err := join.NewRuntime(join.Config{
		Plan:           jp,
		WALPath:        walPath,
		Sink:           e.sink,
		PublishTimeout: 10 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("engine: init join runtime: %w", err)
	}
	e.rt = rt

	// When the legacy shutdown channel is closed by callers/tests, release the
	// runtime (the WAL uses per-frame handles; the memory sink is closed here).
	go func() {
		<-e.shutdown
		_ = e.rt.Close()
	}()

	log.Printf("[Engine] reliable join runtime ready pipeline=%s clauses=%d wal=%s sink=%T",
		p.Name, len(jp.Clauses), walPath, e.sink)
	return e, nil
}

// Runtime exposes the reliable join coordinator used by the streaming Runner.
func (e *Engine) Runtime() *join.Runtime { return e.rt }

// MemorySink returns the in-memory sink when no Kafka producer was configured
// (tests/harnesses inspect delivered results through it).
func (e *Engine) MemorySink() *join.MemorySink { return e.rt.MemorySink() }

// Close releases the runtime exactly once. It does not close the shared
// state manager or Kafka producer; the application owns those lifecycles.
func (e *Engine) Close() error {
	var err error
	e.closeOnce.Do(func() {
		select {
		case <-e.shutdown:
		default:
			close(e.shutdown)
		}
		err = e.rt.Close()
	})
	return err
}

/*─────────────────────────────────────────────────────────────────────────────*
|  Legacy helper behavior preserved for tests                                 |
*─────────────────────────────────────────────────────────────────────────────*/

// buildPresenceMask converts a JSON map → required-field bitmask once.
func (e *Engine) buildPresenceMask(m map[string]any) uint64 {
	var mask uint64
	for k := range m {
		if bit, ok := e.field2bit[k]; ok {
			mask |= 1 << bit
		}
	}
	return mask
}

func (e *Engine) meetsEmission(mask uint64) bool {
	return (mask & e.requireMask) == e.requireMask
}

// hashJoinKey returns xxhash64 of concatenated key values (legacy helper used
// directly by the unit tests).
func hashJoinKey(parsed map[string]any, keys []string) joinKey {
	h := xxhash.New()
	for _, k := range keys {
		if v, ok := parsed[k]; ok {
			fmt.Fprint(h, v)
		}
		h.Write([]byte{0})
	}
	return h.Sum64()
}

// shard index by low byte of joinKey.
func (e *Engine) shardOf(jk joinKey) *edgeShard {
	return &e.edges[jk&shardMask]
}

func sliceToSet(ss []string) map[string]bool {
	out := make(map[string]bool, len(ss))
	for _, s := range ss {
		out[s] = true
	}
	return out
}

func indexOf(s string, arr []string) int {
	for i, v := range arr {
		if v == s {
			return i
		}
	}
	return -1
}

// edgeID returns a canonical "<smaller>|<greater>" identifier for a table pair.
func edgeID(a, b string) string {
	if a < b {
		return a + "|" + b
	}
	return b + "|" + a
}

func encodeUint64Slice(ids []uint64) []byte {
	if len(ids) > 0xFFFFFFFF {
		panic("slice too large for uint32 length encoding")
	}
	buf := make([]byte, 4+8*len(ids))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(ids))) //nolint:gosec // bounded by check above
	for i, id := range ids {
		binary.BigEndian.PutUint64(buf[4+i*8:], id)
	}
	return buf
}

func decodeUint64Slice(b []byte) ([]uint64, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("too short")
	}
	n := binary.BigEndian.Uint32(b[:4])
	if len(b) != int(4+8*n) {
		return nil, fmt.Errorf("length mismatch")
	}
	out := make([]uint64, n)
	for i := uint32(0); i < n; i++ {
		out[i] = binary.BigEndian.Uint64(b[4+i*8:])
	}
	return out, nil
}

/*─────────────────────────────────────────────────────────────────────────────*
|  ProcessIncomingEvent (legacy entry point → reliable runtime)              |
*─────────────────────────────────────────────────────────────────────────────*/

// ProcessIncomingEvent applies one decoded event through the reliable join
// runtime with a single-event durable batch. It retains the legacy monotonic
// offset gate and row store so existing callers/tests observe the same surface.
//
// The streaming cmd/engine path uses join.Runner with larger batches instead
// of calling this method per event; both paths share the same Runtime and
// protocol.
func (e *Engine) ProcessIncomingEvent(
	topic string,
	parsed map[string]any,
	ts time.Time,
	part int,
	off int64,
) error {
	// Legacy monotonic per-topic-partition gate (exact coordinate dedup lives
	// in the join runtime and covers replay/redelivery).
	kb := fmt.Sprintf("%s:%d", topic, part)
	if last, ok := e.processedOffsets.Load(kb); ok {
		if off <= last.(int64) {
			return nil
		}
	}
	e.processedOffsets.Store(kb, off)

	id := atomic.AddUint64(&e.nextID, 1) - 1
	tableIndex := indexOf(topic, e.topics)
	if tableIndex < 0 {
		// Topic not in the constructor's topic list (the plan may still know
		// it); use 0 for the legacy Row.Table tag rather than failing.
		tableIndex = 0
	}
	if tableIndex > 255 {
		return fmt.Errorf("too many topics: %d exceeds uint8 limit", tableIndex)
	}
	row := &Row{
		Table:        uint8(tableIndex), //nolint:gosec // bounded by check above
		Data:         parsed,
		DedupeKey:    fmt.Sprintf("dedupe:%s-%d-%d", topic, part, off),
		PresenceMask: e.buildPresenceMask(parsed),
	}
	e.rowsMu.Lock()
	e.rows[id] = row
	e.rowsMu.Unlock()

	ev := join.Event{
		Topic:     topic,
		Partition: part,
		Offset:    off,
		Time:      ts,
		Data:      parsed,
	}
	// Single-event batch: durable commit + publish + ack before returning, so
	// the legacy synchronous API has the same consistency boundary.
	if _, err := e.rt.ProcessBatch(context.Background(), []join.Event{ev}); err != nil {
		return err
	}
	return nil
}
