// Package join implements the crash-consistent time-window keyed join runtime
// for KaflowSQL.
//
// The package is transport-independent: input records arrive as join.Event and
// downstream delivery goes through the join.Sink interface. The same protocol
// is therefore exercised by the real Kafka adapters (pkg/transport/kafka and
// pkg/kafka) and by the in-memory broker/sink used by the offline acceptance
// harness and the Go tests, so acceptance never requires a Kafka cluster.
//
// Consistency model
//
//   - The Joiner is the deterministic in-memory state machine. Every input
//     coordinate (topic/partition/offset) is accepted at most once; duplicate
//     delivery of the same coordinate is a no-op and can never produce a
//     second Result.
//   - A Runtime batches events, applies them to the Joiner and appends one
//     atomic commit frame to a durable write-ahead log. The frame contains
//     the rebuilt join entries, the per-partition checkpoint (last durable
//     offset) and the produced output ledger. The frame is fsynced before any
//     output is published and before the source offset is committed.
//   - Outputs are published through the Sink and an acknowledgement frame is
//     appended. On restart the WAL is replayed: join state and checkpoints are
//     rebuilt and outputs without an acknowledgement are re-published. Result
//     IDs are deterministic coordinates of the two matched records, so an
//     idempotent sink (the bundled MemorySink and the Kafka adapter's result
//     header) suppresses any replay duplicate.
package join

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Coord identifies one input record inside its source topic-partition.
// It is the stable identity used for deduplication and for deterministic
// result IDs.
type Coord struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// String renders the coordinate as "topic/partition/offset".
func (c Coord) String() string {
	return c.Topic + "/" + strconv.Itoa(c.Partition) + "/" + strconv.FormatInt(c.Offset, 10)
}

// coordKey is the compact map key used for the seen-coordinate set and
// checkpoint maps. NUL separators avoid ambiguity between fields.
func coordKey(topic string, partition int, offset int64) string {
	var b strings.Builder
	b.Grow(len(topic) + 32)
	b.WriteString(topic)
	b.WriteByte(0)
	b.WriteString(strconv.Itoa(partition))
	b.WriteByte(0)
	b.WriteString(strconv.FormatInt(offset, 10))
	return b.String()
}

func (c Coord) key() string { return coordKey(c.Topic, c.Partition, c.Offset) }

// tpKey is the map key for a topic-partition checkpoint (no offset component;
// the map value is the last durable offset).
func tpKey(topic string, partition int) string {
	var b strings.Builder
	b.Grow(len(topic) + 16)
	b.WriteString(topic)
	b.WriteByte(0)
	b.WriteString(strconv.Itoa(partition))
	return b.String()
}

// Event is one decoded input record handed to the join runtime.
type Event struct {
	Topic     string         `json:"topic"`
	Partition int            `json:"partition"`
	Offset    int64          `json:"offset"`
	Key       string         `json:"key,omitempty"`
	Time      time.Time      `json:"time"`
	Data      map[string]any `json:"data"`
}

// Coord returns the source coordinate of the event.
func (e Event) Coord() Coord {
	return Coord{Topic: e.Topic, Partition: e.Partition, Offset: e.Offset}
}

// Result is one joined output record. Its ID is deterministic for a given
// pair of input coordinates and therefore stable across replay/restart.
type Result struct {
	ID     string         `json:"id"`
	Topic  string         `json:"topic"` // downstream topic
	Key    string         `json:"key"`   // downstream partition key value
	Data   map[string]any `json:"data"`  // projected merged record
	Clause string         `json:"clause"`
	Left   Coord          `json:"left"`
	Right  Coord          `json:"right"`
	At     time.Time      `json:"at"`
}

// Clause describes one equality join between two topics on their key columns.
type Clause struct {
	ID         string   `json:"id"`
	LeftTopic  string   `json:"left_topic"`
	RightTopic string   `json:"right_topic"`
	LeftKeys   []string `json:"left_keys"`
	RightKeys  []string `json:"right_keys"`
}

// Plan is the join topology and emission policy.
type Plan struct {
	Name        string        `json:"name"`
	OutputTopic string        `json:"output_topic"`
	OutputKey   string        `json:"output_key"`
	Clauses     []Clause      `json:"clauses"`
	Require     []string      `json:"require"` // merged record must contain all of these (non-nil)
	Window      time.Duration `json:"window"`  // 0 disables event-time window filtering
}

// topicClause binds a topic to a clause and the side it plays.
type topicClause struct {
	clause *Clause
	side   side
	keys   []string
}

type side int

const (
	sideLeft side = iota + 1
	sideRight
)

func (s side) String() string {
	if s == sideLeft {
		return "L"
	}
	return "R"
}

// buildJoinKey concatenates the named key values with NUL separators and a
// clause prefix so equal key values from different clauses never collide.
func buildJoinKey(clauseID string, data map[string]any, keys []string) (string, bool) {
	var b strings.Builder
	b.Grow(64)
	b.WriteString(clauseID)
	for _, k := range keys {
		v, ok := data[k]
		if !ok || v == nil {
			return "", false
		}
		b.WriteByte(0)
		writeKeyValue(&b, v)
	}
	return b.String(), true
}

// writeKeyValue formats a decoded JSON/Avro scalar without allocating an
// intermediate string where possible.
func writeKeyValue(b *strings.Builder, v any) {
	switch t := v.(type) {
	case string:
		b.WriteString(t)
	case []byte:
		b.Write(t)
	case int:
		b.WriteString(strconv.Itoa(t))
	case int8:
		b.WriteString(strconv.FormatInt(int64(t), 10))
	case int16:
		b.WriteString(strconv.FormatInt(int64(t), 10))
	case int32:
		b.WriteString(strconv.FormatInt(int64(t), 10))
	case int64:
		b.WriteString(strconv.FormatInt(t, 10))
	case uint:
		b.WriteString(strconv.FormatUint(uint64(t), 10))
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(t), 10))
	case uint64:
		b.WriteString(strconv.FormatUint(t, 10))
	case float32:
		b.WriteString(strconv.FormatFloat(float64(t), 'g', -1, 32))
	case float64:
		b.WriteString(strconv.FormatFloat(t, 'g', -1, 64))
	case bool:
		if t {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case time.Time:
		b.WriteString(t.UTC().Format(time.RFC3339Nano))
	default:
		fmt.Fprint(b, v)
	}
}

// resultID builds the stable idempotency identity of a matched pair.
func resultID(clauseID string, left, right Coord) string {
	return "rj:" + clauseID + ":" + left.String() + "::" + right.String()
}
