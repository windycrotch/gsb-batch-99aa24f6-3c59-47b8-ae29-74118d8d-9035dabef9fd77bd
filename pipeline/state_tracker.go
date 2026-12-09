package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
)

// stateWriteAttemptTimeout bounds a single state-topic produce attempt.
const stateWriteAttemptTimeout = 10 * time.Second

// StateTracker persists the pipeline's consumed GTID in a single-partition
// Kafka state topic and restores the latest value on startup.
//
// Invariant: the in-memory committed GTID is advanced only after the state
// message has been acknowledged by Kafka. A failed Save leaves the committed
// GTID at the last durable value, so a restart resumes from a position that
// is never ahead of confirmed downstream delivery.
type StateTracker struct {
	State  *PipelineState
	Config *config.StateTracking

	conn      *kafka.Conn
	policy    RetryPolicy
	closeOnce sync.Once
	closeErr  error
}

type PipelineState struct {
	Gtid      string `json:"gtid"`
	Name      string `json:"name"`
	Timestamp int64  `json:"timestamp"`
}

// NewStateTracker connects to the state topic and loads the latest persisted
// GTID. Unlike the previous implementation it never calls os.Exit: startup
// failures are returned so the pipeline manager can isolate the affected
// pipeline and keep the others running.
func NewStateTracker(pname string, conf *config.CDCConfig) (*StateTracker, error) {
	topic := fmt.Sprintf("prensio-%s-state", pname)
	if strings.TrimSpace(conf.State.Topic) == "" {
		conf.State.Topic = topic
	}
	// The test/sample configurations only populate kafka_sink.addr. Point the
	// state connection at the first configured broker; DialLeader follows the
	// partition leader anyway.
	if strings.TrimSpace(conf.State.KafkaAddr) == "" {
		if addrs := conf.KafkaSink.GetAddrList(); len(addrs) > 0 && strings.TrimSpace(addrs[0]) != "" {
			conf.State.KafkaAddr = strings.TrimSpace(addrs[0])
		}
	}
	if strings.TrimSpace(conf.State.KafkaAddr) == "" {
		return nil, fmt.Errorf("state tracking kafka_addr is not configured for pipeline %q", pname)
	}

	st := &StateTracker{
		State: &PipelineState{
			Gtid:      "",
			Name:      pname,
			Timestamp: time.Now().UnixMicro(),
		},
		Config: &conf.State,
		policy: defaultRetryPolicy(),
	}

	if err := st.init(); err != nil {
		_ = st.Close()
		return nil, err
	}

	log.Infof("[%s] state tracker ready: topic=%s addr=%s restored GTID=%q",
		pname, conf.State.Topic, conf.State.KafkaAddr, st.State.Gtid)
	return st, nil
}

func (st *StateTracker) init() error {
	log.Infof("[%s] state tracker init ... topic=%s addr=%s",
		st.State.Name, st.Config.Topic, st.Config.KafkaAddr)

	dialCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := kafka.DialLeader(dialCtx, "tcp", st.Config.KafkaAddr, st.Config.Topic, 0)
	if err != nil {
		return fmt.Errorf("dial state topic %q via %s: %w",
			st.Config.Topic, st.Config.KafkaAddr, err)
	}
	st.conn = conn

	if err := st.ensureTopicExists(); err != nil {
		return err
	}
	if err := st.load(); err != nil {
		return err
	}
	return nil
}

// Gtid returns the last durably committed checkpoint.
func (st *StateTracker) Gtid() string {
	if st == nil || st.State == nil {
		return ""
	}
	return st.State.Gtid
}

// load reads the most recent state message from the single-partition topic.
func (st *StateTracker) load() error {
	lastOffset, err := st.conn.ReadLastOffset()
	if err != nil {
		return fmt.Errorf("read last offset of state topic %q: %w", st.Config.Topic, err)
	}
	log.Infof("[%s] state topic %s log-end offset=%d", st.State.Name, st.Config.Topic, lastOffset)

	if lastOffset <= 0 {
		log.Infof("[%s] no persisted state found; starting from the configured source position", st.State.Name)
		return nil
	}

	// ReadLastOffset reports the log-end offset (the next offset to append),
	// so the latest state message lives at lastOffset-1. Seek absolutely to
	// it instead of the previous "seek 1 from end" which relied on quirky
	// kafka-go whence semantics.
	if _, err := st.conn.Seek(lastOffset-1, kafka.SeekAbsolute); err != nil {
		return fmt.Errorf("seek to latest state offset %d: %w", lastOffset-1, err)
	}

	if err := st.conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return fmt.Errorf("set state read deadline: %w", err)
	}
	msg, err := st.conn.ReadMessage(1024 * 1024)
	if err != nil {
		return fmt.Errorf("read latest state message: %w", err)
	}

	var restored PipelineState
	if err := json.Unmarshal(msg.Value, &restored); err != nil {
		return fmt.Errorf("unmarshal persisted state at offset %d: %w (raw=%s)",
			msg.Offset, err, string(msg.Value))
	}
	if strings.TrimSpace(restored.Name) == "" {
		restored.Name = st.State.Name
	}
	st.State = &restored
	log.Infof("[%s] restored state from offset=%d GTID=%q",
		st.State.Name, msg.Offset, st.State.Gtid)
	return nil
}

// Save persists gtid to the state topic. The in-memory checkpoint is updated
// only after the write is acknowledged. The retry budget is bounded and the
// context is respected so shutdown can interrupt a stalled retry sequence.
func (st *StateTracker) Save(ctx context.Context, gtid string) error {
	if st.conn == nil {
		return fmt.Errorf("state tracker for %q is closed", st.State.Name)
	}

	next := PipelineState{
		Name:      st.State.Name,
		Timestamp: time.Now().UnixMicro(),
		Gtid:      st.State.Gtid,
	}
	if strings.TrimSpace(gtid) != "" {
		next.Gtid = gtid
	}

	stateJSON, err := json.Marshal(&next)
	if err != nil {
		return fmt.Errorf("marshal pipeline state: %w", err)
	}

	kmsgs := []kafka.Message{{
		Topic: st.Config.Topic,
		Key:   []byte(st.State.Name),
		Value: stateJSON,
	}}

	what := fmt.Sprintf("state write topic=%s gtid=%s", st.Config.Topic, next.Gtid)
	err = retry(ctx, st.policy, what, func(attempt int) error {
		if err := st.conn.SetWriteDeadline(time.Now().Add(stateWriteAttemptTimeout)); err != nil {
			return err
		}
		_, werr := st.conn.WriteMessages(kmsgs...)
		return werr
	})
	if err != nil {
		// Do NOT commit next.Gtid: the durable topic still holds the previous
		// checkpoint. The caller stops the pipeline; restart replays from the
		// last durable GTID.
		return fmt.Errorf("%s: %w", what, err)
	}

	st.State = &next
	log.Debugf("[%s] state persisted GTID=%s", st.State.Name, next.Gtid)
	return nil
}

// Close releases the state connection. It deliberately writes no final state
// message: every acknowledged event already persisted its checkpoint, and a
// best-effort final write could advance the checkpoint past the last event
// confirmed by the downstream sink.
func (st *StateTracker) Close() error {
	st.closeOnce.Do(func() {
		if st.conn != nil {
			st.closeErr = st.conn.Close()
			if st.closeErr != nil {
				log.Warnf("[%s] state connection close error: %v", st.State.Name, st.closeErr)
			}
		}
	})
	return st.closeErr
}

func (st *StateTracker) ensureTopicExists() error {
	partitions, err := st.conn.ReadPartitions(st.Config.Topic)
	if err != nil {
		return fmt.Errorf("read partitions of state topic %q: %w", st.Config.Topic, err)
	}

	if len(partitions) == 1 {
		log.Infof("state topic available: topic=%s partitions=%d leader-id=%d",
			st.Config.Topic, len(partitions), partitions[0].Leader.ID)
		return nil
	}

	if len(partitions) > 1 {
		return fmt.Errorf("state topic %q must have exactly one partition, got %d",
			st.Config.Topic, len(partitions))
	}

	// Topic metadata is empty: create it explicitly with a single partition.
	log.Infof("state topic %s missing; creating it with one partition", st.Config.Topic)
	if err := st.createTopic(); err != nil {
		return fmt.Errorf("create state topic %q: %w", st.Config.Topic, err)
	}

	partitions, err = st.conn.ReadPartitions(st.Config.Topic)
	if err != nil {
		return fmt.Errorf("re-read partitions of state topic %q after create: %w", st.Config.Topic, err)
	}
	if len(partitions) != 1 {
		return fmt.Errorf("state topic %q must have exactly one partition after creation, got %d",
			st.Config.Topic, len(partitions))
	}
	return nil
}

func (st *StateTracker) createTopic() error {
	// Replication factor 1 keeps topic creation working on minimal local
	// clusters (and matches the single-broker dev configuration); the state
	// topic only carries the latest checkpoint and is rebuilt on demand.
	err := st.conn.CreateTopics(kafka.TopicConfig{
		Topic:             st.Config.Topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
	if err != nil {
		// Concurrent startup or broker auto-creation may have won the race.
		if strings.Contains(err.Error(), "TopicAlreadyExists") ||
			strings.Contains(err.Error(), "topic already exists") {
			return nil
		}
		return err
	}
	return nil
}
