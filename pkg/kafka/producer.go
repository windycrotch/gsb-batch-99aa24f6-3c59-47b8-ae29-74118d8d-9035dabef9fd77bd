package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
)

var done = make(chan bool)

// ErrProducerNotConfigured is returned when synchronous delivery is requested
// but no Kafka producer was wired (e.g. local tests without a broker).
var ErrProducerNotConfigured = errors.New("kafka producer not configured")

type ProducerService interface {
	GetProducer() sarama.AsyncProducer
}

// SendMessageToRecommender enqueues a message on the async producer. It is
// retained for fire-and-forget callers; the order pipeline uses
// SendMessageSync instead so delivery is acknowledged before work is
// considered finished.
func SendMessageToRecommender(service ProducerService, event any, topic string) error {
	producer := service.GetProducer()
	if producer == nil {
		log.Println("Kafka producer not configured, skipping message")
		return nil
	}

	msg, err := buildMessage(event, topic)
	if err != nil {
		return err
	}

	// Send the message asynchronously
	producer.Input() <- msg
	return nil
}

// SendMessageSync delivers one message and waits for the broker
// acknowledgement (or a producer error). It is safe for concurrent use:
// sarama serializes Input() writes and routes Successes()/Errors() per
// message. The timeout guarantees a stuck broker cannot wedge a relay worker
// forever; on timeout the caller must treat the message as undelivered and
// retry via the outbox.
func SendMessageSync(producer sarama.SyncProducer, event any, topic string, headers []sarama.RecordHeader) error {
	if producer == nil {
		return ErrProducerNotConfigured
	}

	msg, err := buildMessage(event, topic)
	if err != nil {
		return err
	}
	msg.Headers = headers

	// Sarama's SyncProducer blocks internally until ack/error; bound it with
	// a timeout through a goroutine so callers keep control of their latency.
	type result struct {
		partition int32
		offset    int64
		err       error
	}
	resultCh := make(chan result, 1)
	go func() {
		partition, offset, err := producer.SendMessage(msg)
		resultCh <- result{partition, offset, err}
	}()

	select {
	case r := <-resultCh:
		if r.err != nil {
			return fmt.Errorf("kafka sync send: %w", r.err)
		}
		return nil
	case <-time.After(sendAckTimeout):
		return fmt.Errorf("kafka sync send timed out after %s", sendAckTimeout)
	}
}

const sendAckTimeout = 10 * time.Second

func buildMessage(event any, topic string) (*sarama.ProducerMessage, error) {
	jsonMessage, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}
	return &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(jsonMessage),
	}, nil
}

func CloseProducer(service ProducerService) {
	producer := service.GetProducer()
	if producer == nil {
		return
	}

	if err := producer.Close(); err != nil {
		log.Printf("Failed to close producer: %v\n", err)
	} else {
		done <- true
	}
}
