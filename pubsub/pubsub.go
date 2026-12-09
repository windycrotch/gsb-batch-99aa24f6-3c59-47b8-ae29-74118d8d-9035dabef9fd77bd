package pubsub

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/lib/pq"
)

type TopicCategory string
type Topic string

const (
	TopicCategoryMatchmakeRequests TopicCategory = "matchmake_requests"
)

// subscriberBuffer is the capacity of the per-subscriber outbound channel.
// It only needs to absorb short bursts; a slow consumer applies backpressure
// rather than growing memory without bound.
const subscriberBuffer = 16

type PubSub interface {
	Publish(topic TopicCategory, payload Event) error
	Subscribe(topic Topic) <-chan Event
}

// Event is the payload delivered over a subscription.
type Event struct {
	Subject string                 `json:"subject"`
	Event   string                 `json:"event"`
	Payload map[string]interface{} `json:"payload"`
}

func MkTopic(category TopicCategory, subject string) Topic {
	return Topic(string(category) + ":" + subject)
}

// subscriber is one registered listener on a topic. Delivery happens on a
// dedicated goroutine per subscriber so that a slow or stalled consumer can
// never block the broker, other subscribers, or an Unsubscribe call.
type subscriber struct {
	topic Topic
	ch    chan Event

	// incoming receives events from the broker's dispatch. The goroutine
	// owns ch and is the only sender, so closing semantics stay simple.
	incoming chan Event
	closed   chan struct{}
	once     sync.Once
}

// broker is a tiny in-process pub/sub that replaces the third-party emitter,
// whose Emit held its lock while sending and could deadlock against
// unsubscription when a subscriber's channel filled up.
type broker struct {
	mu          sync.RWMutex
	subscribers map[Topic]map[*subscriber]struct{}
}

func newBroker() *broker {
	return &broker{subscribers: make(map[Topic]map[*subscriber]struct{})}
}

func (b *broker) add(topic Topic) *subscriber {
	s := &subscriber{
		topic:    topic,
		ch:       make(chan Event, subscriberBuffer),
		incoming: make(chan Event, subscriberBuffer),
		closed:   make(chan struct{}),
	}

	b.mu.Lock()
	set := b.subscribers[topic]
	if set == nil {
		set = make(map[*subscriber]struct{})
		b.subscribers[topic] = set
	}
	set[s] = struct{}{}
	b.mu.Unlock()

	go s.run()
	return s
}

func (b *broker) remove(s *subscriber) {
	b.mu.Lock()
	if set, ok := b.subscribers[s.topic]; ok {
		if _, ok := set[s]; ok {
			delete(set, s)
			if len(set) == 0 {
				delete(b.subscribers, s.topic)
			}
		}
	}
	b.mu.Unlock()

	s.once.Do(func() { close(s.closed) })
}

// dispatch hands an event to every subscriber for the topic. Enqueuing is
// non-blocking: a subscriber whose queue is full has that single event
// dropped (with a log line) rather than stalling delivery to everyone else.
func (b *broker) dispatch(topic Topic, event Event) {
	b.mu.RLock()
	set := b.subscribers[topic]
	targets := make([]*subscriber, 0, len(set))
	for s := range set {
		targets = append(targets, s)
	}
	b.mu.RUnlock()

	for _, s := range targets {
		select {
		case s.incoming <- event:
		case <-s.closed:
			// Removed concurrently; nothing to do.
		default:
			log.Printf("pubsub: dropping event for slow subscriber on %s", topic)
		}
	}
}

func (b *broker) topicCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subscribers)
}

// run owns the subscriber's outbound channel. It forwards queued events and
// exits when removed, closing ch so range/receivers terminate cleanly.
func (s *subscriber) run() {
	defer close(s.ch)

	for {
		select {
		case <-s.closed:
			return
		case ev := <-s.incoming:
			select {
			case s.ch <- ev:
			case <-s.closed:
				return
			}
		}
	}
}

// Subscription is the handle returned to callers. Unsubscribe (or cancelling
// the context passed to SubscribeCtx) releases all resources.
type Subscription struct {
	sub    *subscriber
	broker *broker
	once   sync.Once
}

// Events returns the channel on which decoded events are delivered. It is
// closed when the subscription terminates.
func (s *Subscription) Events() <-chan Event {
	return s.sub.ch
}

// Unsubscribe removes the listener and waits for its goroutine to exit. Safe
// to call repeatedly and guaranteed not to block on a stalled consumer.
func (s *Subscription) Unsubscribe() {
	s.once.Do(func() {
		s.broker.remove(s.sub)
	})
}

// DbPubSub fans Postgres LISTEN/NOTIFY events out to in-process subscribers.
type DbPubSub struct {
	connString string
	broker     *broker

	listenOnce sync.Once
}

func NewDbPubSub(connString string) *DbPubSub {
	return &DbPubSub{
		connString: connString,
		broker:     newBroker(),
	}
}

// Start launches the background Postgres LISTEN loop. Safe to call multiple
// times; only the first call starts a listener. pq.Listener reconnects
// automatically after an outage, so a database that is down at startup does
// not permanently disable notifications.
func (d *DbPubSub) Start() {
	d.listenOnce.Do(func() {
		go d.listen()
	})
}

// Subscribe keeps the historical signature for callers without a lifecycle
// context. Prefer SubscribeCtx: the returned Subscription must be
// unsubscribed, otherwise its goroutine lives for the process lifetime.
func (d *DbPubSub) Subscribe(topic Topic) <-chan Event {
	sub := d.SubscribeCtx(context.Background(), topic)
	return sub.Events()
}

// PublishLocal fans an event out to in-process subscribers without going
// through Postgres NOTIFY. It is used to re-dispatch decoded database
// notifications and to inject events in tests.
func (d *DbPubSub) PublishLocal(topic Topic, event Event) {
	d.broker.dispatch(topic, event)
}

// ActiveTopicCount reports how many topics currently have at least one
// subscriber. Primarily an observability/leak-check aid.
func (d *DbPubSub) ActiveTopicCount() int {
	return d.broker.topicCount()
}

// SubscribeCtx registers a subscription that is automatically released when
// ctx is cancelled (e.g. the websocket disconnects) or Unsubscribe is called.
func (d *DbPubSub) SubscribeCtx(ctx context.Context, topic Topic) *Subscription {
	log.Printf("pubsub: listening on %s", string(topic))
	sub := &Subscription{sub: d.broker.add(topic), broker: d.broker}

	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				sub.Unsubscribe()
			case <-d.stoppedChan(sub):
			}
		}()
	}

	return sub
}

// stoppedChan closes once the subscription has been removed, letting the
// context-watcher goroutine exit instead of lingering.
func (d *DbPubSub) stoppedChan(sub *Subscription) <-chan struct{} {
	return sub.sub.closed
}

// listen maintains the Postgres LISTEN connection for the process lifetime.
// It never panics on a bad initial connection and keeps re-issuing LISTEN
// until it succeeds; pq.Listener handles reconnection after outages.
func (d *DbPubSub) listen() {
	eventChannel := func(ev pq.ListenerEventType, err error) {
		if err != nil {
			log.Printf("pubsub: listener event %d: %s", ev, err)
		}
	}

	listener := pq.NewListener(d.connString, 10*time.Millisecond, 5*time.Second, eventChannel)
	defer func() {
		if err := listener.Close(); err != nil {
			log.Printf("pubsub: error closing listener: %s", err)
		}
	}()

	if err := d.listenWithRetry(listener); err != nil {
		log.Printf("pubsub: giving up on listener: %s", err)
		return
	}
	log.Println("pubsub: listening for notifications")

	for msg := range listener.Notify {
		// A nil notification is delivered on reconnect; skip it.
		if msg == nil {
			log.Println("pubsub: listener reconnected, resuming")
			continue
		}
		d.dispatch(msg.Channel, msg.Extra)
	}

	log.Printf("pubsub: terminating pg listener")
}

func (d *DbPubSub) listenWithRetry(listener *pq.Listener) error {
	delay := 50 * time.Millisecond
	const maxDelay = 10 * time.Second

	// pq.Listener reconnects in the background; keep re-issuing LISTEN until
	// it sticks. This process is long-lived, so retry for its whole lifetime.
	for attempt := 1; ; attempt++ {
		err := listener.Listen(string(TopicCategoryMatchmakeRequests))
		if err == nil {
			return nil
		}

		log.Printf("pubsub: LISTEN attempt %d failed: %s", attempt, err)
		time.Sleep(delay)
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}
}

func (d *DbPubSub) dispatch(topic string, payload string) {
	var event Event
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		log.Printf("pubsub: unable to unmarshal db event: %s", payload)
		return
	}
	if event.Subject == "" {
		log.Printf("pubsub: dropping event without subject: %+v", event)
		return
	}

	scoped := MkTopic(TopicCategory(topic), event.Subject)
	log.Printf("pubsub: emitting: %s, %+v", scoped, event)
	d.broker.dispatch(scoped, event)
}
