package pubsub

import (
	"context"
	"testing"
	"time"
)

func testEvent(subject string) Event {
	return Event{
		Subject: subject,
		Event:   "matched",
		Payload: map[string]interface{}{"game": "42"},
	}
}

// TestSubscribeDeliversEvents checks the basic dispatch path from an emitted
// event to a subscriber's outbound channel.
func TestSubscribeDeliversEvents(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topic := MkTopic(TopicCategoryMatchmakeRequests, "user-1")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := ps.SubscribeCtx(ctx, topic)
	defer sub.Unsubscribe()

	ps.dispatch(string(TopicCategoryMatchmakeRequests),
		`{"subject":"user-1","event":"matched","payload":{"game":"42"}}`)

	select {
	case ev := <-sub.Events():
		if ev.Subject != "user-1" || ev.Event != "matched" || ev.Payload["game"] != "42" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive event")
	}
}

// TestUnsubscribeStopsDelivery and frees the broker listener: no events may
// arrive after Unsubscribe, and repeated calls must not panic or block.
func TestUnsubscribeStopsDelivery(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topic := MkTopic(TopicCategoryMatchmakeRequests, "user-2")

	sub := ps.SubscribeCtx(context.Background(), topic)
	sub.Unsubscribe()
	sub.Unsubscribe() // idempotent

	// The outbound channel must be closed.
	if _, ok := <-sub.Events(); ok {
		t.Fatal("events channel should be closed after Unsubscribe")
	}

	if n := ps.broker.topicCount(); n != 0 {
		t.Fatalf("listener leaked: broker still tracks %d topics", n)
	}
}

// TestSubscribeCtxCancellation verifies that cancelling the context tears
// the subscription down even if Unsubscribe is never called — a closed push
// channel / gone client must not leak a goroutine.
func TestSubscribeCtxCancellation(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topic := MkTopic(TopicCategoryMatchmakeRequests, "user-3")

	ctx, cancel := context.WithCancel(context.Background())
	sub := ps.SubscribeCtx(ctx, topic)

	cancel()

	// The context watcher unsubscribes asynchronously; wait for the closed
	// outbound channel rather than assuming an immediate transition.
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-sub.Events():
			if !ok {
				if n := ps.broker.topicCount(); n != 0 {
					t.Fatalf("emitter listener leaked, remaining topics: %d", n)
				}
				return
			}
		case <-deadline:
			t.Fatal("subscription was not released after context cancellation")
		}
	}
}

// TestSlowConsumerDoesNotBlockDispatch makes sure a subscriber that stops
// reading cannot wedge the broker or other subscribers. Events to a backed-up
// subscriber are dropped non-blockingly; cancelling the context releases it.
func TestSlowConsumerDoesNotBlockDispatch(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topicA := MkTopic(TopicCategoryMatchmakeRequests, "slow")
	topicB := MkTopic(TopicCategoryMatchmakeRequests, "fast")

	ctxSlow, cancelSlow := context.WithCancel(context.Background())
	slowSub := ps.SubscribeCtx(ctxSlow, topicA)
	defer slowSub.Unsubscribe()

	ctxFast, cancelFast := context.WithCancel(context.Background())
	defer cancelFast()
	fastSub := ps.SubscribeCtx(ctxFast, topicB)
	defer fastSub.Unsubscribe()

	// Flood the slow subscriber well past its incoming buffer; dispatch must
	// return promptly instead of blocking.
	doneFlood := make(chan struct{})
	go func() {
		for i := 0; i < subscriberBuffer*5; i++ {
			ps.broker.dispatch(topicA, testEvent("slow"))
		}
		close(doneFlood)
	}()
	select {
	case <-doneFlood:
	case <-time.After(time.Second):
		t.Fatal("dispatch blocked on a slow subscriber")
	}

	// The independent fast subscriber must still receive promptly.
	ps.broker.dispatch(topicB, testEvent("fast"))
	select {
	case ev := <-fastSub.Events():
		if ev.Subject != "fast" {
			t.Fatalf("wrong event delivered: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("fast subscriber blocked by slow subscriber")
	}

	// Releasing the slow consumer must clean up without hanging.
	cancelSlow()
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-slowSub.Events():
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("slow subscription did not release after cancel")
		}
	}
}

// TestDispatchIgnoresMalformedPayloads ensures a bad JSON payload or one
// missing a subject is dropped rather than crashing the listener loop.
func TestDispatchIgnoresMalformedPayloads(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")

	ps.dispatch(string(TopicCategoryMatchmakeRequests), "not json at all")
	ps.dispatch(string(TopicCategoryMatchmakeRequests),
		`{"event":"matched","payload":{}}`) // missing subject

	topic := MkTopic(TopicCategoryMatchmakeRequests, "ok")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := ps.SubscribeCtx(ctx, topic)
	defer sub.Unsubscribe()

	ps.dispatch(string(TopicCategoryMatchmakeRequests),
		`{"subject":"ok","event":"matched","payload":{"game":"1"}}`)
	select {
	case ev := <-sub.Events():
		if ev.Subject != "ok" {
			t.Fatalf("unexpected subject: %s", ev.Subject)
		}
	case <-time.After(time.Second):
		t.Fatal("valid event not delivered after malformed ones")
	}
}

// TestMultipleSubscribersSameTopic confirms each subscription is independent
// and unsubscribing one does not close the other's channel.
func TestMultipleSubscribersSameTopic(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topic := MkTopic(TopicCategoryMatchmakeRequests, "multi")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub1 := ps.SubscribeCtx(ctx, topic)
	sub2 := ps.SubscribeCtx(ctx, topic)

	sub1.Unsubscribe()

	// sub2 must still work.
	ps.dispatch(string(TopicCategoryMatchmakeRequests),
		`{"subject":"multi","event":"matched","payload":{"game":"9"}}`)
	select {
	case <-sub2.Events():
	case <-time.After(time.Second):
		t.Fatal("second subscriber stopped receiving after first unsubscribed")
	}
	sub2.Unsubscribe()

	if n := ps.broker.topicCount(); n != 0 {
		t.Fatalf("broker should be empty, has %d topics", n)
	}
}

// TestUnsubscribeDuringFloodDoesNotBlock verifies the original deadlock
// scenario: unsubscribing while events are being fanned out must complete.
func TestUnsubscribeDuringFloodDoesNotBlock(t *testing.T) {
	ps := NewDbPubSub("postgres://unused")
	topic := MkTopic(TopicCategoryMatchmakeRequests, "flood")

	ctx, cancel := context.WithCancel(context.Background())
	sub := ps.SubscribeCtx(ctx, topic)

	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				ps.broker.dispatch(topic, testEvent("flood"))
			}
		}
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	done := make(chan struct{})
	go func() {
		sub.Unsubscribe()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		close(stop)
		t.Fatal("Unsubscribe blocked while dispatch was active")
	}
	close(stop)
}
