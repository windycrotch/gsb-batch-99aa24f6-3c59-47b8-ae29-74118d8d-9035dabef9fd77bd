package gql

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
)

// newTestResolver builds a Resolver backed by sqlmock and an in-memory
// pubsub, with the caller's identity already in the context so
// authForContext short-circuits (no JWT/DB needed).
func newTestResolver(t *testing.T) (*Resolver, sqlmock.Sqlmock, *pubsub.DbPubSub, *sql.DB) {
	t.Helper()
	sqlDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("sqlmock: %s", err)
	}
	ps := pubsub.NewDbPubSub("postgres://unused")
	repo := repository.NewRepository(sqlx.NewDb(sqlDB, "postgres"), ps)

	r := &Resolver{
		repo: repo,
		auth: auth{},
	}
	return r, mock, ps, sqlDB
}

func identityContext(userID string) context.Context {
	return context.WithValue(context.Background(), IdentityContextKey, models.Identity{
		User: models.User{NodeFields: models.NodeFields{Id: userID}},
	})
}

func gameRows(id string) *sqlmock.Rows {
	return sqlmock.NewRows(
		[]string{"id", "board_size", "type", "state", "created_at", "updated_at"}).
		AddRow(id, 19, []byte("STANDARD"), []byte("NEGOTIATION"), time.Now(), time.Now())
}

// TestSubscriptionDeliversMatchedGame covers the happy path: a matched event
// arrives, the game is fetched and forwarded to the subscriber.
func TestSubscriptionDeliversMatchedGame(t *testing.T) {
	resolver, mock, ps, sqlDB := newTestResolver(t)
	defer sqlDB.Close()

	mock.ExpectQuery(`FROM games WHERE id`).WillReturnRows(gameRows("77"))

	ctx, cancel := context.WithCancel(identityContext("user-1"))
	defer cancel()

	out, err := resolver.Subscription().MatchmakingRequestCompletions(ctx)
	if err != nil {
		t.Fatalf("subscribe: %s", err)
	}

	ps.PublishLocal(pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, "user-1"),
		pubsub.Event{Subject: "user-1", Event: "matched", Payload: map[string]interface{}{"game": "77"}})

	select {
	case payload, ok := <-out:
		if !ok {
			t.Fatal("subscription channel closed before delivery")
		}
		if payload.Game.Id != "77" {
			t.Fatalf("unexpected game id: %s", payload.Game.Id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive matched payload")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestSubscriptionRetriesTransientLookupFailure verifies that a failing game
// lookup is retried instead of killing the subscription, and a subsequent
// success still delivers.
func TestSubscriptionRetriesTransientLookupFailure(t *testing.T) {
	resolver, mock, ps, sqlDB := newTestResolver(t)
	defer sqlDB.Close()

	mock.ExpectQuery(`FROM games WHERE id`).WillReturnError(errors.New("transient db error"))
	mock.ExpectQuery(`FROM games WHERE id`).WillReturnError(errors.New("transient db error"))
	mock.ExpectQuery(`FROM games WHERE id`).WillReturnRows(gameRows("88"))

	ctx, cancel := context.WithCancel(identityContext("user-2"))
	defer cancel()

	out, err := resolver.Subscription().MatchmakingRequestCompletions(ctx)
	if err != nil {
		t.Fatalf("subscribe: %s", err)
	}

	ps.PublishLocal(pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, "user-2"),
		pubsub.Event{Subject: "user-2", Event: "matched", Payload: map[string]interface{}{"game": "88"}})

	select {
	case payload, ok := <-out:
		if !ok {
			t.Fatal("subscription closed despite eventual lookup success")
		}
		if payload.Game.Id != "88" {
			t.Fatalf("unexpected game id: %s", payload.Game.Id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("retry did not lead to delivery")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestSubscriptionPermanentFailureCleansUp asserts that after exhausting
// retries the subscription terminates (channel closed) and does not leak a
// pubsub listener.
func TestSubscriptionPermanentFailureCleansUp(t *testing.T) {
	resolver, mock, ps, sqlDB := newTestResolver(t)
	defer sqlDB.Close()

	for i := 0; i < gameLookupMaxAttempts; i++ {
		mock.ExpectQuery(`FROM games WHERE id`).WillReturnError(errors.New("permanent db error"))
	}

	ctx, cancel := context.WithCancel(identityContext("user-3"))
	defer cancel()

	out, err := resolver.Subscription().MatchmakingRequestCompletions(ctx)
	if err != nil {
		t.Fatalf("subscribe: %s", err)
	}
	topic := pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, "user-3")
	ps.PublishLocal(topic,
		pubsub.Event{Subject: "user-3", Event: "matched", Payload: map[string]interface{}{"game": "5"}})

	deadline := time.After(3 * time.Second)
	for {
		select {
		case _, ok := <-out:
			if !ok {
				if n := ps.ActiveTopicCount(); n != 0 {
					t.Fatalf("pubsub listener leaked, active topics: %d", n)
				}
				return
			}
		case <-deadline:
			t.Fatal("subscription did not terminate after retries exhausted")
		}
	}
}

// TestSubscriptionContextCancelNoLeak verifies that a closed client
// (cancelled context) tears the whole subscription down without blocking or
// leaking the underlying pubsub subscription.
func TestSubscriptionContextCancelNoLeak(t *testing.T) {
	resolver, _ /* mock */, ps, sqlDB := newTestResolver(t)
	defer sqlDB.Close()

	ctx, cancel := context.WithCancel(identityContext("user-4"))

	out, err := resolver.Subscription().MatchmakingRequestCompletions(ctx)
	if err != nil {
		t.Fatalf("subscribe: %s", err)
	}
	if n := ps.ActiveTopicCount(); n != 1 {
		t.Fatalf("expected one active topic, got %d", n)
	}

	cancel()

	deadline := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-out:
			if !ok {
				if n := ps.ActiveTopicCount(); n != 0 {
					t.Fatalf("listener leaked after cancel, active topics: %d", n)
				}
				return
			}
		case <-deadline:
			t.Fatal("subscription did not release after context cancellation")
		}
	}
}

// TestSubscriptionIgnoresMalformedEvent ensures a matched event without a
// game id is skipped rather than crashing the goroutine; the subscription
// stays alive for a later valid event.
func TestSubscriptionIgnoresMalformedEvent(t *testing.T) {
	resolver, mock, ps, sqlDB := newTestResolver(t)
	defer sqlDB.Close()

	mock.ExpectQuery(`FROM games WHERE id`).WillReturnRows(gameRows("91"))

	ctx, cancel := context.WithCancel(identityContext("user-5"))
	defer cancel()

	out, err := resolver.Subscription().MatchmakingRequestCompletions(ctx)
	if err != nil {
		t.Fatalf("subscribe: %s", err)
	}

	topic := pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, "user-5")
	ps.PublishLocal(topic, pubsub.Event{Subject: "user-5", Event: "matched", Payload: map[string]interface{}{}})
	ps.PublishLocal(topic, pubsub.Event{Subject: "user-5", Event: "matched", Payload: map[string]interface{}{"game": "91"}})

	select {
	case payload, ok := <-out:
		if !ok {
			t.Fatal("subscription closed; should have survived malformed event")
		}
		if payload.Game.Id != "91" {
			t.Fatalf("unexpected game id: %s", payload.Game.Id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("valid event not delivered after malformed one")
	}
}
