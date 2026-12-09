package gql

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
)

type Resolver struct {
	repo *repository.Repository
	auth auth
}

func (r *Resolver) Mutation() MutationResolver {
	return &mutationResolver{r}
}
func (r *Resolver) Query() QueryResolver {
	return &queryResolver{r}
}
func (r *Resolver) Game() GameResolver {
	return &gameResolver{r}
}
func (r *Resolver) Subscription() SubscriptionResolver {
	return &subscriptionResolver{r}
}

type gameResolver struct{ *Resolver }

func (r *gameResolver) Users(ctx context.Context, obj *models.Game) ([]models.GameUserEdge, error) {
	return r.repo.GetUsersForGame(obj.Id)
}

type mutationResolver struct{ *Resolver }

func (m mutationResolver) CreateMatchmakingRequest(ctx context.Context, input models.CreateMatchmakingRequestInput) (*models.CreateMatchmakingRequestPayload, error) {
	identity, ok := ctx.Value(IdentityContextKey).(models.Identity)
	if !ok {
		return nil, errors.New("invalid user")
	}

	var rv models.CreateMatchmakingRequestPayload
	err := m.repo.WithTx(func(r *repository.Repository) error {
		req, err := r.CreateMatchmakingRequest(identity.User, input.Delta)
		rv.Request = req

		if err != nil {
			log.Println("unable to create mm request", err)
			return err
		}

		return nil
	})

	if err != nil {
		log.Println("unable to commit mm txn", err)
		return nil, err
	}

	return &rv, nil
}

type queryResolver struct{ *Resolver }

func (r *queryResolver) User(ctx context.Context, id *string, name *string) (*models.User, error) {
	if id != nil {
		user, err := r.repo.GetUserById(*id)
		if err != nil {
			return nil, err
		}

		return user, nil
	}

	panic("not implemented")
}

func (r *queryResolver) Users(ctx context.Context, ids []string, names []string) ([]*models.User, error) {
	panic("not implemented")
}

func (r *queryResolver) Viewer(ctx context.Context) (*models.Identity, error) {
	identity, ok := ctx.Value(IdentityContextKey).(models.Identity)
	if !ok {
		// TODO(eac): this is asserted already by @hasAuth. Should I just ignore the error?
		return nil, errors.New("invalid user")
	}

	return &identity, nil
}

func (r *queryResolver) Game(ctx context.Context, id *string) (*models.Game, error) {
	if id != nil {
		game, err := r.repo.GetGameById(*id)
		if err != nil {
			return nil, err
		}

		return game, nil
	}

	panic("not implemented")
}

func (r *queryResolver) Games(ctx context.Context, ids []string, states []models.GameState) ([]*models.Game, error) {
	if len(ids) > 0 && len(states) > 0 {
		return nil, errors.New("arguments are mutually exclusive")
	}

	if len(ids) > 0 {
		return r.repo.GetGamesByIds(ids)
	}

	if len(states) > 0 {
		return r.repo.GetGamesByState(states)
	}

	panic("not implemented")
}

func (r *queryResolver) MatchmakingRequests(ctx context.Context) ([]models.MatchmakingRequest, error) {
	id, err := r.auth.authForContext(ctx)
	if err != nil {
		return nil, err
	}

	requests, err := r.repo.GetMatchmakingRequestsForUser(id.User)
	if err != nil {
		return nil, err
	}

	return requests, nil
}

type subscriptionResolver struct{ *Resolver }

// gameLookupMaxAttempts bounds retries when a "matched" event arrives before
// the game read is visible (e.g. replica lag or a transient DB error).
const gameLookupMaxAttempts = 5

func (r *subscriptionResolver) MatchmakingRequestCompletions(ctx context.Context) (<-chan *models.MatchmakingRequestCompletionPayload, error) {
	id, err := r.auth.authForContext(ctx)
	if err != nil {
		return nil, err
	}

	sub := r.repo.SubscribeCtx(ctx, pubsub.MkTopic(pubsub.TopicCategoryMatchmakeRequests, id.User.Id))
	events := sub.Events()
	rv := make(chan *models.MatchmakingRequestCompletionPayload, 5)

	go func() {
		// On any exit path detach the underlying subscription so its broker
		// listener and forwarding goroutine are released — a closed websocket
		// or a failing game lookup must never leak a goroutine.
		defer sub.Unsubscribe()
		defer close(rv)

		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-events:
				if !ok {
					return
				}

				gameID, ok := event.Payload["game"].(string)
				if !ok {
					log.Printf("subscription: matched event missing game id: %+v", event)
					continue
				}

				game, gerr := r.lookupGameWithRetry(ctx, gameID)
				if gerr != nil {
					// After exhausting retries (or context cancellation),
					// tear this subscription down cleanly rather than block
					// forever or spin. The client may resubscribe.
					log.Printf("subscription: giving up fetching game %s: %s", gameID, gerr)
					return
				}

				payload := &models.MatchmakingRequestCompletionPayload{Game: *game}
				select {
				case rv <- payload:
				case <-ctx.Done():
					// Downstream channel closed / client gone: stop without
					// blocking.
					return
				}
			}
		}
	}()

	return rv, nil
}

// lookupGameWithRetry fetches the game for a matched event, retrying
// transient failures with capped backoff. A not-found or hard error after the
// retries is returned to the caller.
func (r *subscriptionResolver) lookupGameWithRetry(ctx context.Context, gameID string) (*models.Game, error) {
	delay := 20 * time.Millisecond

	for attempt := 1; attempt <= gameLookupMaxAttempts; attempt++ {
		game, err := r.repo.GetGameById(gameID)
		if err == nil {
			return game, nil
		}

		log.Printf("subscription: game lookup attempt %d for %s failed: %s", attempt, gameID, err)

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}

	return nil, errors.New("game lookup failed after retries")
}
