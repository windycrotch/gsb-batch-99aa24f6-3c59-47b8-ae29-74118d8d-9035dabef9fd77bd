package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/jmoiron/sqlx"
	"github.com/tengen-io/server/pubsub"
)

type Repository struct {
	db     *sqlx.DB
	tx     *sqlx.Tx
	pubsub *pubsub.DbPubSub
}

func NewRepository(db *sqlx.DB, pubsub *pubsub.DbPubSub) *Repository {
	return &Repository{
		db:     db,
		pubsub: pubsub,
	}
}

// WithTx runs f inside a single database transaction. The transaction is
// committed when f returns nil and rolled back otherwise. A rollback or
// commit failure is reported (joined with f's error) so callers never have
// to guess whether the transaction actually took effect.
func (r *Repository) WithTx(f func(r *Repository) error) error {
	tx, err := r.db.Beginx()
	if err != nil {
		return err
	}

	rTx := &Repository{
		db:     r.db,
		tx:     tx,
		pubsub: r.pubsub,
	}

	if err = f(rTx); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			return fmt.Errorf("tx body failed: %v; rollback also failed: %w", err, rbErr)
		}
		return err
	}

	if err = tx.Commit(); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			// Commit may have already succeeded; a failed rollback here is
			// logged for diagnostics but the commit error is what matters.
			log.Printf("repository: rollback after failed commit returned: %s", rbErr)
		}
		return err
	}
	return nil
}

func (r *Repository) Publish(topic pubsub.TopicCategory, payload pubsub.Event) error {
	var tx *sqlx.Tx
	if r.tx == nil {
		itx, err := r.db.Beginx()
		if err != nil {
			return err
		}

		tx = itx
	} else {
		tx = r.tx
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		if r.tx == nil {
			_ = tx.Rollback()
		}
		return err
	}

	_, err = tx.Exec("SELECT pg_notify($1, $2)", string(topic), string(payloadBytes))
	if err != nil {
		if r.tx == nil {
			_ = tx.Rollback()
		}
		return err
	}

	if r.tx == nil {
		if err = tx.Commit(); err != nil {
			return err
		}
	}

	return nil
}

// q returns the active transaction when the repository was created inside
// WithTx, otherwise the pooled database handle. Every query/exec must go
// through this so work issued inside a transaction actually participates in
// it — using r.db directly would run on a separate connection, see neither
// the transaction's locks nor its uncommitted rows, and can self-deadlock.
func (r *Repository) q() sqlx.Ext {
	if r.tx != nil {
		return r.tx
	}
	return r.db
}

// rebind converts '?' placeholders to the driver's dialect using whichever
// handle (transaction or pool) this repository is bound to.
func (r *Repository) rebind(query string) string {
	if r.tx != nil {
		return r.tx.Rebind(query)
	}
	return r.db.Rebind(query)
}

func (r *Repository) Subscribe(topic pubsub.Topic) <-chan pubsub.Event {
	return r.pubsub.Subscribe(topic)
}

// SubscribeCtx returns a lifecycle-managed subscription; callers must
// Unsubscribe it (or cancel ctx) to release its goroutine and broker
// listener.
func (r *Repository) SubscribeCtx(ctx context.Context, topic pubsub.Topic) *pubsub.Subscription {
	return r.pubsub.SubscribeCtx(ctx, topic)
}
