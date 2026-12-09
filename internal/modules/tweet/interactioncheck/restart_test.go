package interactioncheck_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	tweetaction "twitter_clone/internal/modules/tweet/action"
	tweetbookmark "twitter_clone/internal/modules/tweet/bookmark"
	"twitter_clone/internal/pkg/apperror"
)

// TestRestartRecovery verifies A7: while Postgres is restarted (a short
// connection outage), in-flight operations either commit fully or roll back
// fully; after recovery, retried operations converge to counts that match
// the records exactly.
//
// It is opt-in because it restarts a Docker container:
//
//	TEST_RESTART_CONTAINER=gsb79122-pg \
//	  go test ./internal/modules/tweet/interactioncheck -run TestRestartRecovery -v -count=1
func TestRestartRecovery(t *testing.T) {
	container := os.Getenv("TEST_RESTART_CONTAINER")
	if container == "" {
		t.Skip("set TEST_RESTART_CONTAINER=<postgres container name> to run the restart recovery drill")
	}
	p := skipIfNoDB(t)
	ctx := context.Background()

	owner := createUser(t, p)
	tid := createTweet(t, p, owner)
	const n = 20
	users := make([]int64, n)
	for i := range users {
		users[i] = createUser(t, p)
	}

	actionSvc := tweetaction.NewTweetActionService(tweetaction.NewUserActionRepository(p))
	bmSvc := tweetbookmark.NewBookMarkService(tweetbookmark.NewBookMarkRepository(p))

	stop := make(chan struct{})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		step := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			u := users[step%n]
			step++
			// During the outage these may fail; that is expected. Every call
			// is idempotent so repeated attempts converge.
			_ = actionSvc.Like(u, tid)
			_ = bmSvc.Add(u, tid)
			if step%2 == 0 {
				_ = actionSvc.Dislike(u, tid)
			} else {
				_ = actionSvc.RemoveReaction(u, tid)
			}
			_ = bmSvc.Remove(u, tid)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Let the worker establish some state, then restart the database.
	time.Sleep(2 * time.Second)
	t.Logf("restarting container %s ...", container)
	restartCmd := exec.Command("docker", "restart", container)
	if out, err := restartCmd.CombinedOutput(); err != nil {
		close(stop)
		<-workerDone
		t.Fatalf("docker restart %s failed: %v: %s", container, err, out)
	}

	// Wait for the database to accept connections again (the pool reconnects
	// automatically; ping until it works).
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if err := p.Ping(ctx); err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err := p.Ping(ctx); err != nil {
		close(stop)
		<-workerDone
		t.Fatalf("database did not recover after restart: %v", err)
	}
	t.Log("database is reachable again")

	// Stop the chaotic worker and let any in-flight tx settle.
	close(stop)
	<-workerDone
	time.Sleep(500 * time.Millisecond)

	// Deterministic final round with bounded retries: every operation must
	// eventually succeed; idempotency guarantees the effect is exactly one.
	retry := func(what string, fn func() *apperror.AppError) {
		t.Helper()
		var last string
		for attempt := 0; attempt < 60; attempt++ {
			if ae := fn(); ae == nil {
				return
			} else {
				last = ae.Message
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatalf("operation %s did not converge after restart: %s", what, last)
	}

	for i, u := range users {
		retry(fmt.Sprintf("like/%d", u), func() *apperror.AppError {
			return actionSvc.Like(u, tid)
		})
		retry(fmt.Sprintf("bookmark/%d", u), func() *apperror.AppError {
			return bmSvc.Add(u, tid)
		})
		if i%2 == 0 {
			retry(fmt.Sprintf("dislike/%d", u), func() *apperror.AppError {
				return actionSvc.Dislike(u, tid)
			})
		} else {
			retry(fmt.Sprintf("remove/%d", u), func() *apperror.AppError {
				return actionSvc.RemoveReaction(u, tid)
			})
		}
	}

	// Verify the invariant against the source records with zero deviation.
	assertCountsMatchRecords(t, p, tid)
	c := readTweetCounts(t, p, tid)
	t.Logf("post-restart final counts: %+v", c)
	if c.LikeCount < 0 || c.DislikeCount < 0 || c.BookmarkCount < 0 {
		t.Fatalf("negative counter after restart: %+v", c)
	}
}
