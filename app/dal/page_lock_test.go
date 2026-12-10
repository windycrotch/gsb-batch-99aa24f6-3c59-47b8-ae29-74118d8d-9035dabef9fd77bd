package dal

import (
	"context"
	"testing"
	"time"

	"forgeturl-server/api/common"

	"github.com/DATA-DOG/go-sqlmock"
)

func lockPageRows(owner int64, ownerPid, roPid, editPid, adminPid string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"uid", "pid", "readonly_pid", "edit_pid", "admin_pid", "title", "created_at", "updated_at",
	}).AddRow(owner, ownerPid, roPid, editPid, adminPid, "Lock Page",
		time.Unix(100, 0), time.Unix(100, 0))
}

// The share-id locking path must resolve via the secondary link column without
// a lock, then lock the owner record through the unique pid and revalidate the
// link on the current locked version. This is the lock-order protocol that
// prevents the revoke-vs-join InnoDB deadlock (Error 1213).
func TestGetPageBriefShareLockClusteredFirstAndRevalidates(t *testing.T) {
	t.Run("live link returns locked row", func(t *testing.T) {
		mock := mockUserPages(t)
		mock.ExpectQuery("SELECT .* FROM `page` WHERE .*`edit_pid`").
			WithArgs("Elock1", 1).
			WillReturnRows(lockPageRows(7, "Olock1", "Rlock1", "Elock1", "Alock1"))
		mock.ExpectQuery("SELECT .* FROM `page` WHERE `page`.`pid` = .*FOR UPDATE").
			WithArgs("Olock1", 1).
			WillReturnRows(lockPageRows(7, "Olock1", "Rlock1", "Elock1", "Alock1"))

		page, err := Page.GetPageBrief(context.Background(), 42, "Elock1", Q)
		if err != nil {
			t.Fatalf("GetPageBrief: %v", err)
		}
		if page.Pid != "Olock1" || page.EditPid != "Elock1" {
			t.Fatalf("unexpected locked page: %+v", page)
		}
	})

	t.Run("revoked while waiting for owner lock returns NotFound", func(t *testing.T) {
		mock := mockUserPages(t)
		// First non-locking resolve still sees the link (snapshot before revoke).
		mock.ExpectQuery("SELECT .* FROM `page` WHERE .*`edit_pid`").
			WithArgs("Egone", 1).
			WillReturnRows(lockPageRows(7, "Ogone", "Rgone", "Egone", "Agone"))
		// The locking read sees the latest committed row with edit_pid cleared.
		mock.ExpectQuery("SELECT .* FROM `page` WHERE `page`.`pid` = .*FOR UPDATE").
			WithArgs("Ogone", 1).
			WillReturnRows(lockPageRows(7, "Ogone", "", "", ""))

		_, err := Page.GetPageBrief(context.Background(), 42, "Egone", Q)
		if !common.IsErrNotFound(err) {
			t.Fatalf("expected NotFound after link revalidation, got %v", err)
		}
	})

	t.Run("already revoked at resolve time returns NotFound without owner lock", func(t *testing.T) {
		mock := mockUserPages(t)
		mock.ExpectQuery("SELECT .* FROM `page` WHERE .*`readonly_pid`").
			WithArgs("Rgone", 1).
			WillReturnRows(sqlmock.NewRows([]string{"pid"}))

		_, err := Page.GetPageBrief(context.Background(), 42, "Rgone", Q)
		if !common.IsErrNotFound(err) {
			t.Fatalf("expected NotFound, got %v", err)
		}
	})
}

// Owner ids keep the direct owner-predicate FOR UPDATE (unique owner lookup).
func TestGetPageBriefOwnerLockUsesOwnerPredicate(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `page` WHERE .*`pid` = .*`uid` = .*FOR UPDATE").
		WithArgs("Oown1", int64(42), 1).
		WillReturnRows(lockPageRows(42, "Oown1", "", "", ""))

	page, err := Page.GetPageBrief(context.Background(), 42, "Oown1", Q)
	if err != nil {
		t.Fatalf("GetPageBrief owner: %v", err)
	}
	if page.Pid != "Oown1" || page.UID != 42 {
		t.Fatalf("unexpected owner page: %+v", page)
	}
}
