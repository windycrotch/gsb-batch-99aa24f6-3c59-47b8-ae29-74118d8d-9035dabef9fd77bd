package dal

import (
	"context"

	"forgeturl-server/api/common"
	"forgeturl-server/conf"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/gen"
	"gorm.io/gorm/clause"
)

type userPageImpl struct{}

var UserPage = &userPageImpl{}

func (*userPageImpl) GetUserPageIds(ctx context.Context, uid int64, tx ...*query.Query) ([]string, error) {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	pageids := make([]string, 0)
	err := u.WithContext(ctx).Select(u.Pid).Where(u.UID.Eq(uid)).Order(u.Sort.Asc(), u.ID.Asc()).Scan(&pageids)
	if err != nil {
		return nil, transGormErr(err)
	}
	return pageids, nil
}

func (*userPageImpl) SaveUserPageIds(ctx context.Context, uid int64, pageids []string, tx ...*query.Query) error {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	// user_page is an ordering/association table. Records must be physically
	// removed before rebuilding the list; a soft delete would leave (uid, pid)
	// occupied by the unique index and make the second page fail to insert.
	_, err := u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid)).Delete()
	if err != nil {
		return transGormErr(err)
	}

	datas := make([]*model.UserPage, 0, len(pageids))
	for idx, pageid := range pageids {
		datas = append(datas, &model.UserPage{
			UID:  uid,
			Pid:  pageid,
			Sort: int64(idx),
		})
	}
	// 再插入新的
	if len(datas) == 0 {
		return nil
	}
	err = u.WithContext(ctx).Create(datas...)
	if err != nil {
		return transGormErr(err)
	}
	return nil
}

// ReorderUserPages atomically persists a reconciled, fully-ordered space list.
// A single multi-row INSERT ... ON DUPLICATE KEY UPDATE assigns dense sort
// positions in place. sort is not covered by any index, so updating it does
// not churn the uk_uid_pid secondary index the way delete-all + re-insert
// does (important under 50 concurrent full-list saves serialized by the per-user
// lock). The upsert also revives legacy soft-deleted rows. Associations absent
// from the requested list are physically removed. Must run inside
// WithUserPageLock so the read-reconcile-write is one serialized critical
// section per user.
func (*userPageImpl) ReorderUserPages(ctx context.Context, uid int64, pageids []string, tx ...*query.Query) error {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	if len(pageids) == 0 {
		_, err := u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid)).Delete()
		return transGormErr(err)
	}

	datas := make([]*model.UserPage, 0, len(pageids))
	for idx, pageid := range pageids {
		datas = append(datas, &model.UserPage{
			UID:  uid,
			Pid:  pageid,
			Sort: int64(idx),
		})
	}
	err := u.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "uid"}, {Name: "pid"}},
		// AssignmentColumns uses the dialect-neutral "excluded" reference; the
		// MySQL dialector rewrites it to VALUES(`sort`) / VALUES(`deleted_at`).
		// It also passes gorm/gen's OnConflict security check (raw gorm.Expr
		// assignments are banned there).
		DoUpdates: clause.AssignmentColumns([]string{"sort", "deleted_at"}),
	}).Create(datas...)
	if err != nil {
		return transGormErr(err)
	}

	// The reconcile step guarantees every current membership is in pageids;
	// this prune only removes stale/extra rows (and any soft-deleted tombstones
	// for pids no longer in the list).
	_, err = u.WithContext(ctx).Unscoped().
		Where(u.UID.Eq(uid), u.Pid.NotIn(pageids...)).Delete()
	if err != nil {
		return transGormErr(err)
	}
	return nil
}

func (*userPageImpl) DeleteUserPageId(ctx context.Context, uid int64, pageid string, tx ...*query.Query) (int64, error) {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	result, err := u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid), u.Pid.Eq(pageid)).Delete()
	if err != nil {
		return 0, transGormErr(err)
	}
	return result.RowsAffected, nil
}

func (*userPageImpl) RealDeletePage(ctx context.Context, page *model.Page, tx ...*query.Query) error {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	do := u.WithContext(ctx).Where(u.Pid.Eq(page.Pid))
	if page.ReadonlyPid != "" {
		do = do.Or(u.Pid.Eq(page.ReadonlyPid))
	}
	if page.EditPid != "" {
		do = do.Or(u.Pid.Eq(page.EditPid))
	}
	if page.AdminPid != "" {
		do = do.Or(u.Pid.Eq(page.AdminPid))
	}
	_, err := do.Delete()
	if err != nil {
		return transGormErr(err)
	}
	return nil
}

func (*userPageImpl) BatchRemovePageLink(ctx context.Context, pageid string, tx ...*query.Query) (int64, error) {
	// 批量删除pageid
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	pT := conf.ParseIdType(pageid)
	var result gen.ResultInfo
	if pT == conf.OwnerPage {
		// 删除该页面，必须是通过uid删除
		return 0, common.ErrNotSupport()
	}

	result, err := u.WithContext(ctx).Where(u.Pid.Eq(pageid)).Delete()
	if err != nil {
		return 0, transGormErr(err)
	}
	return result.RowsAffected, nil
}
