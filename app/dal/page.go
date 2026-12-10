package dal

import (
	"context"
	"forgeturl-server/api/common"
	"forgeturl-server/conf"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/gen"
	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type pageImpl struct {
}

var Page = &pageImpl{}

func (*pageImpl) Create(ctx context.Context, page *model.Page, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	err := u.WithContext(ctx).Create(page)
	return transGormErr(err)
}

// GetSelfPage 获取用户的默认页面
// 这个页面是用户的默认页面，通常是用户的个人主页
func (*pageImpl) GetSelfPage(ctx context.Context, uid int64, tx ...*query.Query) (*model.Page, error) {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	data, err := u.WithContext(ctx).Where(u.UID.Eq(uid)).First()
	if err != nil {
		return nil, transGormErr(err)
	}
	return data, nil
}

// GetAllSelfPages 获取用户所有页面
func (*pageImpl) GetAllSelfPages(ctx context.Context, uid int64, tx ...*query.Query) ([]*model.Page, error) {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	data, err := u.WithContext(ctx).Where(u.UID.Eq(uid)).Order(u.ID.Asc()).Find()
	if err != nil {
		return nil, transGormErr(err)
	}
	return data, nil
}

// GetPage 可以通过多种id获取页面
func (*pageImpl) GetPage(ctx context.Context, uid int64, pageId string, tx ...*query.Query) (*model.Page, error) {
	// 这里缺少一些权限校验，比如是否是该页面的owner，是否是该页面的readonly，是否是该页面的edit，是否是该页面的admin
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	pageIdType := conf.ParseIdType(pageId)
	switch pageIdType {
	case conf.OwnerPage:
		do = do.Where(u.Pid.Eq(pageId), u.UID.Eq(uid)) // 默认页面，需要是该页面的owner。需要登录。
	case conf.ReadOnlyPage:
		do = do.Where(u.ReadonlyPid.Eq(pageId)) // 只读页面，谁都能访问。不需要登录。
	case conf.EditPage:
		do = do.Where(u.EditPid.Eq(pageId)) // 编辑分享可匿名读取；写入由 API 校验登录态。
	case conf.AdminPage:
		do = do.Where(u.AdminPid.Eq(pageId)) // 管理页面，谁有链接就能管理。需要登录。
	default:
		return nil, common.ErrBadRequest("invalid page id type")
	}

	page, err := do.First()
	if err != nil {
		return nil, transGormErr(err)
	}
	return page, nil
}

// GetPageBrief 通过pid获取页面，不获取content内容
func (*pageImpl) GetPageBrief(ctx context.Context, uid int64, pageId string, tx ...*query.Query) (*model.Page, error) {
	// 这里缺少一些权限校验，比如是否是该页面的owner，是否是该页面的readonly，是否是该页面的edit，是否是该页面的admin
	pageIdType := conf.ParseIdType(pageId)
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	switch pageIdType {
	case conf.OwnerPage:
		do = do.Where(u.Pid.Eq(pageId), u.UID.Eq(uid)) // 默认页面，需要是该页面的owner。需要登录。
	case conf.ReadOnlyPage:
		do = do.Where(u.ReadonlyPid.Eq(pageId)) // 只读页面，谁都能访问。不需要登录。
	case conf.EditPage:
		do = do.Where(u.EditPid.Eq(pageId)) // 编辑分享可匿名读取；写入由 API 校验登录态。
	case conf.AdminPage:
		do = do.Where(u.AdminPid.Eq(pageId)) // 管理页面，谁有链接就能管理。需要登录。
	default:
		return nil, common.ErrBadRequest("invalid page id type")
	}

	do = do.Omit(u.Content)

	if len(tx) == 0 {
		page, err := do.First()
		if err != nil {
			return nil, transGormErr(err)
		}
		return page, nil
	}

	// Locked callers coordinate with link revocation / page deletion. Owner
	// ids already filter by the unique pid (uk_pid), so the FOR UPDATE lock is
	// acquired on the clustered/unique owner record directly.
	if pageIdType == conf.OwnerPage {
		do = do.Clauses(clause.Locking{Strength: "UPDATE"})
		page, err := do.First()
		if err != nil {
			return nil, transGormErr(err)
		}
		return page, nil
	}

	// Share id (R/E/A): the WHERE clause uses a non-unique secondary index
	// (idx_readonly_pid / idx_edit_pid / idx_admin_pid). Locking that read
	// directly would take the secondary-index record lock BEFORE the clustered
	// record; a concurrent revocation updates the same link column while
	// holding the clustered lock and then waits for the secondary lock, forming
	// an opposite-order deadlock (MySQL Error 1213) that rolls back the
	// revocation and lets the stale link keep joining.
	// Resolve the row with a non-locking read first, then lock the owner record
	// through the unique pid so every page mutation acquires locks in the same
	// order (owner unique/clustered first).
	page, err := do.First()
	if err != nil {
		return nil, transGormErr(err)
	}
	locked, err := u.WithContext(ctx).Omit(u.Content).
		Where(u.Pid.Eq(page.Pid)).
		Clauses(clause.Locking{Strength: "UPDATE"}).First()
	if err != nil {
		return nil, transGormErr(err)
	}
	// The locking read sees the latest committed version. If revocation or
	// deletion committed while we waited for the owner lock, the link column no
	// longer matches the requested share id: report NotFound so a new join is
	// rejected; an existing membership can still be removed via
	// RemoveSharedPage.
	stillLive := false
	switch pageIdType {
	case conf.ReadOnlyPage:
		stillLive = locked.ReadonlyPid == pageId
	case conf.EditPage:
		stillLive = locked.EditPid == pageId
	case conf.AdminPage:
		stillLive = locked.AdminPid == pageId
	}
	if !stillLive {
		return nil, transGormErr(gorm.ErrRecordNotFound)
	}
	return locked, nil
}

// GetPagesByPageIds loads every page referenced by a space's ordered entry ids
// (an owner pid O... or a share id R/E/A...) in a single query. Each page row
// is matched when any of its four id columns appears in pageIds; the caller
// resolves the exact link column per entry. This removes the per-entry N+1
// queries from GetMySpace on a 200-entry space. A database error is returned
// to the caller (never converted into a missing-page placeholder).
func (*pageImpl) GetPagesByPageIds(ctx context.Context, pageIds []string, tx ...*query.Query) ([]*model.Page, error) {
	if len(pageIds) == 0 {
		return nil, nil
	}
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx).Omit(u.Content)
	do = do.Where(u.Pid.In(pageIds...)).
		Or(u.ReadonlyPid.In(pageIds...)).
		Or(u.EditPid.In(pageIds...)).
		Or(u.AdminPid.In(pageIds...))
	pages, err := do.Find()
	if err != nil {
		return nil, transGormErr(err)
	}
	return pages, nil
}

func (*pageImpl) MustBeYourPage(ctx context.Context, uid int64, pageIds []string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	do = do.Select(u.ID).Where(u.UID.Eq(uid), u.Pid.In(pageIds...))
	infos, err := do.Find()
	if err != nil {
		return transGormErr(err)
	}
	if len(infos) != len(pageIds) {
		return common.ErrNotYourPageOrPageNotExist()
	}
	return nil
}

const (
	MaskTitle = 1 << iota // 1
	MaskBrief             // 2
	MaskContent
)

func (*pageImpl) UpdatePage(ctx context.Context, mask, version int64, ownerPageId, title, brief, content string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}

	do := u.WithContext(ctx).Where(u.Pid.Eq(ownerPageId), u.Version.Eq(version))

	// 收集需要更新的字段
	fields := []field.Expr{u.Version}
	if mask&MaskTitle != 0 {
		fields = append(fields, u.Title)
	}
	if mask&MaskBrief != 0 {
		fields = append(fields, u.Brief)
	}
	if mask&MaskContent != 0 {
		fields = append(fields, u.Content)
	}

	// 一次性选择所有需要更新的字段
	do = do.Select(fields...)

	info, err := do.Updates(&model.Page{
		Title:   title,
		Brief:   brief,
		Content: content,
		Version: version + 1, // 更新版本号
	})
	if err != nil {
		return transGormErr(err)
	}

	if info.RowsAffected == 0 {
		return common.ErrUpdateMissNeedRefreshPage()
	}
	return nil
}

// DeleteByPid 可以通过adminPid、Pid进行页面删除
func (*pageImpl) DeleteByPid(ctx context.Context, uid int64, pid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	// 删除页面
	pT := conf.ParseIdType(pid)
	switch pT {
	case conf.OwnerPage:
		// 只能通过owner页面删除
		do = do.Where(u.UID.Eq(uid), u.Pid.Eq(pid))
	case conf.AdminPage:
		// 通过admin页面删除
		do = do.Where(u.UID.Eq(uid), u.AdminPid.Eq(pid))
	default:
		return common.ErrNotSupport()
	}
	_, err := do.Delete()
	if err != nil {
		return transGormErr(err)
	}
	return nil
}

// CleanPage 把某个页面所有内容清除，仅该页面归属者才能清楚
func (*pageImpl) CleanPage(ctx context.Context, uid int64, pid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	_, err := do.Where(u.UID.Eq(uid), u.Pid.Eq(pid)).UpdateSimple(u.Content.Value(""))
	return transGormErr(err)
}

// UnlinkPage 解除页面链接
// 不真删，只是把该页面链接移除
// 需要该页面创建者，才有权限移除
// pid只能删除不能unlink
func (*pageImpl) UnlinkPage(ctx context.Context, uid int64, pid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	do = do.Where(u.UID.Eq(uid))
	var err error

	pT := conf.ParseIdType(pid)
	var result gen.ResultInfo
	switch pT {
	case conf.OwnerPage:
		// 不允许unlink
		return common.ErrNotSupport()
	case conf.ReadOnlyPage:
		result, err = do.Where(u.ReadonlyPid.Eq(pid)).UpdateSimple(u.ReadonlyPid.Value(""))
	case conf.EditPage:
		result, err = do.Where(u.EditPid.Eq(pid)).UpdateSimple(u.EditPid.Value(""))
	case conf.TempPage:
		// 临时页面不需要unlink
		return common.ErrNotSupport()
	case conf.AdminPage:
		result, err = do.Where(u.AdminPid.Eq(pid)).UpdateSimple(u.AdminPid.Value(""))
	}
	if err != nil {
		return transGormErr(err)
	}
	if result.RowsAffected == 0 {
		return common.ErrNotYourPageOrLinkNotExist()
	}

	return nil
}

func (*pageImpl) UpdateReadonlyPid(ctx context.Context, pid, readonlyPid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	_, err := do.Where(u.Pid.Eq(pid)).UpdateSimple(u.ReadonlyPid.Value(readonlyPid))
	return transGormErr(err)
}

func (*pageImpl) UpdateEditPid(ctx context.Context, pid, editPid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	_, err := do.Where(u.Pid.Eq(pid)).UpdateSimple(u.EditPid.Value(editPid))
	return transGormErr(err)
}

func (*pageImpl) UpdateAdminPid(ctx context.Context, pid, adminPid string, tx ...*query.Query) error {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}
	do := u.WithContext(ctx)
	_, err := do.Where(u.Pid.Eq(pid)).UpdateSimple(u.AdminPid.Value(adminPid))
	return transGormErr(err)
}

// UnlinkPageByType 根据page_type解除页面链接
// 需要该页面创建者才有权限移除
// 返回被移除的链接pid，用于后续清理user_page表
func (*pageImpl) UnlinkPageByType(ctx context.Context, uid int64, ownerPid string, pageType string, tx ...*query.Query) (string, error) {
	u := Q.Page
	if len(tx) > 0 {
		u = tx[0].Page
	}

	// 首先验证所有权并获取页面
	page, err := u.WithContext(ctx).Where(u.UID.Eq(uid), u.Pid.Eq(ownerPid)).First()
	if err != nil {
		return "", transGormErr(err)
	}
	if page == nil {
		return "", common.ErrNotYourPageOrPageNotExist()
	}

	var linkPid string

	switch pageType {
	case conf.ReadOnlyStr:
		linkPid = page.ReadonlyPid
		if linkPid == "" {
			return "", nil // 已经为空，直接返回成功
		}
		_, err = u.WithContext(ctx).Where(u.UID.Eq(uid), u.Pid.Eq(ownerPid)).UpdateSimple(u.ReadonlyPid.Value(""))
	case conf.EditStr:
		linkPid = page.EditPid
		if linkPid == "" {
			return "", nil
		}
		_, err = u.WithContext(ctx).Where(u.UID.Eq(uid), u.Pid.Eq(ownerPid)).UpdateSimple(u.EditPid.Value(""))
	case conf.AdminStr:
		linkPid = page.AdminPid
		if linkPid == "" {
			return "", nil
		}
		_, err = u.WithContext(ctx).Where(u.UID.Eq(uid), u.Pid.Eq(ownerPid)).UpdateSimple(u.AdminPid.Value(""))
	default:
		return "", common.ErrBadRequest("invalid page type")
	}

	if err != nil {
		return "", transGormErr(err)
	}

	return linkPid, nil
}
