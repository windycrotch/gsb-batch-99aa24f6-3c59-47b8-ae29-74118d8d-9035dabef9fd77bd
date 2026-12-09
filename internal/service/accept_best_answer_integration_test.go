package service

// 悬赏/最佳答案结算的并发与幂等集成测试。
//
// 运行方式（需要本地 MySQL 与 Redis）：
//
//	KUBBS_TEST_MYSQL_DSN='root:root123456@tcp(127.0.0.1:3307)/kubbs?charset=utf8mb4&parseTime=true&loc=Local' \
//	KUBBS_TEST_REDIS_ADDR='127.0.0.1:6380' \
//	go test ./internal/service/ -run 'TestAcceptBestAnswer' -v
//
// 未设置环境变量时自动跳过，不影响常规 go test ./...。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"kubbsv2/internal/model"
)

var acceptTestSeq uint64

func setupAcceptTest(t *testing.T) (*gorm.DB, *redis.Client, *ForumService, *SocialService) {
	t.Helper()
	dsn := os.Getenv("KUBBS_TEST_MYSQL_DSN")
	raddr := os.Getenv("KUBBS_TEST_REDIS_ADDR")
	if dsn == "" || raddr == "" {
		t.Skip("跳过集成测试：未设置 KUBBS_TEST_MYSQL_DSN / KUBBS_TEST_REDIS_ADDR")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{SkipDefaultTransaction: true})
	if err != nil {
		t.Fatalf("连接测试 MySQL 失败: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: raddr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("连接测试 Redis 失败: %v", err)
	}
	siteSvc := NewSiteService(db, rdb, nil, "KuBBS-Test")
	forumSvc := NewForumService(db, rdb, nil, siteSvc)
	socialSvc := NewSocialService(db, rdb, siteSvc)
	return db, rdb, forumSvc, socialSvc
}

func acceptTestUser(t *testing.T, db *gorm.DB, coins uint) uint64 {
	t.Helper()
	seq := atomic.AddUint64(&acceptTestSeq, 1)
	now := time.Now()
	u := model.User{
		Username:  fmt.Sprintf("acc_t%d_%d", now.UnixNano()%100000000, seq),
		Email:     fmt.Sprintf("acc_t%d_%d@test.local", now.UnixNano()%100000000, seq),
		Coins:     coins,
		Status:    1,
		CreatedAt: now,
		UpdatedAt: now,
		CoverPosY: 50,
		RoleTitle: "注册会员",
	}
	u.PasswordHash = "x"
	if err := db.Create(&u).Error; err != nil {
		t.Fatalf("创建测试用户失败: %v", err)
	}
	return u.ID
}

func acceptTestThread(t *testing.T, db *gorm.DB, ownerID uint64, bounty uint) uint64 {
	t.Helper()
	var board model.Board
	if err := db.First(&board).Error; err != nil {
		t.Fatalf("未找到可用版块: %v", err)
	}
	now := time.Now()
	th := model.Thread{
		BoardID:     board.ID,
		UserID:      ownerID,
		Title:       fmt.Sprintf("采纳结算并发测试帖 %d", now.UnixNano()),
		ContentMD:   "测试内容",
		BountyCoins: bounty,
		BumpedAt:    now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := db.Create(&th).Error; err != nil {
		t.Fatalf("创建测试主题失败: %v", err)
	}
	return th.ID
}

func acceptTestReply(t *testing.T, db *gorm.DB, threadID, authorID uint64, floor uint) uint64 {
	t.Helper()
	now := time.Now()
	r := model.Reply{
		ThreadID:  threadID,
		UserID:    authorID,
		FloorNum:  floor,
		ContentMD: "测试回复",
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := db.Create(&r).Error; err != nil {
		t.Fatalf("创建测试回复失败: %v", err)
	}
	return r.ID
}

func userCoins(t *testing.T, db *gorm.DB, userID uint64) uint {
	t.Helper()
	var u model.User
	if err := db.Select("coins").First(&u, userID).Error; err != nil {
		t.Fatalf("查询用户余额失败: %v", err)
	}
	return u.Coins
}

func countCoinLogs(t *testing.T, db *gorm.DB, bizType string, threadID uint64) int64 {
	t.Helper()
	var n int64
	if err := db.Model(&model.CoinLog{}).
		Where("biz_type = ? AND biz_id = ?", bizType, threadID).
		Count(&n).Error; err != nil {
		t.Fatalf("统计酷币流水失败: %v", err)
	}
	return n
}

func sumCoinLogs(t *testing.T, db *gorm.DB, bizType string, threadID uint64) int64 {
	t.Helper()
	var sum *int64
	if err := db.Model(&model.CoinLog{}).
		Where("biz_type = ? AND biz_id = ?", bizType, threadID).
		Select("COALESCE(SUM(delta),0)").Scan(&sum).Error; err != nil {
		t.Fatalf("汇总酷币流水失败: %v", err)
	}
	if sum == nil {
		return 0
	}
	return *sum
}

func countNotifications(t *testing.T, db *gorm.DB, userID uint64, linkLike string) int64 {
	t.Helper()
	var n int64
	if err := db.Model(&model.Notification{}).
		Where("user_id = ? AND link LIKE ?", userID, linkLike).
		Count(&n).Error; err != nil {
		t.Fatalf("统计通知失败: %v", err)
	}
	return n
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*p + 0.999999) // ceil
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// 20 个并发采纳请求打到同一悬赏帖：赏金必须只发放一次，其余请求返回冲突错误，
// 且 P95 ≤ 300ms、P99 ≤ 600ms。
func TestAcceptBestAnswer_BountyConcurrency(t *testing.T) {
	db, rdb, svc, socialSvc := setupAcceptTest(t)
	ctx := context.Background()

	const bounty = 50
	ownerID := acceptTestUser(t, db, 1000)
	answererID := acceptTestUser(t, db, 100)
	threadID := acceptTestThread(t, db, ownerID, bounty)
	replyID := acceptTestReply(t, db, threadID, answererID, 1)

	const N = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, N)
	durs := make([]time.Duration, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			t0 := time.Now()
			_, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, replyID)
			durs[i] = time.Since(t0)
			errs[i] = err
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, conflictCount int
	for _, err := range errs {
		switch {
		case err == nil:
			okCount++
		case errors.Is(err, ErrConflict):
			conflictCount++
		default:
			t.Fatalf("出现非预期错误类型: %v", err)
		}
	}
	if okCount+conflictCount != N {
		t.Fatalf("成功+冲突请求数应等于 %d，实际 ok=%d conflict=%d", N, okCount, conflictCount)
	}
	if okCount == 0 {
		t.Fatal("20 个并发请求中应恰好有一个生效，实际全部失败")
	}

	// 答主酷币净增恰好等于悬赏额
	if got := userCoins(t, db, answererID); got != 100+bounty {
		t.Fatalf("答主余额应为 %d，实际 %d", 100+bounty, got)
	}
	// 该帖 bounty_win 发放记录恰好 1 条，且总额等于悬赏额
	if n := countCoinLogs(t, db, "bounty_win", threadID); n != 1 {
		t.Fatalf("bounty_win 流水应恰好 1 条，实际 %d 条", n)
	}
	if sum := sumCoinLogs(t, db, "bounty_win", threadID); sum != bounty {
		t.Fatalf("bounty_win 流水总额应为 %d，实际 %d", bounty, sum)
	}
	// 最终只有一个最佳答案
	var th model.Thread
	if err := db.First(&th, threadID).Error; err != nil {
		t.Fatal(err)
	}
	if th.AcceptedReplyID == nil || *th.AcceptedReplyID != replyID {
		t.Fatalf("最佳答案应为回复 %d，实际 %+v", replyID, th.AcceptedReplyID)
	}
	if !th.BountyPaid {
		t.Fatal("悬赏应已标记为已发放")
	}
	// 采纳通知恰好 1 条，未读计数与数据库一致
	if n := countNotifications(t, db, answererID, fmt.Sprintf("/t/%d?%%", threadID)); n != 1 {
		t.Fatalf("答主采纳通知应恰好 1 条，实际 %d 条", n)
	}
	var dbUnread int64
	if err := db.Model(&model.Notification{}).
		Where("user_id = ? AND is_read = 0", answererID).Count(&dbUnread).Error; err != nil {
		t.Fatal(err)
	}
	if got := socialSvc.UnreadCount(ctx, answererID); got != dbUnread {
		t.Fatalf("未读计数应为 %d，实际 %d", dbUnread, got)
	}
	_ = rdb

	sorted := append([]time.Duration(nil), durs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p95 := percentile(sorted, 0.95)
	p99 := percentile(sorted, 0.99)
	t.Logf("并发采纳延迟: min=%v p95=%v p99=%v max=%v", sorted[0], p95, p99, sorted[len(sorted)-1])
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 响应时间应 ≤ 300ms，实际 %v", p95)
	}
	if p99 > 600*time.Millisecond {
		t.Fatalf("P99 响应时间应 ≤ 600ms，实际 %v", p99)
	}
}

// 悬赏帖结算后重复提交 50 次（含重复采纳、改采纳他人、取消采纳）：
// 余额与明细必须保持与单次采纳一致，改采纳/取消被明确拒绝。
func TestAcceptBestAnswer_BountyRepeatSubmit(t *testing.T) {
	db, _, svc, _ := setupAcceptTest(t)
	ctx := context.Background()

	const bounty = 20
	ownerID := acceptTestUser(t, db, 1000)
	answererID := acceptTestUser(t, db, 100)
	otherID := acceptTestUser(t, db, 100)
	threadID := acceptTestThread(t, db, ownerID, bounty)
	replyID := acceptTestReply(t, db, threadID, answererID, 1)
	otherReplyID := acceptTestReply(t, db, threadID, otherID, 2)

	if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, replyID); err != nil {
		t.Fatalf("首次采纳失败: %v", err)
	}

	for i := 0; i < 50; i++ {
		switch i % 3 {
		case 0: // 重复采纳同一回复：幂等成功，无副作用
			if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, replyID); err != nil {
				t.Fatalf("第 %d 次重复采纳同一回复应幂等成功，实际报错: %v", i, err)
			}
		case 1: // 改采纳他人：必须拒绝
			if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, otherReplyID); !errors.Is(err, ErrConflict) {
				t.Fatalf("第 %d 次改采纳他人应返回冲突错误，实际: %v", i, err)
			}
		case 2: // 取消采纳：必须拒绝
			if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, 0); !errors.Is(err, ErrConflict) {
				t.Fatalf("第 %d 次取消采纳应返回冲突错误，实际: %v", i, err)
			}
		}
	}

	if got := userCoins(t, db, answererID); got != 100+bounty {
		t.Fatalf("重复提交 50 次后答主余额应为 %d，实际 %d", 100+bounty, got)
	}
	if got := userCoins(t, db, otherID); got != 100 {
		t.Fatalf("未被采纳用户余额应保持 100，实际 %d", got)
	}
	if n := countCoinLogs(t, db, "bounty_win", threadID); n != 1 {
		t.Fatalf("bounty_win 流水应恰好 1 条，实际 %d 条", n)
	}
	if n := countNotifications(t, db, answererID, fmt.Sprintf("/t/%d?%%", threadID)); n != 1 {
		t.Fatalf("答主采纳通知应恰好 1 条，实际 %d 条", n)
	}
	var th model.Thread
	if err := db.First(&th, threadID).Error; err != nil {
		t.Fatal(err)
	}
	if th.AcceptedReplyID == nil || *th.AcceptedReplyID != replyID {
		t.Fatalf("最佳答案应仍为回复 %d", replyID)
	}
}

// 普通主题：首次采纳奖励只发一次；重复采纳幂等；取消后收回奖励，
// 前答主余额回到采纳前水平；重新采纳他人不重复发放。
func TestAcceptBestAnswer_NormalThreadLifecycle(t *testing.T) {
	db, _, svc, socialSvc := setupAcceptTest(t)
	ctx := context.Background()

	ownerID := acceptTestUser(t, db, 1000)
	ans1ID := acceptTestUser(t, db, 100)
	ans2ID := acceptTestUser(t, db, 200)
	threadID := acceptTestThread(t, db, ownerID, 0)
	reply1 := acceptTestReply(t, db, threadID, ans1ID, 1)
	reply2 := acceptTestReply(t, db, threadID, ans2ID, 2)

	cfg := svc.siteCfg(ctx)
	rewardCoins := uint(cfg.AcceptAnswerCoins)

	// 首次采纳：发放奖励
	rewarded, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, reply1)
	if err != nil || !rewarded {
		t.Fatalf("首次采纳应成功并发放奖励, rewarded=%v err=%v", rewarded, err)
	}
	if got := userCoins(t, db, ans1ID); got != 100+rewardCoins {
		t.Fatalf("首次采纳后答主余额应为 %d，实际 %d", 100+rewardCoins, got)
	}

	// 重复提交 50 次：余额、明细、通知均与单次采纳一致
	for i := 0; i < 50; i++ {
		if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, reply1); err != nil {
			t.Fatalf("第 %d 次重复采纳应幂等成功: %v", i, err)
		}
	}
	if got := userCoins(t, db, ans1ID); got != 100+rewardCoins {
		t.Fatalf("重复提交 50 次后答主余额应为 %d，实际 %d", 100+rewardCoins, got)
	}
	if n := countCoinLogs(t, db, "best_answer", threadID); n != 1 {
		t.Fatalf("best_answer 流水应恰好 1 条，实际 %d 条", n)
	}
	if n := countNotifications(t, db, ans1ID, fmt.Sprintf("/t/%d?%%", threadID)); n != 1 {
		t.Fatalf("重复采纳不应产生多余通知，实际 %d 条", n)
	}
	var dbUnread1 int64
	_ = db.Model(&model.Notification{}).Where("user_id = ? AND is_read = 0", ans1ID).Count(&dbUnread1).Error
	if got := socialSvc.UnreadCount(ctx, ans1ID); got != dbUnread1 {
		t.Fatalf("重复采纳后未读计数应为 %d，实际 %d", dbUnread1, got)
	}

	// 未取消直接改采纳他人：必须拒绝
	if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, reply2); !errors.Is(err, ErrConflict) {
		t.Fatalf("未取消直接改采纳他人应返回冲突错误，实际: %v", err)
	}

	// 取消采纳：收回首次采纳奖励，前答主余额回到采纳前水平
	if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, 0); err != nil {
		t.Fatalf("取消采纳失败: %v", err)
	}
	if got := userCoins(t, db, ans1ID); got != 100 {
		t.Fatalf("取消采纳后前答主余额应回到 100，实际 %d", got)
	}
	if n := countCoinLogs(t, db, "best_answer_revoke", threadID); n != 1 {
		t.Fatalf("best_answer_revoke 收回流水应恰好 1 条，实际 %d 条", n)
	}

	// 重复取消：幂等，不重复收回
	for i := 0; i < 5; i++ {
		if _, err := svc.AcceptBestAnswer(ctx, ownerID, threadID, 0); err != nil {
			t.Fatalf("第 %d 次重复取消应幂等成功: %v", i, err)
		}
	}
	if got := userCoins(t, db, ans1ID); got != 100 {
		t.Fatalf("重复取消后前答主余额应仍为 100，实际 %d", got)
	}
	if n := countCoinLogs(t, db, "best_answer_revoke", threadID); n != 1 {
		t.Fatalf("重复取消不应产生多余收回流水，实际 %d 条", n)
	}

	// 重新采纳他人：成功但不得重复发放奖励
	rewarded, err = svc.AcceptBestAnswer(ctx, ownerID, threadID, reply2)
	if err != nil {
		t.Fatalf("取消后重新采纳他人失败: %v", err)
	}
	if rewarded {
		t.Fatal("首次采纳奖励已发放过，重新采纳他人不应再发放")
	}
	if got := userCoins(t, db, ans2ID); got != 200 {
		t.Fatalf("重新采纳他人不得重复发放奖励，答主2余额应为 200，实际 %d", got)
	}
	if got := userCoins(t, db, ans1ID); got != 100 {
		t.Fatalf("重新采纳他人后前答主余额应仍为采纳前水平 100，实际 %d", got)
	}
	if n := countCoinLogs(t, db, "best_answer", threadID); n != 1 {
		t.Fatalf("best_answer 流水仍应恰好 1 条，实际 %d 条", n)
	}
	var th model.Thread
	if err := db.First(&th, threadID).Error; err != nil {
		t.Fatal(err)
	}
	if th.AcceptedReplyID == nil || *th.AcceptedReplyID != reply2 {
		t.Fatalf("最佳答案应为回复 %d", reply2)
	}
}

// 普通主题并发采纳两个不同回复：最终只有一个最佳答案，奖励只发一次。
func TestAcceptBestAnswer_NormalThreadConcurrentDifferentReplies(t *testing.T) {
	db, _, svc, _ := setupAcceptTest(t)
	ctx := context.Background()

	ownerID := acceptTestUser(t, db, 1000)
	ans1ID := acceptTestUser(t, db, 100)
	ans2ID := acceptTestUser(t, db, 100)
	threadID := acceptTestThread(t, db, ownerID, 0)
	reply1 := acceptTestReply(t, db, threadID, ans1ID, 1)
	reply2 := acceptTestReply(t, db, threadID, ans2ID, 2)

	const N = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			rid := reply1
			if i%2 == 1 {
				rid = reply2
			}
			_, errs[i] = svc.AcceptBestAnswer(ctx, ownerID, threadID, rid)
		}(i)
	}
	close(start)
	wg.Wait()

	var th model.Thread
	if err := db.First(&th, threadID).Error; err != nil {
		t.Fatal(err)
	}
	if th.AcceptedReplyID == nil {
		t.Fatal("并发采纳后应存在最佳答案")
	}
	// 与获胜回复不同的请求必须全部冲突失败、无副作用
	for i, err := range errs {
		want := reply1
		if i%2 == 1 {
			want = reply2
		}
		if want != *th.AcceptedReplyID && !errors.Is(err, ErrConflict) {
			t.Fatalf("请求 %d 未获胜应返回冲突错误，实际: %v", i, err)
		}
	}
	if n := countCoinLogs(t, db, "best_answer", threadID); n != 1 {
		t.Fatalf("并发下 best_answer 流水应恰好 1 条，实际 %d 条", n)
	}
	total := userCoins(t, db, ans1ID) + userCoins(t, db, ans2ID)
	cfg := svc.siteCfg(ctx)
	if want := uint(200 + cfg.AcceptAnswerCoins); total != want {
		t.Fatalf("两位答主余额合计应为 %d，实际 %d", want, total)
	}
}
