package relay

// 任务 79097 的验收测试与压测：把题面 P2/P3/P4 与验收项 A1–A9 的数值条件固化为
// 本地可重复运行的 Go 测试。全部走生产入口（Server.handleJoin / handleRegister 与
// SessionManager 的真实状态机），不打桩核心判定。
//
// 复现命令（Windows / Linux 均可，依赖见 go.mod）：
//
//	go test ./internal/relay/ -run 'TestAcceptance' -count=1 -v
//	go test ./internal/relay/ -run 'Join|Pause|Gen|Reuse|Disconnect' -race -count=3
//	go test ./internal/relay/ -run 'Reuse' -bench 'BenchmarkAcceptanceReuseDecision' -benchtime=200x -count=3
//
// 验收阈值：
//   - 暂停期连续 200 次加入：全部 proto.ErrJoinUnavailable，0 失败计分、0 封禁、0 断连；
//   - 暂停到期后 1s 内新加入成功（TestAcceptanceA3）；
//   - 并发乱序代次：最终状态 == 最大代次请求要求的状态（TestAcceptanceA4）；
//   - 暂停窗口内同 ClientID share 重连：原会话原码（TestAcceptanceA5）；
//   - help 去抖窗口内重连（含暂停叠加）：继续占用原配对（TestAcceptanceA6）；
//   - 去抖过完未回：share 收到 PEER_DISCONNECTED（TestAcceptanceA7）；
//   - 100 次掉线重连复用成功率 100%，单次复用判定 P95 ≤ 50ms（TestAcceptanceA8）。

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/remote-assist/tool/internal/proto"
	"github.com/remote-assist/tool/internal/relay/blocklist"
	"github.com/remote-assist/tool/pkg/relayext"
)

// accHighLimitConfig 返回一组把 join 突发/速率放到远超验收请求量的配置：
// 200 次连续请求发生在同一连接/IP 上，验收要测的是「暂停语义」而不是限流，
// 限流本身的断连行为由 TestJoinPausedRateLimitedClosesConn 单独覆盖。
func accHighLimitConfig(bl *blocklist.List) *Config {
	return &Config{
		CodeTTL:    time.Hour,
		CodeLength: 10,
		Blocklist:  bl,
		Limits: Limits{
			JoinRatePerIP:   1_000_000,
			JoinBurstPerIP:  1_000_000,
			JoinRateGlobal:  1_000_000,
			JoinBurstGlobal: 1_000_000,
		},
	}
}

func accNewServer(t *testing.T, bl *blocklist.List) *Server {
	t.Helper()
	srv, err := NewServer(accHighLimitConfig(bl))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv
}

// accJoinResponses 取出内存连接上的全部 JoinResponse（按发送顺序）。
func accJoinResponses(t *testing.T, conn *reuseProtocolConn) []*proto.JoinResponse {
	t.Helper()
	msgs := conn.messages(t)
	out := make([]*proto.JoinResponse, 0, len(msgs))
	for _, m := range msgs {
		if m.Type != proto.MsgJoinResponse {
			t.Fatalf("期望 MsgJoinResponse，实际 %s", m.Type)
		}
		var resp proto.JoinResponse
		if err := proto.DecodePayload(&m, &resp); err != nil {
			t.Fatalf("decode JoinResponse: %v", err)
		}
		out = append(out, &resp)
	}
	return out
}

// accErrorCode 从连接消息里找指定错误码（找不到返回空串）。
func accFindErrorCode(t *testing.T, conn *reuseProtocolConn, code string) bool {
	t.Helper()
	for _, m := range conn.messages(t) {
		if m.Type != proto.MsgError {
			continue
		}
		var em proto.ErrorMessage
		if err := proto.DecodePayload(&m, &em); err != nil {
			t.Fatalf("decode ErrorMessage: %v", err)
		}
		if em.Code == code {
			return true
		}
	}
	return false
}

// TestAcceptanceA1A2_Pause200UniformMarkerNoPenalty 对应 A1/A2/A9：
// 暂停期间连续 200 次加入（同一连接/IP，混合有效码/无效码/小写码，且有效码会话
// 已有在线协助端），全部回同一个不可用标记；不累计失败、不封禁、不关闭任何连接；
// 已建立的配对原样在线；暂停状态不被这些请求改变。
func TestAcceptanceA1A2_Pause200UniformMarkerNoPenalty(t *testing.T) {
	bl := newTestBlocklist(t)
	srv := accNewServer(t, bl)

	// 先建立一个完整配对（A9 的「已建立配对」）。
	shareConn := &reuseProtocolConn{remoteAddr: "10.70.0.1:5000"}
	share := &ClientConn{ID: "acc-a1-share", ClientID: "acc-a1-cid", Conn: shareConn}
	const pairedCode = "ACCPAIR001" // 10 字符
	sess, err := srv.sessions.CreateSession(pairedCode, share, time.Hour, "acc-a1-cid", "10.70.0.1", 100, 1000)
	if err != nil {
		t.Fatal(err)
	}
	helpConn := &reuseProtocolConn{remoteAddr: "10.70.0.2:5001"}
	help := &ClientConn{ID: "acc-a1-help", Conn: helpConn}
	if _, err := srv.sessions.JoinSession(pairedCode, help); err != nil {
		t.Fatal(err)
	}
	if !srv.sessions.ActivateDataPlane(sess.ID, share.ID, help.ID) {
		t.Fatal("ActivateDataPlane 失败")
	}

	if err := srv.PauseJoins("升级窗口", time.Hour, 0); err != nil {
		t.Fatal(err)
	}

	joinerConn := &reuseProtocolConn{remoteAddr: "10.99.0.200:6000"}
	joiner := &ClientConn{ID: "acc-a1-joiner", Conn: joinerConn}
	codes := []string{
		pairedCode,    // 有效码，且已有在线协助端（新加入者应被暂停挡住，而不是走 has_helper）
		"NOSUCHCODE9", // 不存在的码
		"accpair001",  // 小写形式
	}
	const n = 200
	for i := 0; i < n; i++ {
		code := codes[i%len(codes)]
		if closeConn := srv.handleJoin(joiner, proto.JoinRequest{Code: code}); closeConn {
			t.Fatalf("第 %d 次暂停加入（code=%s）被要求断开连接", i+1, code)
		}
	}

	resps := accJoinResponses(t, joinerConn)
	if len(resps) != n {
		t.Fatalf("期望 %d 条 JoinResponse，实际 %d", n, len(resps))
	}
	for i, resp := range resps {
		if resp.Success {
			t.Fatalf("第 %d 次加入不应成功：%+v", i+1, resp)
		}
		if resp.Error != proto.ErrJoinUnavailable {
			t.Fatalf("第 %d 次标记 = %q，期望固定 %q", i+1, resp.Error, proto.ErrJoinUnavailable)
		}
	}

	if joiner.joinFailures != 0 {
		t.Fatalf("暂停拒绝累计 joinFailures=%d，应为 0", joiner.joinFailures)
	}
	if joiner.realJoinFailures != 0 {
		t.Fatalf("暂停拒绝累计 realJoinFailures=%d，应为 0", joiner.realJoinFailures)
	}
	if bl.IsBanned("10.99.0.200") {
		t.Fatal("暂停期 200 次加入后来源 IP 不应被封禁")
	}
	if joinerConn.isClosed() {
		t.Fatal("发起 200 次加入的连接不应被关闭")
	}

	// A9：已建立配对不受暂停牵连。
	if shareConn.isClosed() || helpConn.isClosed() {
		t.Fatal("暂停不得关闭已建立配对的任一端连接")
	}
	if !srv.sessions.IsPaired(sess.ID, share.ID, help.ID) {
		t.Fatal("暂停期间已建立的配对必须保持")
	}
	if got, ok := srv.sessions.GetSessionByClientID("acc-a1-cid"); !ok || got.ID != sess.ID {
		t.Fatalf("原配对会话应仍在：ok=%v got=%+v", ok, got)
	}
	if st := srv.JoinsState(); !st.Paused || st.Message != "升级窗口" {
		t.Fatalf("200 次加入不应改变暂停状态：%+v", st)
	}
}

// TestAcceptanceA3_RecoverWithinOneSecond 对应 A3：短 TTL 暂停按真实墙钟到期后，
// 1 秒内新加入必须恢复成功（惰性恢复，无需显式 Resume）。
func TestAcceptanceA3_RecoverWithinOneSecond(t *testing.T) {
	srv := accNewServer(t, nil)
	pauseStart := time.Now()
	const ttl = 200 * time.Millisecond
	if err := srv.PauseJoins("短窗口", ttl, 0); err != nil {
		t.Fatal(err)
	}
	expiryAt := pauseStart.Add(ttl)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.JoinsPaused() {
		time.Sleep(2 * time.Millisecond)
	}
	if srv.JoinsPaused() {
		t.Fatal("暂停 TTL 到期后应惰性恢复")
	}

	// 到期后立刻用新会话验证 join 已恢复。
	shareConn := &reuseProtocolConn{remoteAddr: "10.73.0.1:5000"}
	share := &ClientConn{ID: "acc-a3-share", Conn: shareConn}
	const code = "A3RECOVER1" // 10 字符
	if _, err := srv.sessions.CreateSession(code, share, time.Hour, "acc-a3-cid", "10.73.0.1", 100, 1000); err != nil {
		t.Fatal(err)
	}
	joinConn := &reuseProtocolConn{remoteAddr: "10.73.0.9:6000"}
	joiner := &ClientConn{ID: "acc-a3-joiner", Conn: joinConn}
	if closeConn := srv.handleJoin(joiner, proto.JoinRequest{Code: code}); closeConn {
		t.Fatal("恢复后的正常加入不应要求断连")
	}
	resps := accJoinResponses(t, joinConn)
	if len(resps) != 1 || !resps[0].Success {
		t.Fatalf("到期后加入应成功：%+v", resps)
	}
	if lag := time.Since(expiryAt); lag > time.Second {
		t.Fatalf("到期后 %.3fs 才完成恢复加入，超过 1s 预算", lag.Seconds())
	}
}

// TestAcceptanceA4_ConcurrentGenMaxWins 对应 A4：大量带代次的 pause/resume 乱序
// 并发提交后，最终状态必须等于最大代次请求所要求的状态；较小代次被拒且不改状态，
// 除 stale_gen 外不应有任何错误。
func TestAcceptanceA4_ConcurrentGenMaxWins(t *testing.T) {
	// 每个阶段用独立 Server；动作由代次奇偶决定，最大代次的动作即最终期望状态。
	runBatch := func(t *testing.T, maxGen uint64, extraDuplicates int, pauseIfEven bool, wantPaused bool, wantMessage string) {
		t.Helper()
		srv := accNewServer(t, nil)

		type genReq struct {
			g     uint64
			pause bool
		}
		rng := rand.New(rand.NewSource(79097 + int64(maxGen)))
		reqs := make([]genReq, 0, int(maxGen)+extraDuplicates)
		for g := uint64(1); g <= maxGen; g++ {
			pause := g%2 == 0
			if !pauseIfEven {
				pause = !pause
			}
			reqs = append(reqs, genReq{g: g, pause: pause})
		}
		for i := 0; i < extraDuplicates; i++ {
			g := uint64(1 + rng.Intn(int(maxGen)))
			pause := g%2 == 0
			if !pauseIfEven {
				pause = !pause
			}
			reqs = append(reqs, genReq{g: g, pause: pause})
		}
		rng.Shuffle(len(reqs), func(i, j int) { reqs[i], reqs[j] = reqs[j], reqs[i] })

		var wg sync.WaitGroup
		var mu sync.Mutex
		var unexpected []error
		wg.Add(len(reqs))
		for _, rq := range reqs {
			go func(rq genReq) {
				defer wg.Done()
				var err error
				if rq.pause {
					err = srv.PauseJoins(fmt.Sprintf("gen-%d", rq.g), time.Hour, rq.g)
				} else {
					err = srv.ResumeJoins(rq.g)
				}
				if err != nil && !errors.Is(err, relayext.ErrStaleGen) {
					mu.Lock()
					unexpected = append(unexpected, err)
					mu.Unlock()
				}
			}(rq)
		}
		wg.Wait()

		if len(unexpected) != 0 {
			t.Fatalf("并发代次提交出现非 stale 错误：%v", unexpected)
		}
		st := srv.JoinsState()
		if st.MaxGen != maxGen {
			t.Fatalf("MaxGen=%d，期望最大代次 %d", st.MaxGen, maxGen)
		}
		if st.Paused != wantPaused {
			t.Fatalf("最终 Paused=%v，期望 %v（最大代次 %d 的动作）", st.Paused, wantPaused, maxGen)
		}
		if wantPaused && st.Message != wantMessage {
			t.Fatalf("最终暂停备注=%q，期望 %q（最大代次请求的内容）", st.Message, wantMessage)
		}
	}

	// 阶段一：pause 当且仅当奇数；最大代次 64 是偶数 → resume，最终未暂停。
	runBatch(t, 64, 0, false, false, "")
	// 阶段二：pause 当且仅当偶数；最大代次 64 是偶数 → 暂停，内容是 gen-64。
	runBatch(t, 64, 0, true, true, "gen-64")
	// 阶段三：1..128 各一次 + 256 个随机重复（含相同最大代次），高竞争；
	// 最大代次 128 为偶数 → 暂停且内容 gen-128。
	runBatch(t, 128, 256, true, true, "gen-128")
}

// TestAcceptanceA5_ShareReconnectDuringPauseReusesCode 对应 A5：暂停窗口内 share
// 用同一持久 ClientID 重新注册（生产入口 handleRegister），必须复用原会话与原协助码；
// 暂停不阻断注册/复用，暂停状态本身也不被重连改变。
func TestAcceptanceA5_ShareReconnectDuringPauseReusesCode(t *testing.T) {
	srv := accNewServer(t, nil)
	const cid = "acc-a5-cid"

	// 首次注册拿到码，并形成一个已配对协助端。
	s1, reg1 := stickyRegister(t, srv, "acc-a5-share-1", cid, "", true)
	code := reg1.Code
	if code == "" {
		t.Fatal("首次注册未返回协助码")
	}
	h1, ok := stickyJoin(srv, "acc-a5-help-1", code)
	if !ok {
		t.Fatal("暂停前协助端加入失败")
	}
	_ = h1

	if err := srv.PauseJoins("升级窗口", time.Hour, 0); err != nil {
		t.Fatal(err)
	}

	// share 掉线（读循环清理的同一状态转换）：宽限续期并保留码映射。
	if r := srv.sessions.DisconnectClient(s1.ID); r == nil {
		t.Fatal("share 断开应返回 DisconnectResult")
	}

	// 暂停窗口内同一身份重连：handleRegister 的 ClientID 复用路径不受暂停影响。
	s2, reg2 := stickyRegister(t, srv, "acc-a5-share-2", cid, code, true)
	if s2 == nil {
		t.Fatal("重连注册返回空连接")
	}
	if reg2.Code != code {
		t.Fatalf("暂停窗口内同身份重连拿到新码 %q，期望原码 %q", reg2.Code, code)
	}
	got, ok := srv.sessions.GetSessionByClientID(cid)
	if !ok || got.Code != code || got.Share == nil || got.Share.ID != s2.ID {
		t.Fatalf("复用后会话绑定异常：ok=%v session=%+v newShare=%s", ok, got, s2.ID)
	}
	if !srv.JoinsPaused() {
		t.Fatal("share 重连不应解除暂停")
	}

	// 暂停仍然只挡「新加入」：另一个协助端拿原码加入依旧得到固定标记。
	joinerConn := &reuseProtocolConn{remoteAddr: "10.80.0.9:6009"}
	joiner := &ClientConn{ID: "acc-a5-new-help", Conn: joinerConn}
	if closeConn := srv.handleJoin(joiner, proto.JoinRequest{Code: code}); closeConn {
		t.Fatal("暂停期新加入被要求断连")
	}
	resps := accJoinResponses(t, joinerConn)
	if len(resps) != 1 || resps[0].Error != proto.ErrJoinUnavailable {
		t.Fatalf("重连后暂停仍应对新加入回固定标记：%+v", resps)
	}
}

// TestAcceptanceA6_HelpDebounceRejoinDuringPauseKeepsPairing 对应 A6 与合同 I2/S2：
// help 断连进入去抖窗口后，即使暂停生效，它用原码重连也必须接管原配对
// （JoinSession 取消去抖计时器、替换 Help 槽），而不是被暂停判定当成新加入拒绝。
// 暂停的固定标记只留给没有 pending 去抖槽的真正新加入。
func TestAcceptanceA6_HelpDebounceRejoinDuringPauseKeepsPairing(t *testing.T) {
	// 窗口取足够长（与 TestHelpRejoinWithinDebounceAfterTTL 一致）：重连是同步发起的，
	// 目的是验证「窗口内」的接管语义，不能让高负载调度把短计时器先耗到期。
	shrinkHelpDebounce(t, time.Minute)
	srv := accNewServer(t, nil)

	shareConn := &reuseProtocolConn{remoteAddr: "10.76.0.1:1001"}
	share := &ClientConn{ID: "acc-a6-share", ClientID: "acc-a6-cid", Conn: shareConn}
	const code = "A6DEB0001" // 10 字符
	sess, err := srv.sessions.CreateSession(code, share, time.Hour, "acc-a6-cid", "10.76.0.1", 100, 1000)
	if err != nil {
		t.Fatal(err)
	}
	oldHelpConn := &reuseProtocolConn{remoteAddr: "10.76.0.2:1002"}
	oldHelp := &ClientConn{ID: "acc-a6-help-old", Conn: oldHelpConn}
	if _, err := srv.sessions.JoinSession(code, oldHelp); err != nil {
		t.Fatal(err)
	}

	if err := srv.PauseJoins("升级窗口", time.Hour, 0); err != nil {
		t.Fatal(err)
	}

	// 旧 help 连接抖动断开：去抖窗口开始（Help 槽保留为 pending）。
	if r := srv.sessions.DisconnectClient(oldHelp.ID); r == nil {
		t.Fatal("help 断连应返回 DisconnectResult")
	}
	srv.sessions.mu.Lock()
	pending := sess.pendingHelpID
	timerArmed := sess.helpDisconnectTimer != nil
	srv.sessions.mu.Unlock()
	if pending != oldHelp.ID || !timerArmed {
		t.Fatalf("去抖应已开始：pending=%q timer=%v", pending, timerArmed)
	}

	// 窗口内新连接代表同一协助端用原码回来，且暂停正在生效——必须成功接管。
	newHelpConn := &reuseProtocolConn{remoteAddr: "10.76.0.3:1003"}
	newHelp := &ClientConn{ID: "acc-a6-help-new", Conn: newHelpConn}
	if closeConn := srv.handleJoin(newHelp, proto.JoinRequest{Code: code}); closeConn {
		t.Fatal("去抖窗口内重连不应被要求断连")
	}
	resps := accJoinResponses(t, newHelpConn)
	if len(resps) != 1 || !resps[0].Success {
		t.Fatalf("去抖窗口内的配对恢复应加入成功：%+v（暂停标记=%q）", resps, proto.ErrJoinUnavailable)
	}

	srv.sessions.mu.Lock()
	gotHelp := sess.Help
	gotPending := sess.pendingHelpID
	gotTimer := sess.helpDisconnectTimer
	srv.sessions.mu.Unlock()
	if gotHelp == nil || gotHelp.ID != newHelp.ID {
		t.Fatalf("Help 槽应被重连者 %s 占用，实际 %+v", newHelp.ID, gotHelp)
	}
	if gotPending != "" || gotTimer != nil {
		t.Fatalf("重连接管后应取消去抖：pending=%q timer=%v", gotPending, gotTimer)
	}
	if newHelp.Type != connStateHelp {
		t.Fatalf("重连者应进入 help 角色，Type=%q", newHelp.Type)
	}
	// 去抖被取消：share 不应收到 PEER_DISCONNECTED。
	if accFindErrorCode(t, shareConn, proto.ErrCodePeerDisconnected) {
		t.Fatal("协助端已在窗口内回来，share 不应收到对端离开通知")
	}

	// 窄豁免边界：槽位已被新 help 正常占用（pending 已清），此后第三个来源拿同一码
	// 加入仍属「新加入」，暂停期必须回固定标记；错误码同样回标记。
	thirdConn := &reuseProtocolConn{remoteAddr: "10.76.0.4:1004"}
	third := &ClientConn{ID: "acc-a6-help-third", Conn: thirdConn}
	srv.handleJoin(third, proto.JoinRequest{Code: code})
	thirdResps := accJoinResponses(t, thirdConn)
	if len(thirdResps) != 1 || thirdResps[0].Error != proto.ErrJoinUnavailable {
		t.Fatalf("非 pending 的新加入必须仍被暂停挡住：%+v", thirdResps)
	}
	badConn := &reuseProtocolConn{remoteAddr: "10.76.0.5:1005"}
	bad := &ClientConn{ID: "acc-a6-help-bad", Conn: badConn}
	srv.handleJoin(bad, proto.JoinRequest{Code: "WRONGCODE1"})
	badResps := accJoinResponses(t, badConn)
	if len(badResps) != 1 || badResps[0].Error != proto.ErrJoinUnavailable {
		t.Fatalf("错误码也必须回同一标记：%+v", badResps)
	}
}

// TestAcceptanceA7_DebounceExpiryDisconnectNotifiesShare 对应 A7（叠加暂停）：
// 去抖窗口过完协助端仍未回来，才判定真断开——Help 槽清空且 share 收到
// PEER_DISCONNECTED，不会一直挂起；暂停不影响这条断连通知链路。
func TestAcceptanceA7_DebounceExpiryDisconnectNotifiesShare(t *testing.T) {
	shrinkHelpDebounce(t, 40*time.Millisecond)
	srv := accNewServer(t, nil)

	shareConn := &reuseProtocolConn{remoteAddr: "10.77.0.1:1001"}
	share := &ClientConn{ID: "acc-a7-share", ClientID: "acc-a7-cid", Conn: shareConn}
	const code = "ACCDISCO01" // 10 字符
	sess, err := srv.sessions.CreateSession(code, share, time.Hour, "acc-a7-cid", "10.77.0.1", 100, 1000)
	if err != nil {
		t.Fatal(err)
	}
	helpConn := &reuseProtocolConn{remoteAddr: "10.77.0.2:1002"}
	help := &ClientConn{ID: "acc-a7-help", Conn: helpConn}
	if _, err := srv.sessions.JoinSession(code, help); err != nil {
		t.Fatal(err)
	}
	if err := srv.PauseJoins("升级窗口", time.Hour, 0); err != nil {
		t.Fatal(err)
	}

	if r := srv.sessions.DisconnectClient(help.ID); r == nil {
		t.Fatal("help 断连应返回 DisconnectResult")
	}
	// 窗口内不通知。
	time.Sleep(10 * time.Millisecond)
	if accFindErrorCode(t, shareConn, proto.ErrCodePeerDisconnected) {
		t.Fatal("去抖窗口内不应通知 share 对端离开")
	}

	// 窗口过完：回调在独立 goroutine 里发通知并清槽。
	msgs := waitForMessages(t, shareConn, 1, 2*time.Second)
	found := false
	for _, m := range msgs {
		if m.Type != proto.MsgError {
			continue
		}
		var em proto.ErrorMessage
		if err := proto.DecodePayload(&m, &em); err != nil {
			t.Fatal(err)
		}
		if em.Code == proto.ErrCodePeerDisconnected {
			found = true
		}
	}
	if !found {
		t.Fatal("去抖结束后 share 必须收到 PEER_DISCONNECTED")
	}
	waitHelpCleared(t, srv.sessions, sess)

	// 真断开后暂停仍在：新加入依旧被统一标记挡住（不会因为槽空了就放行）。
	joinConn := &reuseProtocolConn{remoteAddr: "10.77.0.9:6009"}
	joiner := &ClientConn{ID: "acc-a7-joiner", Conn: joinConn}
	srv.handleJoin(joiner, proto.JoinRequest{Code: code})
	resps := accJoinResponses(t, joinConn)
	if len(resps) != 1 || resps[0].Error != proto.ErrJoinUnavailable {
		t.Fatalf("暂停期新加入应回固定标记：%+v", resps)
	}
}

// TestAcceptanceA8_Reuse100CyclesSuccessAndP95 对应 A8：100 次
// 「share 掉线 → 同 ClientID 重连复用原会话原码」在暂停持续期间全部成功（100%），
// 且单次复用判定 ReuseSessionByClientID 的 P95 ≤ 50ms。
func TestAcceptanceA8_Reuse100CyclesSuccessAndP95(t *testing.T) {
	srv := accNewServer(t, nil)
	const cid = "acc-a8-cid"
	const code = "A8REUSE001" // 10 字符

	first := &ClientConn{ID: "acc-a8-share-0", ClientID: cid, Conn: &MockConn{}}
	sess, err := srv.sessions.CreateSession(code, first, time.Hour, cid, "10.78.0.1", 1000, 10000)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.PauseJoins("暂停贯穿 100 次复用", time.Hour, 0); err != nil {
		t.Fatal(err)
	}
	// 首次 share 先掉线，让每一轮都从「share 离线」的同一状态出发。
	if r := srv.sessions.DisconnectClient(first.ID); r == nil {
		t.Fatal("首次 share 断开失败")
	}

	const n = 100
	durations := make([]time.Duration, 0, n)
	var totalReuse time.Duration
	cur := first
	success := 0
	wallStart := time.Now()
	for i := 0; i < n; i++ {
		if i > 0 {
			// 上一代重连的 share 此刻掉线（生产读循环清理走同一个 DisconnectClient）。
			if r := srv.sessions.DisconnectClient(cur.ID); r == nil {
				t.Fatalf("第 %d 轮上一代 share 断开失败", i)
			}
		}
		newShare := &ClientConn{
			ID:       fmt.Sprintf("acc-a8-share-%d", i+1),
			ClientID: cid,
			Conn:     &MockConn{},
		}
		start := time.Now()
		res, ok := srv.sessions.ReuseSessionByClientID(cid, newShare)
		d := time.Since(start)
		durations = append(durations, d)
		totalReuse += d
		if !ok || res == nil || res.SessionID != sess.ID || res.Code != code {
			t.Fatalf("第 %d 次复用失败：ok=%v res=%+v", i+1, ok, res)
		}
		success++
		cur = newShare
	}
	wall := time.Since(wallStart)

	if success != n {
		t.Fatalf("复用成功率 %d/%d，要求 100%%", success, n)
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p50 := sorted[n/2]
	p95 := sorted[n*95/100]
	p99 := sorted[n*99/100]
	maxD := sorted[n-1]
	// 本机高负载下短间隔的单调钟可能把亚微秒级判定记成 0（粒度/抢占），因此同时打印
	// 原始纳秒分位与 100 次累计值；50ms 阈值比任何一次真实判定大 4 个数量级以上，
	// 且长耗时（调度/抢占）一定会被时钟如实记录。权威压测见 BenchmarkAcceptanceReuseDecision。
	t.Logf("复用判定 p50=%v P95=%v (%dns) P99=%v max=%v；100 次判定累计=%v 平均=%v；含断连的整轮墙钟=%v（阈值 P95<=50ms）",
		p50, p95, int64(p95), p99, maxD, totalReuse, totalReuse/n, wall)
	if p95 > 50*time.Millisecond {
		t.Fatalf("单次复用判定 P95=%v 超过 50ms 预算", p95)
	}
	if !srv.JoinsPaused() {
		t.Fatal("100 次复用期间暂停应一直生效")
	}
}

// BenchmarkAcceptanceReuseDecision 压测单次 ClientID 复用判定（题面 toolchainProbe
// 的 -bench 'Reuse' 目标）。每轮把会话重置为 share 离线状态后计时
// ReuseSessionByClientID；用 -benchtime=200x -count=3 重复运行。
func BenchmarkAcceptanceReuseDecision(b *testing.B) {
	srv, err := NewServer(&Config{CodeTTL: time.Hour, CodeLength: 10})
	if err != nil {
		b.Fatal(err)
	}
	sm := srv.sessions
	const cid = "acc-bench-reuse-cid"
	const code = "BENCHREUSE1" // 10 字符
	first := &ClientConn{ID: "bench-share-0", ClientID: cid, Conn: &MockConn{}}
	sess, err := sm.CreateSession(code, first, time.Hour, cid, "10.79.0.1", 1000, 10000)
	if err != nil {
		b.Fatal(err)
	}
	sm.DisconnectClient(first.ID)
	cur := first

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		if i > 0 {
			sm.DisconnectClient(cur.ID)
		}
		newShare := &ClientConn{
			ID:       fmt.Sprintf("bench-share-%d", i),
			ClientID: cid,
			Conn:     &MockConn{},
		}
		b.StartTimer()
		res, ok := sm.ReuseSessionByClientID(cid, newShare)
		b.StopTimer()
		if !ok || res == nil || res.SessionID != sess.ID || res.Code != code {
			b.Fatalf("第 %d 次复用失败 ok=%v", i, ok)
		}
		cur = newShare
	}
}
