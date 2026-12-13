package orderwatch

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ovh-buy/server/internal/db"
	"github.com/ovh-buy/server/internal/notify"
	"github.com/ovh-buy/server/internal/types"
)

// 1. 基线阶段若部分旧订单暂时查询失败，绝不能提前把账户标为已完成基线（否则恢复后旧单会被误推为新单），且心跳应拿到明确错误。
func TestOrderWatchPartialSeedFailureRetriesSilentlyWithoutFalseNewOrder(t *testing.T) {
	clock(t, base())
	mock := &mockOrderState{
		orderIDs:    []string{"100", "200"},
		followUpErr: map[string]int{},
		orders: map[string]mockOrder{
			"100": unpaidOrder("2026-11-28T10:00:00+00:00", "2026-11-28T13:00:00+00:00"),
			// 200 故意先缺失，模拟首次建基线时 404/5xx 查询失败
		},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)

	errMsg := runOnceChecked(context.Background(), state)
	if errMsg == "" {
		t.Fatal("partial seed failure must report an error to heartbeat instead of false success")
	}
	seeded, err := state.DB.IsOrderWatchAccountSeeded(tuningAcc.ID)
	if err != nil || seeded {
		t.Fatalf("account must NOT be marked seeded when an order failed during baseline: seeded=%v err=%v", seeded, err)
	}

	// 下一轮 200 恢复正常：应静默补齐基线并标记 seeded=true，全程 0 推送
	mock.mu.Lock()
	mock.orders["200"] = unpaidOrder("2026-11-28T10:05:00+00:00", "2026-11-28T13:00:00+00:00")
	mock.mu.Unlock()

	if errMsg = runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("expected clean seed completion on recovery, got %q", errMsg)
	}
	seeded, err = state.DB.IsOrderWatchAccountSeeded(tuningAcc.ID)
	if err != nil || !seeded {
		t.Fatalf("expected seeded=true after all baseline orders succeeded: seeded=%v err=%v", seeded, err)
	}
	if got := takeMessages(msgs, mu); len(got) != 0 {
		t.Fatalf("recovered old baseline order must NOT be pushed as a new order, got %v", got)
	}
}

// 2. 全部通知通道投递失败（sent == 0）时：无论存量单状态变更、还是首次发现的新单随后被 25+ 笔更新订单挤出 /me/order 列表窗口，
// 待投递通知均已持久化在 pending_notice 中，通道恢复后必须完整补发并清空 pending_notice。
func TestOrderWatchDeliveryFailureSurvivesWindowEvictionAndReportsError(t *testing.T) {
	now := base()
	clock(t, now)
	mock := &mockOrderState{
		orderIDs:    []string{"200"},
		followUpErr: map[string]int{},
		orders: map[string]mockOrder{
			"200": unpaidOrder("2026-11-28T11:50:00+00:00", "2026-11-28T13:00:00+00:00"),
		},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)
	goodWebhook := state.Config.Get().NotifyWebhookURL

	// 建基线
	if errMsg := runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatal(errMsg)
	}

	// 把 Webhook 改成返回 500 的故障端点；同时：
	//   - 存量单 200 状态变为 delivering；
	//   - 出现一笔已过 newOrderGrace 的新单 201（不在抢购历史中）
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer badSrv.Close()
	cfg := state.Config.Get()
	cfg.NotifyWebhookURL = badSrv.URL
	_ = state.Config.Set(cfg)

	now = now.Add(listInterval + time.Minute)
	clock(t, now)
	mock.mu.Lock()
	o := mock.orders["200"]
	o.status = "delivering"
	mock.orders["200"] = o
	mock.orderIDs = []string{"200", "201"}
	mock.orders["201"] = mockOrder{
		date:           "2026-11-28T11:40:00+00:00",
		expirationDate: "2026-11-28T15:00:00+00:00",
		status:         "delivered",
	}
	mock.mu.Unlock()

	errMsg := runOnceChecked(context.Background(), state)
	if errMsg == "" {
		t.Fatal("zero-channel delivery must return non-empty error for heartbeat")
	}
	snaps, _ := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if snaps["200"].PendingNotice == "" || snaps["201"].PendingNotice == "" {
		t.Fatalf("both updated order 200 and new terminal order 201 must persist PendingNotice on failed push, got 200=%q 201=%q",
			snaps["200"].PendingNotice, snaps["201"].PendingNotice)
	}

	// 极端场景：在通知恢复前又涌入 26 笔仍在 grace 窗口内的新订单（500..525），把 201 彻底挤出 /me/order 前 25 条列表窗口！
	now = now.Add(listInterval + time.Minute)
	clock(t, now)
	floodIDs := make([]string, 0, 26)
	mock.mu.Lock()
	for i := 500; i < 526; i++ {
		id := fmt.Sprint(i)
		floodIDs = append(floodIDs, id)
		mock.orders[id] = unpaidOrder(now.UTC().Format("2006-01-02T15:04:05+00:00"), "2026-11-29T00:00:00+00:00")
	}
	mock.orderIDs = floodIDs // 200 与 201 均已不在前 25 返回窗口中
	mock.mu.Unlock()

	// 恢复 Webhook：下一轮必须仍能把 200（开始交付）和被挤出列表窗口且已终态的 201（发现新订单）全部补发出来，随后清空 PendingNotice
	cfg.NotifyWebhookURL = goodWebhook
	_ = state.Config.Set(cfg)
	if errMsg = runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("expected clean delivery after webhook recovery, got %q", errMsg)
	}
	got := takeMessages(msgs, mu)
	if len(got) != 1 || !strings.Contains(got[0], "订单号: 200") || !strings.Contains(got[0], "开始交付") ||
		!strings.Contains(got[0], "订单号: 201") || !strings.Contains(got[0], "已下单（已交付）") {
		t.Fatalf("expected merged retry push containing both 200 and window-evicted new order 201, got %v", got)
	}
	snaps, _ = state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if snaps["200"].PendingNotice != "" || snaps["201"].PendingNotice != "" {
		t.Fatalf("PendingNotice must be cleared after successful push, got 200=%q 201=%q",
			snaps["200"].PendingNotice, snaps["201"].PendingNotice)
	}
	// 再跑一轮确保终态的 201 不会重复推送
	if errMsg = runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("unexpected error on subsequent poll: %q", errMsg)
	}
	if got = takeMessages(msgs, mu); len(got) != 0 {
		t.Fatalf("expected 0 duplicate pushes after PendingNotice cleared, got %v", got)
	}

	// 全部活跃候选订单状态查询均失败时，runOnceChecked 也必须如实上报错误
	mock.mu.Lock()
	mock.orders = map[string]mockOrder{}
	mock.mu.Unlock()
	if errMsg = runOnceChecked(context.Background(), state); errMsg == "" {
		t.Fatal("expected non-empty error when all candidate order status queries fail")
	}
}

// 3. 删除账户、同 ID 更换 AppKey 或仅更换同应用下的 ConsumerKey：
// 在新监听尚未跑起之前的窗口期内，持旧指纹的在途协程任何写入都必须在同一事务内对照 ovh_accounts 实时拦截！
func TestOrderWatchRejectsStaleWritesOnConsumerKeyRotationAndPreSeedWindow(t *testing.T) {
	clock(t, base())
	mock := &mockOrderState{
		orderIDs:    []string{"200"},
		followUpErr: map[string]int{},
		orders: map[string]mockOrder{
			"200": {
				date: "2026-11-28T11:50:00+00:00", expirationDate: "2026-11-28T13:00:00+00:00",
				url: "https://www.ovh.com/order?orderPassword=SECRET", status: "notPaid",
			},
		},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)
	RunOnce(context.Background(), state)
	oldAcc := tuningAcc
	oldFP := db.OrderWatchAccountFingerprint(oldAcc)

	// 场景 A：仅更换同一 AppKey 下的 ConsumerKey（绑定到了另一个 OVH 客户账号）
	oldCli, err := state.OVH.ClientForAccount(tuningAcc)
	if err != nil {
		t.Fatal(err)
	}
	mockHTTP := oldCli.Client
	rotated := tuningAcc
	rotated.ConsumerKey = "ck-rotated-other-customer"
	if db.OrderWatchAccountFingerprint(rotated) == oldFP {
		t.Fatal("account fingerprint must include ConsumerKey")
	}
	if err := state.DB.UpsertAccount(rotated); err != nil {
		t.Fatal(err)
	}
	state.AccountsMu.Lock()
	state.Accounts = []types.OVHAccount{rotated}
	state.AccountsMu.Unlock()
	state.OVH.Invalidate(rotated.ID)
	newCli, err := state.OVH.ClientForAccount(rotated)
	if err != nil {
		t.Fatal(err)
	}
	newCli.Client = mockHTTP

	// 关键竞态窗口：此时新 watcher 尚未调用 EnsureOrderWatchAccountFresh(rotated)！
	// 持旧快照/旧指纹的在途协程若此时抢先调用 EnsureOrderWatchAccountFresh / Upsert / MarkSeeded，必须立即被 ovh_accounts 实时校验拒绝！
	if _, _, err := state.DB.EnsureOrderWatchAccountFresh(oldAcc); !errors.Is(err, db.ErrOrderWatchAccountStale) {
		t.Fatalf("expected ErrOrderWatchAccountStale for stale acc before new watcher runs, got %v", err)
	}
	if err := state.DB.UpsertOrderWatchSnapshotWithFP(oldFP, db.OrderWatchSnapshot{
		AccountID: rotated.ID, OrderID: "200", OrderURL: "https://stale-before-reset", UpdatedAt: types.NowISO(),
	}); !errors.Is(err, db.ErrOrderWatchAccountStale) {
		t.Fatalf("expected ErrOrderWatchAccountStale for oldFP upsert before new watcher runs, got %v", err)
	}
	if err := state.DB.MarkOrderWatchAccountSeededWithFP(rotated.ID, oldFP, types.NowISO()); !errors.Is(err, db.ErrOrderWatchAccountStale) {
		t.Fatalf("expected ErrOrderWatchAccountStale for oldFP MarkSeeded before new watcher runs, got %v", err)
	}

	// 新凭据下的 watcher 正常运行：必须清空旧账号的 200 快照，并为新账号的旧单 888 静默建基线（0 误报推送）
	mock.mu.Lock()
	mock.orderIDs = []string{"888"}
	mock.orders["888"] = unpaidOrder("2026-11-28T09:00:00+00:00", "2026-11-28T13:00:00+00:00")
	mock.mu.Unlock()

	RunOnce(context.Background(), state)
	if got := takeMessages(msgs, mu); len(got) != 0 {
		t.Fatalf("ConsumerKey rotation on same account ID must silently re-seed without false new-order push, got %v", got)
	}
	snaps, _ := state.DB.ListOrderWatchSnapshots(rotated.ID)
	if _, hasOld := snaps["200"]; hasOld || snaps["888"].OrderID != "888" {
		t.Fatalf("expected old account snapshot 200 wiped and 888 seeded, got %+v", snaps)
	}

	// 场景 B：删除账户后，在途协程调用 Upsert / MarkSeeded 必须返回 ErrOrderWatchAccountStale 且库内保持 0 行
	if err := state.DB.DeleteAccount(rotated.ID); err != nil {
		t.Fatal(err)
	}
	newFP := db.OrderWatchAccountFingerprint(rotated)
	if err := state.DB.UpsertOrderWatchSnapshotWithFP(newFP, db.OrderWatchSnapshot{
		AccountID: rotated.ID, OrderID: "888", OrderURL: "https://leak-after-delete", UpdatedAt: types.NowISO(),
	}); !errors.Is(err, db.ErrOrderWatchAccountStale) {
		t.Fatalf("expected ErrOrderWatchAccountStale after account delete, got %v", err)
	}
	if err := state.DB.MarkOrderWatchAccountSeededWithFP(rotated.ID, newFP, types.NowISO()); !errors.Is(err, db.ErrOrderWatchAccountStale) {
		t.Fatalf("expected ErrOrderWatchAccountStale on MarkSeeded after account delete, got %v", err)
	}
	afterSnaps, _ := state.DB.ListOrderWatchSnapshots(rotated.ID)
	afterSeeded, _ := state.DB.IsOrderWatchAccountSeeded(rotated.ID)
	if len(afterSnaps) != 0 || afterSeeded {
		t.Fatalf("deleted account must have 0 orphan rows: snaps=%d seeded=%v", len(afterSnaps), afterSeeded)
	}
}

// 4. 首次建基线时某笔订单的 /followUp 暂时返回 503：下一轮 /followUp 恢复返回存量历史步骤/事件（且 status 未变）时，
// 必须静默补齐时间线基线（0 误报推送）；再下一轮真正出现新进展时照常推送。
func TestOrderWatchInitialFollowUp503RecoverySeedsSilently(t *testing.T) {
	now := base()
	clock(t, now)
	mock := &mockOrderState{
		orderIDs:    []string{"300"},
		followUpErr: map[string]int{"300": 503},
		orders: map[string]mockOrder{
			"300": {
				date:           "2026-11-28T11:00:00+00:00",
				expirationDate: "2026-11-28T15:00:00+00:00",
				status:         "checking",
				followUp: []FollowUpStep{
					{
						Step:   "VALIDATING",
						Status: "DOING",
						History: []FollowUpEvent{
							{Date: "2026-11-28T11:01:00+00:00", Label: "PAYMENT_INITIATED", Description: "Payment initiated"},
						},
					},
				},
			},
		},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)

	// 第 1 轮：建基线时 300 的 /followUp 返回 503，快照应记录 FollowUpSeeded=false
	if errMsg := runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("seed with followUp 503 should still complete status baseline: %q", errMsg)
	}
	snaps, _ := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if snaps["300"].FollowUpSeeded {
		t.Fatal("expected FollowUpSeeded=false when /followUp returned 503 during baseline")
	}

	// 第 2 轮：/followUp 恢复 200，status 仍是 checking -> 必须静默补齐 VALIDATING/PAYMENT_INITIATED 时间线（0 误报）
	mock.mu.Lock()
	delete(mock.followUpErr, "300")
	mock.mu.Unlock()
	if errMsg := runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("unexpected error on followUp recovery: %q", errMsg)
	}
	if got := takeMessages(msgs, mu); len(got) != 0 {
		t.Fatalf("first followUp recovery after initial 503 must silently seed without false push, got %v", got)
	}
	snaps, _ = state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if !snaps["300"].FollowUpSeeded || snaps["300"].Steps["VALIDATING"] != "DOING" {
		t.Fatalf("expected FollowUpSeeded=true with VALIDATING=DOING persisted, got %+v", snaps["300"])
	}

	// 第 3 轮：真正新增 PAYMENT_RECEIVED 事件 -> 必须正常推送该新增动态
	mock.mu.Lock()
	o300 := mock.orders["300"]
	o300.followUp = []FollowUpStep{
		{
			Step:   "VALIDATING",
			Status: "DONE",
			History: []FollowUpEvent{
				{Date: "2026-11-28T11:01:00+00:00", Label: "PAYMENT_INITIATED", Description: "Payment initiated"},
				{Date: "2026-11-28T12:05:00+00:00", Label: "PAYMENT_RECEIVED", Description: "Payment received"},
			},
		},
	}
	mock.orders["300"] = o300
	mock.mu.Unlock()

	RunOnce(context.Background(), state)
	got := takeMessages(msgs, mu)
	if len(got) != 1 || !strings.Contains(got[0], "已收到付款") || strings.Contains(got[0], "付款处理中") {
		t.Fatalf("expected push with ONLY new PAYMENT_RECEIVED event, got %v", got)
	}
}

// 5. UTC+8 时区下本地无偏移 PurchaseTime 的 paycheck 窗口不产生 8 小时误吞，且跨协程乱序慢响应按观察代次拦截。
func TestOrderWatchLocalTimezonePaycheckWindowAndReadSeqOrdering(t *testing.T) {
	origLocal := time.Local
	cst := time.FixedZone("CST", 8*3600)
	time.Local = cst
	t.Cleanup(func() { time.Local = origLocal })

	// 模拟本地时间 20:10:00 CST（= 12:10:00 UTC），抢购下单在 10 分钟前 20:00:00（已超出 6 分钟 paycheckWindow）
	nowLocal := time.Date(2026, 11, 28, 20, 10, 0, 0, cst)
	clock(t, nowLocal)

	mock := &mockOrderState{
		orderIDs:    []string{"400"},
		followUpErr: map[string]int{},
		orders: map[string]mockOrder{
			"400": unpaidOrder("2026-11-28T12:00:00+00:00", "2026-11-28T15:00:00+00:00"),
		},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)
	state.Queue = []types.QueueItem{{ID: "t-cst", AccountID: tuningAcc.ID, Status: "completed", AutoPay: true}}
	state.History = []types.PurchaseHistoryEntry{{
		ID: "h-cst", TaskID: "t-cst", AccountID: tuningAcc.ID, Status: "success",
		OrderID: "400", PurchaseTime: "2026-11-28T20:00:00",
	}}

	RunOnce(context.Background(), state) // 基线
	takeMessages(msgs, mu)

	// 先分配一个较早的观察代次模拟另一个慢轮询请求
	staleSeq := state.NextOrderStatusReadSeq()

	mock.mu.Lock()
	o := mock.orders["400"]
	o.status = "documentsRequested"
	mock.orders["400"] = o
	mock.mu.Unlock()

	RunOnce(context.Background(), state)
	got := takeMessages(msgs, mu)
	if len(got) != 1 || !strings.Contains(got[0], "需补交资料") {
		t.Fatalf("10m-old auto-pay order in UTC+8 must NOT be suppressed by paycheckWindow, got %v", got)
	}
	if state.History[0].OrderStatus != "documentsRequested" {
		t.Fatalf("expected History OrderStatus=documentsRequested, got %q", state.History[0].OrderStatus)
	}

	// 迟到的慢响应（staleSeq < 已生效序号）即使携带非终态 delivering 或 notPaid，也绝不能覆盖较新的 documentsRequested
	syncHistoryStatus(state, tuningAcc, "400", "delivering", staleSeq)
	if state.History[0].OrderStatus != "documentsRequested" {
		t.Fatalf("stale readSeq must not overwrite documentsRequested with delivering, got %q", state.History[0].OrderStatus)
	}
	// 而更新的真实观察代次（用户补完资料后恢复 delivering）则必须正常放行推进！
	freshSeq := state.NextOrderStatusReadSeq()
	syncHistoryStatus(state, tuningAcc, "400", "delivering", freshSeq)
	if state.History[0].OrderStatus != "delivering" {
		t.Fatalf("newer readSeq must allow legitimate transition documentsRequested -> delivering, got %q", state.History[0].OrderStatus)
	}

	// 终态保护：历史已被更新为终态 delivered 后，任何非终态绝不能倒退
	syncHistoryStatus(state, tuningAcc, "400", "delivered", state.NextOrderStatusReadSeq())
	syncHistoryStatus(state, tuningAcc, "400", "notPaid", state.NextOrderStatusReadSeq())
	if state.History[0].OrderStatus != "delivered" {
		t.Fatalf("terminal guard failed: delivered was regressed to %q", state.History[0].OrderStatus)
	}
}

// 6. 存量快照缺到期日与 URL、状态未变时，补齐的元数据必须落盘避免后续每轮重复拉取；阻塞通知通道在 ctx 取消时必须立即退出。
func TestOrderWatchMetadataBackfillPersistsAndBroadcastHonorsCancel(t *testing.T) {
	clock(t, base())
	mock := &mockOrderState{
		orderIDs:    []string{"200"},
		followUpErr: map[string]int{},
		orders: map[string]mockOrder{
			"200": {
				date:           "2026-11-28T11:50:00+00:00",
				expirationDate: "2026-11-28T13:00:00+00:00",
				url:            "https://www.ovh.com/cgi-bin/order/displayOrder.cgi?orderId=200",
				priceText:      "€19.99",
				status:         "notPaid",
				details:        map[string]string{"1": `{"description":"KS-LE-2 | RBX","detailType":"DURATION","cancelled":false}`},
			},
		},
	}
	state, _, _ := newTestState(t, tuningAcc, mock)
	fp := db.OrderWatchAccountFingerprint(tuningAcc)
	if err := state.DB.MarkOrderWatchAccountSeededWithFP(tuningAcc.ID, fp, types.NowISO()); err != nil {
		t.Fatal(err)
	}
	// 预置一条缺失 ExpirationDate / OrderURL / Summary 的快照，且状态已经是 notPaid（无状态变化）
	if err := state.DB.UpsertOrderWatchSnapshotWithFP(fp, db.OrderWatchSnapshot{
		AccountID: tuningAcc.ID, OrderID: "200", Status: "notPaid", FollowUpSeeded: true, UpdatedAt: types.NowISO(),
	}); err != nil {
		t.Fatal(err)
	}

	RunOnce(context.Background(), state)
	snaps, err := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if err != nil {
		t.Fatal(err)
	}
	s200 := snaps["200"]
	if s200.ExpirationDate == "" || s200.OrderURL == "" || s200.Summary == "" {
		t.Fatalf("backfilled metadata must be persisted even when status did not change, got %+v", s200)
	}

	// 下一轮不应再重复拉取 /me/order/200 元数据或 /details
	mock.mu.Lock()
	mock.calls = nil
	mock.mu.Unlock()
	RunOnce(context.Background(), state)
	mock.mu.Lock()
	for _, c := range mock.calls {
		if strings.HasSuffix(c, "/me/order/200") || strings.Contains(c, "/details") {
			t.Fatalf("persisted metadata should prevent redundant meta/details calls, saw %s", c)
		}
	}
	mock.mu.Unlock()

	// 验证在途阻塞通知发送在 ctx 取消时立即返回（不等 10s 超时）
	entered := make(chan struct{})
	release := make(chan struct{})
	blockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
	}))
	defer func() {
		close(release)
		blockSrv.Close()
	}()
	cfg := state.Config.Get()
	cfg.NotifyWebhookURL = blockSrv.URL
	_ = state.Config.Set(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- notify.BroadcastWithContext(ctx, state, "blocking test", nil)
	}()
	<-entered
	startCancel := time.Now()
	cancel()
	select {
	case sent := <-done:
		if sent != 0 || time.Since(startCancel) > 500*time.Millisecond {
			t.Fatalf("expected prompt cancellation with sent=0, got sent=%d elapsed=%v", sent, time.Since(startCancel))
		}
	case <-time.After(time.Second):
		t.Fatal("BroadcastWithContext did not abort promptly on ctx cancel")
	}
}

//  7. 三审待发通知四项闭环回归：
//     A) 25+ 笔待发通知合并发生批次截断时，只清除当轮正文实际覆盖的订单 ID，其余订单留待下一轮继续补发直至全部送达；
//     B) 已落库的 pending_notice 在 1 分钟后跨过 30 天年龄线时仍能完整补发并清空，不受 30 天轮询年龄线阻断；
//     C) 已建基线账户在 /me/order 返回 503 时，仍照常补发库内已有 pending_notice（同时如实向心跳上报列表错误）；
//     D) 新单首次落库及终态/重启补发均严格受 maxPendingNoticeRunes (2500) 限制，且裁剪后完整保留订单号与状态。
func TestOrderWatchPendingNoticeTruncationAgeListOutageAndRuneBound(t *testing.T) {
	now := base()
	setClock := clock(t, now)
	mock := &mockOrderState{
		orderIDs:    []string{},
		followUpErr: map[string]int{},
		orders:      map[string]mockOrder{},
	}
	state, msgs, mu := newTestState(t, tuningAcc, mock)
	goodWebhook := state.Config.Get().NotifyWebhookURL

	// 先完成空基线
	if errMsg := runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatal(errMsg)
	}

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer badSrv.Close()
	setWebhook := func(url string) {
		cfg := state.Config.Get()
		cfg.NotifyWebhookURL = url
		if err := state.Config.Set(cfg); err != nil {
			t.Fatal(err)
		}
	}

	// --- 子用例 D：超长新单首次发现遇通道失败，落库 pending_notice 必须 <= 2500 rune 且保留订单号与状态 ---
	setWebhook(badSrv.URL)
	var hugeEvents []FollowUpEvent
	for i := 0; i < 45; i++ {
		hugeEvents = append(hugeEvents, FollowUpEvent{
			Date:        "2026-11-28T11:10:00+00:00",
			Label:       fmt.Sprintf("STEP_EVENT_%02d", i),
			Description: fmt.Sprintf("第 %02d 条详细交付日志：%s", i, strings.Repeat("超长硬件装配与网络校验描述", 6)),
		})
	}
	mock.mu.Lock()
	mock.orderIDs = []string{"703"}
	mock.orders["703"] = mockOrder{
		date:           "2026-11-28T11:00:00+00:00",
		expirationDate: "2026-11-28T15:00:00+00:00",
		url:            "https://www.ovh.com/cgi-bin/order/displayOrder.cgi?orderId=703&orderPassword=PW",
		priceText:      "€99.99",
		status:         "delivered",
		details:        map[string]string{"1": fmt.Sprintf(`{"description":%q,"detailType":"DURATION","cancelled":false}`, "HGR-HCI-1 | "+strings.Repeat("超长选配说明", 60))},
		followUp:       []FollowUpStep{{Step: "DELIVERING", Status: "DONE", History: hugeEvents}},
	}
	mock.mu.Unlock()

	if errMsg := runOnceChecked(context.Background(), state); errMsg == "" {
		t.Fatal("expected delivery failure when webhook is down")
	}
	snaps, err := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if err != nil {
		t.Fatal(err)
	}
	pn703 := snaps["703"].PendingNotice
	if pn703 == "" || len([]rune(pn703)) > maxPendingNoticeRunes {
		t.Fatalf("new order first-write PendingNotice must be non-empty and <= %d runes, got %d", maxPendingNoticeRunes, len([]rune(pn703)))
	}
	if !strings.Contains(pn703, "订单号: 703") || !strings.Contains(pn703, "状态: 已交付") {
		t.Fatalf("clamped PendingNotice must preserve order ID and status, got %q", pn703)
	}

	// 同时模拟升级前遗留的一条超过 2500 rune 的终态待发记录 704，验证补发出口同样不超限
	fp := db.OrderWatchAccountFingerprint(tuningAcc)
	legacyLong := "🆕 OVH 订单更新：已下单（已交付）\n\n订单号: 704\n状态: 已交付\n进展:\n• " + strings.Repeat("遗留超长文本", 600)
	if err := state.DB.UpsertOrderWatchSnapshotWithFP(fp, db.OrderWatchSnapshot{
		AccountID: tuningAcc.ID, OrderID: "704", OrderDate: "2026-11-28T11:00:00+00:00",
		Status: "delivered", Terminal: true, FollowUpSeeded: true, PendingNotice: legacyLong, UpdatedAt: types.NowISO(),
	}); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.orderIDs = nil
	mock.mu.Unlock()
	setWebhook(goodWebhook)
	// 先单测单笔补发长度：暂时清空 703 以单独验证 704 单笔补发长度 <= 2500，再测 703
	if err := state.DB.ClearOrderWatchPendingNoticesWithFP(tuningAcc.ID, fp, []string{"703"}); err != nil {
		t.Fatal(err)
	}
	if errMsg := runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("expected clean redelivery for 704, got %q", errMsg)
	}
	got := takeMessages(msgs, mu)
	if len(got) != 1 || len([]rune(got[0])) > maxPendingNoticeRunes || !strings.Contains(got[0], "订单号: 704") || !strings.Contains(got[0], "状态: 已交付") {
		t.Fatalf("redelivered legacy notice must be clamped <= %d and keep orderId/status, got len=%d", maxPendingNoticeRunes, len([]rune(got[0])))
	}

	// --- 子用例 B & C：跨过 30 天年龄线 + /me/order 返回 503 时，已落库 pending_notice 仍必须照常送达 ---
	// 订单 701 下单于 29 天 23 小时 59 分 30 秒前（距 30 天线仅差 30 秒）
	justUnder30d := now.Add(-(time.Duration(orderWindowDays)*24*time.Hour - 30*time.Second))
	if err := state.DB.UpsertOrderWatchSnapshotWithFP(fp, db.OrderWatchSnapshot{
		AccountID: tuningAcc.ID, OrderID: "701",
		OrderDate: justUnder30d.UTC().Format("2006-01-02T15:04:05+00:00"),
		Status:    "notPaid", FollowUpSeeded: true, UpdatedAt: types.NowISO(),
	}); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.orders["701"] = mockOrder{
		date:   justUnder30d.UTC().Format("2006-01-02T15:04:05+00:00"),
		status: "delivering",
	}
	mock.mu.Unlock()

	// T0：通道故障，701 变更为 delivering 的通知首次发送失败并落库
	setWebhook(badSrv.URL)
	if errMsg := runOnceChecked(context.Background(), state); errMsg == "" {
		t.Fatal("expected error on initial failed send for 701")
	}

	// T0 + 1 分钟：701 已跨过 30 天年龄线，且 /me/order 同时返回 503！通道已恢复 -> 701 的积压通知仍必须成功补发并清除标记
	now = now.Add(time.Minute)
	setClock(now)
	setWebhook(goodWebhook)
	mock.mu.Lock()
	mock.listErr = 503
	delete(mock.orders, "701") // 即使超龄订单不再查 OVH（或 OVH 不可查），也不得影响已落库通知补发
	mock.mu.Unlock()

	errMsg := runOnceChecked(context.Background(), state)
	if errMsg == "" || !strings.Contains(errMsg, "订单列表失败") {
		t.Fatalf("expected /me/order 503 reported to heartbeat, got %q", errMsg)
	}
	got = takeMessages(msgs, mu)
	if len(got) != 1 || !strings.Contains(got[0], "订单号: 701") || !strings.Contains(got[0], "开始交付") {
		t.Fatalf("pending notice crossing 30d cutoff during /me/order 503 MUST still deliver, got %v", got)
	}
	snaps, _ = state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	if snaps["701"].PendingNotice != "" {
		t.Fatalf("701 PendingNotice should be cleared after delivery, got %q", snaps["701"].PendingNotice)
	}
	mock.mu.Lock()
	mock.listErr = 0
	mock.mu.Unlock()

	// --- 子用例 A：45 笔终态待发通知合并触发 maxMergedChars (3500) 批次截断时，仅清除已覆盖订单，剩余订单在下一轮完整补发 ---
	const batchTotal = 45
	allBatchIDs := make([]string, 0, batchTotal)
	for i := 0; i < batchTotal; i++ {
		oid := fmt.Sprintf("90%02d", i+1)
		allBatchIDs = append(allBatchIDs, oid)
		notice := fmt.Sprintf(
			"✅ OVH 订单已交付\n\n订单号: %s\n账户: 主号EU\n商品: SYS-GAME-2-64G-ECC-2x1920NVME-SOFTRAID-PUBLIC500M-VRACK1G-GRA-%02d | GRA\n状态: 交付中 → 已交付",
			oid, i+1,
		)
		if err := state.DB.UpsertOrderWatchSnapshotWithFP(fp, db.OrderWatchSnapshot{
			AccountID: tuningAcc.ID, OrderID: oid, OrderDate: now.UTC().Format("2006-01-02T15:04:05+00:00"),
			Status: "delivered", Terminal: true, FollowUpSeeded: true, PendingNotice: notice, UpdatedAt: types.NowISO(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 第 1 轮：合并后发生截断，只能塞下部分订单 -> 未出现在第 1 条消息里的订单绝对不能被清除 pending_notice！
	if errMsg = runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("batch round 1 failed: %q", errMsg)
	}
	round1Msgs := takeMessages(msgs, mu)
	if len(round1Msgs) != 1 {
		t.Fatalf("expected 1 merged message in round 1, got %d", len(round1Msgs))
	}
	snapsAfterR1, _ := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	seenInR1 := 0
	remInDB := 0
	for _, oid := range allBatchIDs {
		inText := strings.Contains(round1Msgs[0], "订单号: "+oid)
		stillPending := snapsAfterR1[oid].PendingNotice != ""
		if inText {
			seenInR1++
			if stillPending {
				t.Fatalf("order %s was covered in round 1 message but PendingNotice was not cleared", oid)
			}
		} else {
			remInDB++
			if !stillPending {
				t.Fatalf("order %s was TRUNCATED from round 1 message yet its PendingNotice was prematurely cleared!", oid)
			}
		}
	}
	if seenInR1 == 0 || remInDB == 0 {
		t.Fatalf("expected partial truncation in round 1 (0 < seen < %d), got seen=%d rem=%d", batchTotal, seenInR1, remInDB)
	}

	// 第 2 轮：自动把剩余未发送的 remInDB 笔订单全部补发完毕并清空！
	if errMsg = runOnceChecked(context.Background(), state); errMsg != "" {
		t.Fatalf("batch round 2 failed: %q", errMsg)
	}
	round2Msgs := takeMessages(msgs, mu)
	if len(round2Msgs) != 1 {
		t.Fatalf("expected 1 merged message in round 2 for remaining orders, got %d", len(round2Msgs))
	}
	snapsAfterR2, _ := state.DB.ListOrderWatchSnapshots(tuningAcc.ID)
	totalDelivered := 0
	for _, oid := range allBatchIDs {
		if strings.Contains(round1Msgs[0], "订单号: "+oid) || strings.Contains(round2Msgs[0], "订单号: "+oid) {
			totalDelivered++
		}
		if snapsAfterR2[oid].PendingNotice != "" {
			t.Fatalf("expected all %d orders cleared after round 2, %s still pending", batchTotal, oid)
		}
	}
	if totalDelivered != batchTotal {
		t.Fatalf("expected all %d order IDs actually delivered across 2 rounds, got %d", batchTotal, totalDelivered)
	}
}
