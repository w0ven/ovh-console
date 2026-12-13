package orderwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	ovhsdk "github.com/ovh/go-ovh/ovh"

	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/db"
	"github.com/ovh-buy/server/internal/notify"
	"github.com/ovh-buy/server/internal/ovh"
	"github.com/ovh-buy/server/internal/types"
)

const (
	LoopHeartbeatName     = "order_watch"
	maxPendingNoticeRunes = 2500
)

var (
	pollInterval        = 60 * time.Second
	startupDelay        = 20 * time.Second
	orderWindowDays     = 30
	maxOrdersPerAccount = 25
	requestTimeout      = 15 * time.Second
	nowFunc             = time.Now

	// 节流:订单列表和「待付款/状态未知」这类安静的订单不必每分钟查,
	// 每个账户的请求与抢购共用 OVH 限流额度,补货时结账最怕 429。
	// 已付款、交付中、需补资料等在变化中的订单仍按 pollInterval 查。
	listInterval      = 5 * time.Minute
	quietPollInterval = 5 * time.Minute
	// newOrderGrace 刚出现、还不在抢购历史里的新订单先等一等:抢购结账返回到写历史之间、
	// 结果不明的自动核对(约 5 分钟)期间,订单已在 OVH 但本地还没记,这时报「新订单」会和抢购通知重复。
	newOrderGrace = 6 * time.Minute
	// paycheckWindow 抢购开了自动付款时,paycheck 会在结账后约 3 分钟内报告取消/需补资料/未付上;
	// 这段时间里同样的状态变化不再重复推送。
	paycheckWindow = 6 * time.Minute
	// maxMergedChars 合并消息的上限(Telegram 单条 4096 字),超出时改成每单一行的摘要。
	maxMergedChars = 3500
)

// PollIntervalSec 返回订单监听循环的心跳周期秒数。
func PollIntervalSec() int {
	sec := int(pollInterval / time.Second)
	if sec <= 0 {
		return 60
	}
	return sec
}

// throttle 记录每个账户上次拉列表、每笔订单上次查询的时间(只在内存;重启后从头计)。
var throttle = struct {
	sync.Mutex
	listed map[string]time.Time
	polled map[string]time.Time
}{listed: map[string]time.Time{}, polled: map[string]time.Time{}}

func due(m map[string]time.Time, key string, every time.Duration, now time.Time) bool {
	throttle.Lock()
	defer throttle.Unlock()
	last, ok := m[key]
	return !ok || every <= 0 || now.Sub(last) >= every
}

func markPolled(m map[string]time.Time, key string, now time.Time) {
	throttle.Lock()
	m[key] = now
	throttle.Unlock()
}

func clearPolled(m map[string]time.Time, key string) {
	throttle.Lock()
	delete(m, key)
	throttle.Unlock()
}

// pruneThrottle 清理已删除账户及早已过节流窗口的旧订单记录，避免长期运行后内存无界增长。
func pruneThrottle(accounts []types.OVHAccount, now time.Time) {
	validAcc := make(map[string]struct{}, len(accounts))
	for _, a := range accounts {
		validAcc[a.ID] = struct{}{}
	}
	maxAge := time.Hour
	if twoQuiet := 2 * quietPollInterval; twoQuiet > maxAge {
		maxAge = twoQuiet
	}
	throttle.Lock()
	for accID := range throttle.listed {
		if _, ok := validAcc[accID]; !ok {
			delete(throttle.listed, accID)
		}
	}
	for key, ts := range throttle.polled {
		accID, _, _ := strings.Cut(key, "|")
		if _, ok := validAcc[accID]; !ok || now.Sub(ts) > maxAge {
			delete(throttle.polled, key)
		}
	}
	throttle.Unlock()
}

// accountStillCurrent 核对内存中的账户仍存活且完整凭据/区域未在网络请求期间被替换。
func accountStillCurrent(state *app.State, acc types.OVHAccount) bool {
	if state == nil {
		return false
	}
	wantFP := db.OrderWatchAccountFingerprint(acc)
	state.AccountsMu.RLock()
	defer state.AccountsMu.RUnlock()
	for _, cur := range state.Accounts {
		if cur.ID == acc.ID {
			return db.OrderWatchAccountFingerprint(cur) == wantFP
		}
	}
	return false
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max == 1 {
		return "…"
	}
	return string(r[:max-1]) + "…"
}

// clampSingleNotice 将单条订单通知限制在 limit 个 rune 以内，裁剪时强制保留标题、订单号与状态行。
func clampSingleNotice(msg string, limit int) string {
	msg = strings.TrimSpace(msg)
	if msg == "" || limit <= 0 {
		return ""
	}
	if len([]rune(msg)) <= limit {
		return msg
	}
	lines := strings.Split(msg, "\n")
	headline := truncateRunes(strings.TrimSpace(lines[0]), 120)

	var (
		orderLine   string
		accountLine string
		productLine string
		priceLine   string
		statusLine  string
		stageLine   string
		linkLine    string
		bodyLines   []string
	)
	for _, raw := range lines[1:] {
		l := strings.TrimRight(raw, "\r")
		if strings.TrimSpace(l) == "" {
			continue
		}
		switch {
		case strings.HasPrefix(l, "订单号: "):
			if orderLine == "" {
				orderLine = truncateRunes(l, 120)
			}
		case strings.HasPrefix(l, "账户: "):
			if accountLine == "" {
				accountLine = truncateRunes(l, 120)
			}
		case strings.HasPrefix(l, "商品: "):
			if productLine == "" {
				productLine = truncateRunes(l, 200)
			}
		case strings.HasPrefix(l, "金额: "):
			if priceLine == "" {
				priceLine = truncateRunes(l, 80)
			}
		case strings.HasPrefix(l, "状态: "):
			statusLine = truncateRunes(l, 120)
		case strings.HasPrefix(l, "阶段: "):
			stageLine = truncateRunes(l, 200)
		case strings.HasPrefix(l, "链接: "):
			linkLine = truncateRunes(l, 350)
		default:
			bodyLines = append(bodyLines, l)
		}
	}

	var keyLines []string
	for _, kl := range []string{orderLine, accountLine, productLine, priceLine, statusLine, stageLine} {
		if kl != "" {
			keyLines = append(keyLines, kl)
		}
	}
	hdr := headline
	if len(keyLines) > 0 {
		hdr += "\n\n" + strings.Join(keyLines, "\n")
	}

	linkBudget := 0
	if linkLine != "" && len([]rune(hdr))+1+len([]rune(linkLine))+2 <= limit {
		linkBudget = 1 + len([]rune(linkLine))
	}
	remBudget := limit - len([]rune(hdr)) - linkBudget

	var b strings.Builder
	b.WriteString(hdr)
	truncatedBody := false
	for i, bl := range bodyLines {
		hasMore := i < len(bodyLines)-1
		reserve := 0
		if hasMore {
			reserve = 2 // 预留 "\n…"
		}
		blRunes := len([]rune(bl))
		if remBudget > reserve && 1+blRunes <= remBudget-reserve {
			b.WriteString("\n")
			b.WriteString(bl)
			remBudget -= 1 + blRunes
			continue
		}
		if remBudget > 4 {
			b.WriteString("\n")
			b.WriteString(truncateRunes(bl, remBudget-1))
		} else {
			truncatedBody = true
		}
		break
	}
	built := b.String()
	if truncatedBody && !strings.HasSuffix(built, "…") {
		built += "\n…"
	}
	if linkBudget > 0 {
		built += "\n" + linkLine
	}

	if len([]rune(built)) <= limit {
		return built
	}
	// 极端小 limit 保底：优先保留标题 + 订单号 + 状态
	var minParts []string
	for _, p := range []string{headline, orderLine, statusLine} {
		if p != "" {
			minParts = append(minParts, p)
		}
	}
	return truncateRunes(strings.Join(minParts, "\n"), limit)
}

// clampPendingNotice 对任意首次生成或待补发的单笔订单通知实施统一的 maxPendingNoticeRunes 上限裁剪。
func clampPendingNotice(msg string) string {
	return clampSingleNotice(msg, maxPendingNoticeRunes)
}

// combinePendingNotice 合并尚未送达的旧通知与本轮新动态，严格保证结果 <= maxPendingNoticeRunes 且保留订单号与最新状态。
func combinePendingNotice(prevNotice, freshNotice string) string {
	prev := clampPendingNotice(prevNotice)
	fresh := clampPendingNotice(freshNotice)
	switch {
	case prev == "":
		return fresh
	case fresh == "" || prev == fresh:
		return prev
	}
	const sep = "\n\n———\n\n"
	joined := prev + sep + fresh
	if len([]rune(joined)) <= maxPendingNoticeRunes {
		return joined
	}
	// 超出上限时：将历史未达部分浓缩为首行标题+状态摘要，把剩余预算留给包含订单号与最新状态的 fresh
	prevLines := strings.Split(prev, "\n")
	prevDigest := truncateRunes(strings.TrimSpace(prevLines[0]), 100)
	for _, l := range prevLines[1:] {
		if strings.HasPrefix(l, "状态: ") {
			prevDigest += "\n" + truncateRunes(l, 80)
			break
		}
	}
	freshBudget := maxPendingNoticeRunes - len([]rune(prevDigest)) - len([]rune(sep))
	if freshBudget >= 400 {
		cand := prevDigest + sep + clampSingleNotice(fresh, freshBudget)
		if len([]rune(cand)) <= maxPendingNoticeRunes {
			return cand
		}
	}
	return fresh
}

// quietStatus 不会自己快速变化的状态:待付款(等用户付)、状态未知。
func quietStatus(status string) bool {
	return status == "" || status == "notPaid" || status == "unknown"
}

const maxDetailItemsPerOrder = 5

// Loop 在后台周期轮询所有 OVH 账户的订单状态和交付进度变化并推送通知。
func Loop(state *app.State) {
	LoopWithContext(context.Background(), state)
}

// LoopWithContext 支持通过 ctx 优雅退出，并与系统后台任务心跳面板实时联动。
func LoopWithContext(ctx context.Context, state *app.State) {
	if ctx == nil {
		ctx = context.Background()
	}
	var hbEpoch uint64
	var hbRunning bool
	defer func() {
		if hbRunning && state != nil && state.Heartbeats != nil {
			state.Heartbeats.SetStoppedIf(LoopHeartbeatName, hbEpoch)
		}
	}()

	if startupDelay > 0 {
		timer := time.NewTimer(startupDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	step := func() {
		if ctx.Err() != nil {
			return
		}
		intervalSec := PollIntervalSec()
		enabled := state != nil && state.DB != nil && state.HasAnyAccount() &&
			state.Config != nil && state.Config.OrderUpdateNotifyEnabled()
		if !enabled {
			if hbRunning && state != nil && state.Heartbeats != nil {
				state.Heartbeats.SetStoppedIf(LoopHeartbeatName, hbEpoch)
				hbRunning = false
			}
			return
		}
		if !hbRunning && state.Heartbeats != nil {
			hbEpoch = state.Heartbeats.Register(LoopHeartbeatName, intervalSec, true)
			hbRunning = true
		}
		if ok, _ := notify.AnyAvailable(state, false); !ok {
			if state.Heartbeats != nil {
				state.Heartbeats.BeatError(LoopHeartbeatName, intervalSec, "未配置可用的通知通道")
			}
			return
		}
		errMsg := runOnceChecked(ctx, state)
		if ctx.Err() != nil {
			return
		}
		if state.Heartbeats != nil {
			if errMsg != "" {
				state.Heartbeats.BeatError(LoopHeartbeatName, intervalSec, errMsg)
			} else {
				state.Heartbeats.BeatOK(LoopHeartbeatName, intervalSec)
			}
		}
	}

	step()
	iv := pollInterval
	if iv <= 0 {
		iv = 60 * time.Second
	}
	ticker := time.NewTicker(iv)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			step()
		}
	}
}

// RunOnce 对所有已配置 OVH 账户执行一轮订单变更检查与通知推送。
func RunOnce(ctx context.Context, state *app.State) {
	if state == nil || state.DB == nil || !state.HasAnyAccount() {
		return
	}
	if state.Config != nil && !state.Config.OrderUpdateNotifyEnabled() {
		return
	}
	if ok, _ := notify.AnyAvailable(state, false); !ok {
		return
	}
	_ = runOnceChecked(ctx, state)
}

func runOnceChecked(ctx context.Context, state *app.State) string {
	state.AccountsMu.RLock()
	accounts := append([]types.OVHAccount(nil), state.Accounts...)
	state.AccountsMu.RUnlock()

	now := nowFunc()
	pruneThrottle(accounts, now)

	var errs []string
	for _, acc := range accounts {
		if ctx.Err() != nil {
			return ""
		}
		if err := pollAccount(ctx, state, acc, now); err != nil {
			if ctx.Err() != nil {
				return ""
			}
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return strings.Join(errs, "; ")
	}
	return ""
}

type pendingOrderOutcome struct {
	orderID   string
	snap      db.OrderWatchSnapshot
	needSave  bool
	msg       string
	statusErr error
}

func pollAccount(ctx context.Context, state *app.State, acc types.OVHAccount, now time.Time) error {
	client, err := state.OVH.IsolatedClientForAccount(acc)
	if err != nil {
		return err
	}
	client.Timeout = requestTimeout

	seeded, reset, err := state.DB.EnsureOrderWatchAccountFresh(acc)
	if err != nil {
		if errors.Is(err, db.ErrOrderWatchAccountStale) {
			return nil
		}
		msg := fmt.Sprintf("读取账户 %s 订单监听基线标记失败: %s", accountLabel(acc), err.Error())
		state.Logger.Warn(msg, "orderwatch")
		return fmt.Errorf("%s", msg)
	}
	if reset {
		clearPolled(throttle.listed, acc.ID)
		state.Logger.Info(fmt.Sprintf("检测到账户 %s 凭据或区域变更，已重置订单监听基线", accountLabel(acc)), "orderwatch")
	}
	accountFP := db.OrderWatchAccountFingerprint(acc)

	// 订单列表只用来发现新订单;按 listInterval 节流(首次建基线时必须拉)。
	// 若已建基线后 /me/order 暂时故障(如 503)，记录错误上报心跳，但绝不阻断库内已有在途订单轮询与 pending_notice 补发。
	var recentIDs []string
	var listErr error
	if !seeded || due(throttle.listed, acc.ID, listInterval, now) {
		ids, lerr := fetchRecentOrderIDs(ctx, client, acc.Endpoint, now)
		if lerr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			msg := fmt.Sprintf("订单监听拉取账户 %s 订单列表失败: %s", accountLabel(acc), ovh.Explain(lerr))
			state.Logger.Warn(msg, "orderwatch")
			if !seeded {
				return fmt.Errorf("%s", msg)
			}
			listErr = fmt.Errorf("%s", msg)
		} else {
			recentIDs = ids
			markPolled(throttle.listed, acc.ID, now)
		}
	}

	if !seeded {
		if err := seedAccount(ctx, state, client, acc, accountFP, recentIDs, now); err != nil {
			clearPolled(throttle.listed, acc.ID)
			if errors.Is(err, db.ErrOrderWatchAccountStale) {
				return nil
			}
			return err
		}
		return nil
	}

	saved, err := state.DB.ListOrderWatchSnapshots(acc.ID)
	if err != nil {
		msg := fmt.Sprintf("读取账户 %s 订单监听快照失败: %s", accountLabel(acc), err.Error())
		state.Logger.Warn(msg, "orderwatch")
		return fmt.Errorf("%s", msg)
	}

	windowCutoff := time.Duration(orderWindowDays) * 24 * time.Hour
	isOverPollWindow := func(snap db.OrderWatchSnapshot) bool {
		ref, ok := snapshotAgeRef(snap)
		return ok && now.Sub(ref) > windowCutoff
	}

	candidateSet := make(map[string]struct{}, len(recentIDs)+len(saved))
	for _, id := range recentIDs {
		if _, ok := saved[id]; !ok {
			candidateSet[id] = struct{}{}
		}
	}
	for id, snap := range saved {
		// 存在未成功投递的已落库通知时：优先于 30 天轮询年龄线、终态标记、列表窗口与静默节流，必须纳入补发！
		if strings.TrimSpace(snap.PendingNotice) != "" {
			candidateSet[id] = struct{}{}
			continue
		}
		if snap.Terminal || isOverPollWindow(snap) {
			continue
		}
		if quietStatus(snap.Status) && !due(throttle.polled, acc.ID+"|"+id, quietPollInterval, now) {
			continue
		}
		candidateSet[id] = struct{}{}
	}
	if len(candidateSet) == 0 {
		return listErr
	}

	candidates := make([]string, 0, len(candidateSet))
	for id := range candidateSet {
		candidates = append(candidates, id)
	}
	sortOrderIDsAsc(candidates)

	var (
		notices      []orderNoticeItem
		readOK       int
		readErrs     int
		firstReadErr error
		dbErr        error
	)

	for _, orderID := range candidates {
		if ctx.Err() != nil || !accountStillCurrent(state, acc) {
			return ctx.Err()
		}
		prev, existed := saved[orderID]
		// 已达终态或已跨过 30 天轮询窗口、但仍有未送达通知的订单：不再轮询 OVH，直接补发已持久化的通知（统一过限长裁剪）
		if existed && (prev.Terminal || isOverPollWindow(prev)) && strings.TrimSpace(prev.PendingNotice) != "" {
			notices = append(notices, orderNoticeItem{
				orderID: orderID,
				msg:     clampPendingNotice(prev.PendingNotice),
			})
			readOK++
			continue
		}

		var out pendingOrderOutcome
		if !existed {
			out = handleNewOrder(ctx, state, client, acc, orderID, now)
		} else {
			out = handleExistingOrder(ctx, state, client, acc, prev, now)
		}
		if out.statusErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			readErrs++
			if firstReadErr == nil {
				firstReadErr = out.statusErr
			}
			// 若状态暂时读失败但之前已有未送达通知，本轮仍照常把积压通知送出去
			if existed && strings.TrimSpace(prev.PendingNotice) != "" {
				notices = append(notices, orderNoticeItem{
					orderID: orderID,
					msg:     clampPendingNotice(prev.PendingNotice),
				})
			}
			continue
		}
		readOK++
		if out.needSave {
			if err := state.DB.UpsertOrderWatchSnapshotWithFP(accountFP, out.snap); err != nil {
				if errors.Is(err, db.ErrOrderWatchAccountStale) {
					return nil
				}
				state.Logger.Warn(fmt.Sprintf("保存订单 %s 快照失败: %s", orderID, err.Error()), "orderwatch")
				if dbErr == nil {
					dbErr = err
				}
				continue
			}
		}
		if out.msg != "" {
			notices = append(notices, orderNoticeItem{orderID: orderID, msg: out.msg})
		} else {
			markPolled(throttle.polled, acc.ID+"|"+orderID, now)
		}
	}

	if ctx.Err() != nil || !accountStillCurrent(state, acc) {
		return ctx.Err()
	}

	if len(notices) > 0 {
		mergedText, coveredIDs := mergeAccountNotices(acc, notices)
		sent := notify.BroadcastWithContext(ctx, state, mergedText, nil)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if sent == 0 {
			for _, it := range notices {
				clearPolled(throttle.polled, acc.ID+"|"+it.orderID)
			}
			msg := fmt.Sprintf("账户 %s 的订单动态推送未送达任何通道", accountLabel(acc))
			state.Logger.Warn(msg, "orderwatch")
			return fmt.Errorf("%s", msg)
		}
		coveredSet := make(map[string]struct{}, len(coveredIDs))
		for _, oid := range coveredIDs {
			coveredSet[oid] = struct{}{}
		}
		for _, it := range notices {
			if _, ok := coveredSet[it.orderID]; !ok {
				// 本轮因单条消息长度上限未能塞入正文的剩余订单：保留其库内 pending_notice 并清除节流，留待下一轮继续推送
				clearPolled(throttle.polled, acc.ID+"|"+it.orderID)
			}
		}
		state.Logger.Info(fmt.Sprintf("已推送账户 %s 的 %d/%d 笔订单动态", accountLabel(acc), len(coveredIDs), len(notices)), "orderwatch")
		if err := state.DB.ClearOrderWatchPendingNoticesWithFP(acc.ID, accountFP, coveredIDs); err != nil {
			if errors.Is(err, db.ErrOrderWatchAccountStale) {
				return nil
			}
			state.Logger.Warn(fmt.Sprintf("清理账户 %s 已送达通知标记失败: %s", accountLabel(acc), err.Error()), "orderwatch")
			if dbErr == nil {
				dbErr = err
			}
		} else {
			for _, oid := range coveredIDs {
				markPolled(throttle.polled, acc.ID+"|"+oid, now)
			}
		}
	}

	if dbErr != nil {
		return fmt.Errorf("账户 %s 订单快照保存失败: %w", accountLabel(acc), dbErr)
	}
	if readOK == 0 && readErrs > 0 {
		return fmt.Errorf("账户 %s 订单状态查询失败 (%d 笔): %s", accountLabel(acc), readErrs, ovh.Explain(firstReadErr))
	}
	if listErr != nil {
		return listErr
	}
	return nil
}

type orderNoticeItem struct {
	orderID string
	msg     string
}

func summarizeNoticeForMerge(m string) string {
	seg := m
	if parts := strings.Split(m, "\n\n———\n\n"); len(parts) > 1 {
		seg = parts[len(parts)-1]
	}
	lines := strings.Split(seg, "\n")
	var (
		headline    = truncateRunes(strings.TrimSpace(lines[0]), 120)
		orderLine   string
		productLine string
		statusLine  string
	)
	for _, l := range lines[1:] {
		switch {
		case strings.HasPrefix(l, "订单号: ") && orderLine == "":
			orderLine = truncateRunes(l, 120)
		case strings.HasPrefix(l, "商品: ") && productLine == "":
			productLine = truncateRunes(l, 120)
		case strings.HasPrefix(l, "状态: "):
			statusLine = truncateRunes(l, 120)
		}
	}
	line := "\n" + headline
	for _, kl := range []string{orderLine, productLine, statusLine} {
		if kl != "" {
			line += "\n  " + kl
		}
	}
	return line
}

// mergeAccountNotices 合并同账户本轮待发通知，并返回本条合并正文**实际覆盖**的订单 ID 列表：
// 当多笔通知超过 maxMergedChars 发生批次截断时，未被写入正文的尾部订单绝不会计入 coveredIDs，留待下一轮继续推送。
func mergeAccountNotices(acc types.OVHAccount, notices []orderNoticeItem) (string, []string) {
	if len(notices) == 0 {
		return "", nil
	}
	if len(notices) == 1 {
		return notices[0].msg, []string{notices[0].orderID}
	}
	msgs := make([]string, len(notices))
	allIDs := make([]string, len(notices))
	for i, n := range notices {
		msgs[i] = n.msg
		allIDs[i] = n.orderID
	}
	header := fmt.Sprintf("📦 OVH 订单动态：%s 有 %d 笔订单更新", accountLabel(acc), len(notices))
	full := header + "\n\n" + strings.Join(msgs, "\n\n———\n\n")
	if len([]rune(full)) <= maxMergedChars {
		return full, allIDs
	}
	var b strings.Builder
	b.WriteString(header + "\n")
	covered := make([]string, 0, len(notices))
	for _, n := range notices {
		line := summarizeNoticeForMerge(n.msg)
		if len(covered) > 0 && len([]rune(b.String()))+len([]rune(line)) > maxMergedChars {
			b.WriteString("\n…其余订单将在下一轮继续推送（也可到网页「订单状态」或 OVH 订单页查看）")
			break
		}
		b.WriteString(line)
		covered = append(covered, n.orderID)
	}
	return b.String(), covered
}

// mergeAccountMessages 一条照原样;多条加上标题合成一条,过长时每单只保留标题、订单号、商品和状态。
func mergeAccountMessages(acc types.OVHAccount, msgs []string) string {
	items := make([]orderNoticeItem, len(msgs))
	for i, m := range msgs {
		items[i] = orderNoticeItem{orderID: strconv.Itoa(i), msg: m}
	}
	text, _ := mergeAccountNotices(acc, items)
	return text
}

// sniperOrderPurchasedAt 抢购历史里这笔订单的下单时间（按本地时间解析）与对应任务是否开了自动付款。
func sniperOrderPurchasedAt(state *app.State, acc types.OVHAccount, orderID string) (time.Time, bool, bool) {
	state.HistoryMu.Lock()
	var taskID, purchased string
	found := false
	for _, h := range state.History {
		if h.Status != "success" || h.OrderID != orderID {
			continue
		}
		if h.AccountID != "" && h.AccountID != acc.ID || h.AccountID == "" && !acc.IsDefault {
			continue
		}
		taskID, purchased, found = h.TaskID, h.PurchaseTime, true
		break
	}
	state.HistoryMu.Unlock()
	if !found {
		return time.Time{}, false, false
	}
	// PurchaseTime 由本地 types.NowISO() 生成，必须走 types.ParseTS 按本地时区解析。
	at, timeOK := types.ParseTS(purchased)
	if !timeOK {
		at, _ = parseOVHTime(purchased)
	}
	autoPay := false
	if taskID != "" {
		state.QueueMu.Lock()
		for _, it := range state.Queue {
			if it.ID == taskID {
				autoPay = it.AutoPay
				break
			}
		}
		state.QueueMu.Unlock()
	}
	return at, autoPay, true
}

// coveredByPaycheck 抢购开了自动付款、结账后非负窗口期内:取消 / 需补资料由 paycheck 报告,这里不重复。
func coveredByPaycheck(state *app.State, acc types.OVHAccount, orderID, status string, now time.Time) bool {
	if status != "cancelled" && status != "cancelling" && status != "documentsRequested" {
		return false
	}
	at, autoPay, ok := sniperOrderPurchasedAt(state, acc, orderID)
	if !ok || !autoPay || at.IsZero() {
		return false
	}
	age := now.Sub(at)
	return age >= 0 && age < paycheckWindow
}

// expiryMuted 关闭过期提醒时,单纯「过期未付款」的变化不发消息(快照照常更新)。
func expiryMuted(state *app.State, status string, statusChanged bool, events []FollowUpEvent, steps []StepChange) bool {
	if status != "expired" || !statusChanged || len(events) > 0 || len(steps) > 0 {
		return false
	}
	return state.Config == nil || !state.Config.OrderExpiryNotifyEnabled()
}

// seedAccount 静默建立账户订单基线：只有发现的订单全部成功拉取并落盘后，才将账户标记为已完成基线。
func seedAccount(ctx context.Context, state *app.State, client *ovhsdk.Client, acc types.OVHAccount, accountFP string, recentIDs []string, now time.Time) error {
	existing, err := state.DB.ListOrderWatchSnapshots(acc.ID)
	if err != nil {
		return fmt.Errorf("读取账户 %s 已有基线快照失败: %w", accountLabel(acc), err)
	}

	succeeded := 0
	failed := 0
	var firstErr error
	for _, orderID := range recentIDs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !accountStillCurrent(state, acc) {
			return db.ErrOrderWatchAccountStale
		}
		if _, already := existing[orderID]; already {
			succeeded++
			continue
		}
		meta, _ := fetchOrderMeta(ctx, client, orderID)
		readSeq := state.NextOrderStatusReadSeq()
		rawStatus, statusErr := fetchOrderStatus(ctx, client, orderID)
		if statusErr != nil {
			failed++
			if firstErr == nil {
				firstErr = statusErr
			}
			continue
		}
		effStatus := effectiveStatus(rawStatus, meta.ExpirationDate, now)
		terminal := isTerminalStatus(effStatus)

		stepsMap := map[string]string{}
		var eventKeys []string
		followUpSeeded := terminal
		summary := meta.Summary
		if !terminal {
			if fu, err := fetchOrderFollowUp(ctx, client, orderID); err == nil {
				var events []FollowUpEvent
				stepsMap, events = extractStepsAndEvents(fu)
				eventKeys = make([]string, 0, len(events))
				for _, e := range events {
					eventKeys = append(eventKeys, eventKey(e))
				}
				followUpSeeded = true
			}
			if ovh.EndpointRegion(acc.Endpoint) != "US" {
				if det, err := fetchOrderDetailsSummary(ctx, client, orderID); err == nil && det != "" {
					summary = det
				}
			}
		}
		if summary == "" {
			summary = summaryFromHistory(state, acc, orderID)
		}
		snap := db.OrderWatchSnapshot{
			AccountID:      acc.ID,
			OrderID:        orderID,
			OrderDate:      meta.Date,
			ExpirationDate: meta.ExpirationDate,
			OrderURL:       meta.URL,
			Summary:        summary,
			PriceText:      meta.PriceText,
			Status:         effStatus,
			Steps:          stepsMap,
			Events:         eventKeys,
			FollowUpSeeded: followUpSeeded,
			Terminal:       terminal,
			UpdatedAt:      types.NowISO(),
		}
		if err := state.DB.UpsertOrderWatchSnapshotWithFP(accountFP, snap); err != nil {
			if errors.Is(err, db.ErrOrderWatchAccountStale) {
				return err
			}
			state.Logger.Warn(fmt.Sprintf("写入订单 %s 基线快照失败: %s", orderID, err.Error()), "orderwatch")
			failed++
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		succeeded++
		syncHistoryStatus(state, acc, orderID, rawStatus, readSeq)
	}

	if failed > 0 {
		msg := fmt.Sprintf("账户 %s 基线同步尚未完成（成功 %d / 失败 %d）: %s", accountLabel(acc), succeeded, failed, ovh.Explain(firstErr))
		state.Logger.Warn(msg, "orderwatch")
		return fmt.Errorf("%s", msg)
	}
	if !accountStillCurrent(state, acc) {
		return db.ErrOrderWatchAccountStale
	}
	if err := state.DB.MarkOrderWatchAccountSeededWithFP(acc.ID, accountFP, types.NowISO()); err != nil {
		if errors.Is(err, db.ErrOrderWatchAccountStale) {
			return err
		}
		msg := fmt.Sprintf("保存账户 %s 基线标记失败: %s", accountLabel(acc), err.Error())
		state.Logger.Warn(msg, "orderwatch")
		return fmt.Errorf("%s", msg)
	}
	state.Logger.Info(fmt.Sprintf("订单监听已完成账户 %s 基线同步（%d 笔订单）", accountLabel(acc), succeeded), "orderwatch")
	return nil
}

func handleNewOrder(ctx context.Context, state *app.State, client *ovhsdk.Client, acc types.OVHAccount, orderID string, now time.Time) pendingOrderOutcome {
	readSeq := state.NextOrderStatusReadSeq()
	rawStatus, err := fetchOrderStatus(ctx, client, orderID)
	if err != nil {
		state.Logger.Debug(fmt.Sprintf("读取新订单 %s 状态失败: %s", orderID, ovh.Explain(err)), "orderwatch")
		return pendingOrderOutcome{orderID: orderID, statusErr: err}
	}
	meta, _ := fetchOrderMeta(ctx, client, orderID)
	inHistory := hasSuccessHistoryOrder(state, acc, orderID)
	if !inHistory && newOrderGrace > 0 {
		// 刚下的单还不在历史里:可能是抢购正要记录或结果不明正在核对,不记快照,下轮再判断
		if at, ok := parseOVHTime(meta.Date); ok && now.Sub(at) < newOrderGrace {
			return pendingOrderOutcome{orderID: orderID}
		}
	}
	summary := meta.Summary
	if ovh.EndpointRegion(acc.Endpoint) != "US" {
		if det, err := fetchOrderDetailsSummary(ctx, client, orderID); err == nil && det != "" {
			summary = det
		}
	}
	if summary == "" {
		summary = summaryFromHistory(state, acc, orderID)
	}

	freshSteps := map[string]string{}
	var freshEvents []FollowUpEvent
	followUpSeeded := false
	if fu, err := fetchOrderFollowUp(ctx, client, orderID); err == nil {
		freshSteps, freshEvents = extractStepsAndEvents(fu)
		followUpSeeded = true
	}
	eventKeys := make([]string, 0, len(freshEvents))
	for _, e := range freshEvents {
		eventKeys = append(eventKeys, eventKey(e))
	}

	effStatus := effectiveStatus(rawStatus, meta.ExpirationDate, now)
	if isTerminalStatus(effStatus) {
		followUpSeeded = true
	}
	next := db.OrderWatchSnapshot{
		AccountID:      acc.ID,
		OrderID:        orderID,
		OrderDate:      meta.Date,
		ExpirationDate: meta.ExpirationDate,
		OrderURL:       meta.URL,
		Summary:        summary,
		PriceText:      meta.PriceText,
		Status:         effStatus,
		Steps:          freshSteps,
		Events:         eventKeys,
		FollowUpSeeded: followUpSeeded,
		Terminal:       isTerminalStatus(effStatus),
		UpdatedAt:      types.NowISO(),
	}

	var msg string
	if effStatus == "expired" && (state.Config == nil || !state.Config.OrderExpiryNotifyEnabled()) && !hasSignificantFollowUp(freshSteps, freshEvents) {
		// 发现时已经过期没付的单:关闭过期提醒时不报
	} else if coveredByPaycheck(state, acc, orderID, effStatus, now) {
		// 抢购的自动付款核对会报告
	} else if !inHistory {
		stepChanges := nonTodoStepChanges(freshSteps)
		msg = formatOrderNotification(acc, true, "", next, false, freshEvents, stepChanges)
	} else if (effStatus != "" && effStatus != "notPaid" && effStatus != "unknown") || hasSignificantFollowUp(freshSteps, freshEvents) {
		filteredEvents := filterOutOrderStarted(freshEvents)
		stepChanges := nonTodoStepChanges(freshSteps)
		statusChanged := effStatus != "" && effStatus != "notPaid" && effStatus != "unknown"
		msg = formatOrderNotification(acc, false, "notPaid", next, statusChanged, filteredEvents, stepChanges)
	}
	msg = clampPendingNotice(msg)
	next.PendingNotice = msg

	syncHistoryStatus(state, acc, orderID, rawStatus, readSeq)
	return pendingOrderOutcome{orderID: orderID, snap: next, needSave: true, msg: msg}
}

func handleExistingOrder(ctx context.Context, state *app.State, client *ovhsdk.Client, acc types.OVHAccount, prev db.OrderWatchSnapshot, now time.Time) pendingOrderOutcome {
	// 保留原始落库快照 orig 用于比对元数据补齐是否产生实际变更，绝不在原值上就地修改后自比。
	orig := prev
	hydrated := prev
	if hydrated.ExpirationDate == "" || hydrated.OrderURL == "" || (hydrated.Summary == "" && ovh.EndpointRegion(acc.Endpoint) != "US") {
		if meta, err := fetchOrderMeta(ctx, client, hydrated.OrderID); err == nil {
			if hydrated.OrderDate == "" {
				hydrated.OrderDate = meta.Date
			}
			if hydrated.ExpirationDate == "" {
				hydrated.ExpirationDate = meta.ExpirationDate
			}
			if hydrated.OrderURL == "" {
				hydrated.OrderURL = meta.URL
			}
			if hydrated.PriceText == "" {
				hydrated.PriceText = meta.PriceText
			}
		}
		if hydrated.Summary == "" && ovh.EndpointRegion(acc.Endpoint) != "US" {
			if det, err := fetchOrderDetailsSummary(ctx, client, hydrated.OrderID); err == nil && det != "" {
				hydrated.Summary = det
			}
		}
		if hydrated.Summary == "" {
			hydrated.Summary = summaryFromHistory(state, acc, hydrated.OrderID)
		}
	}

	readSeq := state.NextOrderStatusReadSeq()
	rawStatus, err := fetchOrderStatus(ctx, client, hydrated.OrderID)
	if err != nil {
		state.Logger.Debug(fmt.Sprintf("查询订单 %s 状态失败: %s", hydrated.OrderID, ovh.Explain(err)), "orderwatch")
		return pendingOrderOutcome{orderID: hydrated.OrderID, statusErr: err}
	}
	effStatus := effectiveStatus(rawStatus, hydrated.ExpirationDate, now)

	var freshSteps map[string]string
	var freshEvents []FollowUpEvent
	followUpOK := false
	if fu, err := fetchOrderFollowUp(ctx, client, hydrated.OrderID); err == nil {
		freshSteps, freshEvents = extractStepsAndEvents(fu)
		followUpOK = true
	}

	var (
		next          db.OrderWatchSnapshot
		statusChanged bool
		newEvents     []FollowUpEvent
		stepChanges   []StepChange
	)
	if followUpOK && !orig.FollowUpSeeded {
		// 首次成功读取到此前不可用（如 503）的 followUp 时间线：静默补齐该单时间线基线，不把历史步骤/事件当新增动态误报
		next, statusChanged, _, _ = diffOrder(hydrated, effStatus, nil, nil, false)
		next.Steps = make(map[string]string, len(freshSteps))
		for k, v := range freshSteps {
			next.Steps[k] = v
		}
		next.Events = make([]string, 0, len(freshEvents))
		seen := make(map[string]bool, len(freshEvents))
		for _, e := range freshEvents {
			k := eventKey(e)
			if !seen[k] {
				seen[k] = true
				next.Events = append(next.Events, k)
			}
		}
		next.FollowUpSeeded = true
	} else {
		next, statusChanged, newEvents, stepChanges = diffOrder(hydrated, effStatus, freshSteps, freshEvents, followUpOK)
	}
	if next.Terminal {
		next.FollowUpSeeded = true
	}

	metaChanged := next.Terminal != orig.Terminal || next.FollowUpSeeded != orig.FollowUpSeeded ||
		next.Summary != orig.Summary || next.OrderDate != orig.OrderDate ||
		next.ExpirationDate != orig.ExpirationDate || next.OrderURL != orig.OrderURL || next.PriceText != orig.PriceText

	if rawStatus == "unknown" && !statusChanged && len(newEvents) == 0 && len(stepChanges) == 0 && !metaChanged && orig.PendingNotice == "" {
		syncHistoryStatus(state, acc, orig.OrderID, rawStatus, readSeq)
		return pendingOrderOutcome{orderID: orig.OrderID}
	}

	hasUpdate := statusChanged || len(newEvents) > 0 || len(stepChanges) > 0
	var freshMsg string
	if hasUpdate &&
		!expiryMuted(state, next.Status, statusChanged, newEvents, stepChanges) &&
		!(statusChanged && coveredByPaycheck(state, acc, orig.OrderID, next.Status, now)) {
		freshMsg = formatOrderNotification(acc, false, orig.Status, next, statusChanged, newEvents, stepChanges)
	}

	combinedMsg := combinePendingNotice(orig.PendingNotice, freshMsg)
	next.PendingNotice = combinedMsg

	needSave := hasUpdate || metaChanged || next.PendingNotice != orig.PendingNotice
	if needSave {
		next.UpdatedAt = types.NowISO()
	}

	syncHistoryStatus(state, acc, orig.OrderID, rawStatus, readSeq)
	return pendingOrderOutcome{orderID: orig.OrderID, snap: next, needSave: needSave, msg: combinedMsg}
}

func nonTodoStepChanges(steps map[string]string) []StepChange {
	var out []StepChange
	visited := make(map[string]bool, len(steps))
	for _, st := range canonicalSteps {
		if v := steps[st]; v != "" && v != "TODO" {
			out = append(out, StepChange{Step: st, NewStatus: v})
		}
		visited[st] = true
	}
	var extras []string
	for st := range steps {
		if !visited[st] {
			extras = append(extras, st)
		}
	}
	sort.Strings(extras)
	for _, st := range extras {
		if v := steps[st]; v != "" && v != "TODO" {
			out = append(out, StepChange{Step: st, NewStatus: v})
		}
	}
	return out
}

func filterOutOrderStarted(events []FollowUpEvent) []FollowUpEvent {
	out := make([]FollowUpEvent, 0, len(events))
	for _, e := range events {
		if e.Label == "ORDER_STARTED" {
			continue
		}
		out = append(out, e)
	}
	return out
}

func fetchRecentOrderIDs(ctx context.Context, client *ovhsdk.Client, endpoint string, now time.Time) ([]string, error) {
	var raw []interface{}
	var err error
	if ovh.EndpointRegion(endpoint) != "US" {
		from := now.UTC().AddDate(0, 0, -orderWindowDays).Format("2006-01-02T15:04:05+00:00")
		err = client.GetWithContext(ctx, "/me/order?date.from="+url.QueryEscape(from), &raw)
	}
	if ovh.EndpointRegion(endpoint) == "US" || err != nil {
		raw = nil
		if err2 := client.GetWithContext(ctx, "/me/order", &raw); err2 != nil {
			return nil, err2
		}
	}
	ids := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, v := range raw {
		s := idToString(v)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		ids = append(ids, s)
	}
	sortOrderIDsDesc(ids)
	if len(ids) > maxOrdersPerAccount {
		ids = ids[:maxOrdersPerAccount]
	}
	return ids, nil
}

func fetchOrderMeta(ctx context.Context, client *ovhsdk.Client, orderID string) (OrderMeta, error) {
	var raw struct {
		OrderID        json.RawMessage `json:"orderId"`
		Date           string          `json:"date"`
		ExpirationDate string          `json:"expirationDate"`
		URL            string          `json:"url"`
		PriceWithTax   struct {
			Text string `json:"text"`
		} `json:"priceWithTax"`
	}
	if err := client.GetWithContext(ctx, "/me/order/"+url.PathEscape(orderID), &raw); err != nil {
		return OrderMeta{OrderID: orderID}, err
	}
	return OrderMeta{
		OrderID:        orderID,
		Date:           strings.TrimSpace(raw.Date),
		ExpirationDate: strings.TrimSpace(raw.ExpirationDate),
		URL:            strings.TrimSpace(raw.URL),
		PriceText:      strings.TrimSpace(raw.PriceWithTax.Text),
	}, nil
}

func fetchOrderStatus(ctx context.Context, client *ovhsdk.Client, orderID string) (string, error) {
	var status string
	if err := client.GetWithContext(ctx, "/me/order/"+url.PathEscape(orderID)+"/status", &status); err != nil {
		return "", err
	}
	return strings.TrimSpace(status), nil
}

func fetchOrderFollowUp(ctx context.Context, client *ovhsdk.Client, orderID string) ([]FollowUpStep, error) {
	var steps []FollowUpStep
	if err := client.GetWithContext(ctx, "/me/order/"+url.PathEscape(orderID)+"/followUp", &steps); err != nil {
		return nil, err
	}
	return steps, nil
}

func fetchOrderDetailsSummary(ctx context.Context, client *ovhsdk.Client, orderID string) (string, error) {
	var ids []int64
	base := "/me/order/" + url.PathEscape(orderID) + "/details"
	if err := client.GetWithContext(ctx, base, &ids); err != nil {
		return "", err
	}
	if len(ids) > maxDetailItemsPerOrder {
		ids = ids[:maxDetailItemsPerOrder]
	}
	var primary []string
	var fallback []string
	for _, did := range ids {
		var d struct {
			Description string `json:"description"`
			DetailType  string `json:"detailType"`
			Cancelled   bool   `json:"cancelled"`
		}
		if err := client.GetWithContext(ctx, fmt.Sprintf("%s/%d", base, did), &d); err != nil {
			continue
		}
		desc := strings.TrimSpace(d.Description)
		if d.Cancelled || desc == "" {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(d.DetailType), "INSTALLATION") {
			fallback = append(fallback, desc)
			continue
		}
		primary = append(primary, desc)
	}
	chosen := primary
	if len(chosen) == 0 {
		chosen = fallback
	}
	if len(chosen) == 0 {
		return "", nil
	}
	if len(chosen) == 1 {
		return chosen[0], nil
	}
	return fmt.Sprintf("%s 等 %d 项", chosen[0], len(chosen)), nil
}

func snapshotAgeRef(snap db.OrderWatchSnapshot) (time.Time, bool) {
	if t, ok := parseOVHTime(snap.OrderDate); ok {
		return t, true
	}
	return parseOVHTime(snap.UpdatedAt)
}

func hasSuccessHistoryOrder(state *app.State, acc types.OVHAccount, orderID string) bool {
	if state == nil {
		return false
	}
	state.HistoryMu.Lock()
	defer state.HistoryMu.Unlock()
	for _, h := range state.History {
		if h.Status != "success" || h.OrderID != orderID {
			continue
		}
		if h.AccountID == "" && acc.IsDefault || h.AccountID == acc.ID {
			return true
		}
	}
	return false
}

func summaryFromHistory(state *app.State, acc types.OVHAccount, orderID string) string {
	if state == nil {
		return ""
	}
	state.HistoryMu.Lock()
	defer state.HistoryMu.Unlock()
	for _, h := range state.History {
		if h.OrderID != orderID {
			continue
		}
		if h.AccountID != "" && h.AccountID != acc.ID {
			continue
		}
		if h.AccountID == "" && !acc.IsDefault {
			continue
		}
		if h.PlanCode != "" && h.Datacenter != "" {
			return h.PlanCode + " @ " + strings.ToUpper(h.Datacenter)
		}
		if h.PlanCode != "" {
			return h.PlanCode
		}
	}
	return ""
}

// syncHistoryStatus 把从 OVH 拿到的原始订单状态按观察代次写回购买历史（不写衍生值 expired，不覆盖为 unknown，也不被慢响应倒退，且要求账户仍存活匹配）。
func syncHistoryStatus(state *app.State, acc types.OVHAccount, orderID, rawStatus string, readSeq uint64) {
	if state == nil || rawStatus == "" || rawStatus == "unknown" || !accountStillCurrent(state, acc) {
		return
	}
	state.HistoryMu.Lock()
	changed := false
	for i := range state.History {
		h := &state.History[i]
		if h.Status != "success" || h.OrderID != orderID {
			continue
		}
		if h.AccountID != "" && h.AccountID != acc.ID {
			continue
		}
		if h.AccountID == "" && !acc.IsDefault {
			continue
		}
		if state.TryApplyHistoryOrderStatusLocked(h, rawStatus, readSeq) {
			changed = true
		}
	}
	state.HistoryMu.Unlock()
	if changed {
		// 同步保存:轮询本身就在后台 goroutine 里,不再另起一个无人等待的保存
		if err := state.SaveHistory(); err != nil {
			state.Logger.Warn("订单监听回写历史状态后保存失败: "+err.Error(), "orderwatch")
		}
	}
}

func accountLabel(acc types.OVHAccount) string {
	if strings.TrimSpace(acc.Name) != "" {
		return acc.Name
	}
	return acc.ID
}

func idToString(v interface{}) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case json.Number:
		return strings.TrimSpace(x.String())
	default:
		return ""
	}
}

func sortOrderIDsDesc(ids []string) {
	sort.SliceStable(ids, func(i, j int) bool {
		return compareOrderID(ids[i], ids[j]) > 0
	})
}

func sortOrderIDsAsc(ids []string) {
	sort.SliceStable(ids, func(i, j int) bool {
		return compareOrderID(ids[i], ids[j]) < 0
	})
}

func compareOrderID(a, b string) int {
	na, ea := strconv.ParseInt(a, 10, 64)
	nb, eb := strconv.ParseInt(b, 10, 64)
	if ea == nil && eb == nil {
		if na < nb {
			return -1
		}
		if na > nb {
			return 1
		}
		return 0
	}
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
