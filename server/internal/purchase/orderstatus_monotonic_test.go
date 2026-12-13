package purchase

import (
	"testing"

	"github.com/ovh-buy/server/internal/app"
	"github.com/ovh-buy/server/internal/logger"
	"github.com/ovh-buy/server/internal/types"
)

func TestApplyOrderStatusReadSeqAndTerminalProtection(t *testing.T) {
	dir := t.TempDir()
	st := &app.State{
		Logger: logger.New(dir, nil),
		History: []types.PurchaseHistoryEntry{
			{ID: "h-mono", OrderID: "9001", Status: "success", OrderStatus: ""},
		},
	}

	// 1. 合法的非终态双向业务流转（如 delivering -> documentsRequested -> delivering）按发起序号推进必须全部放行
	transitions := []string{"notPaid", "checking", "delivering", "documentsRequested", "delivering"}
	for _, next := range transitions {
		seq := st.NextOrderStatusReadSeq()
		if !applyOrderStatusWithSeq(st, "h-mono", next, seq) || st.History[0].OrderStatus != next {
			t.Fatalf("expected legitimate non-terminal transition to %q, got %q", next, st.History[0].OrderStatus)
		}
	}

	// 2. 并发乱序慢响应：请求 A 先发起（seqSlow），请求 B 后发起（seqFast）并率先写回 documentsRequested；
	// 随后迟到的请求 A 返回旧状态 delivering 或 notPaid 时，必须被观察代次拦截！
	seqSlow := st.NextOrderStatusReadSeq()
	seqFast := st.NextOrderStatusReadSeq()
	if !applyOrderStatusWithSeq(st, "h-mono", "documentsRequested", seqFast) {
		t.Fatal("newer request seqFast should update status to documentsRequested")
	}
	for _, stale := range []string{"delivering", "checking", "notPaid"} {
		if applyOrderStatusWithSeq(st, "h-mono", stale, seqSlow) || st.History[0].OrderStatus != "documentsRequested" {
			t.Fatalf("out-of-order slow response (seq=%d < %d) must never overwrite documentsRequested with %q, got %q",
				seqSlow, seqFast, stale, st.History[0].OrderStatus)
		}
	}

	// 3. 到达终态 delivered 之后，哪怕携带更新的 readSeq，迟到或异常的非终态/unknown 也绝不倒退
	if !applyOrderStatusWithSeq(st, "h-mono", "delivered", st.NextOrderStatusReadSeq()) {
		t.Fatal("expected advance to delivered")
	}
	for _, stale := range []string{"notPaid", "checking", "delivering", "documentsRequested", "unknown", ""} {
		if applyOrderStatusWithSeq(st, "h-mono", stale, st.NextOrderStatusReadSeq()) || st.History[0].OrderStatus != "delivered" {
			t.Fatalf("delivered must never regress on %q, got %q", stale, st.History[0].OrderStatus)
		}
	}
}
