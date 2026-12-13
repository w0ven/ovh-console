package handlers

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestSaveSettingsPreservesOmittedOrderWatchFlagsAndHonorsExplicitFalse(t *testing.T) {
	st, _ := newWatchTestMonitor(t)
	r := gin.New()
	r.POST("/settings", SaveSettings(st))

	// 1. 首次升级/默认状态：两个开关均为关闭
	if st.Config.OrderUpdateNotifyEnabled() || st.Config.OrderExpiryNotifyEnabled() {
		t.Fatal("expected both order watch switches off by default")
	}

	// 2. 新版前端显式开启两个开关
	w := payRequest(r, http.MethodPost, "/settings", `{"endpoint":"ovh-eu","zone":"IE","notifyOrderUpdates":true,"notifyOrderExpiry":true}`)
	if w.Code != http.StatusOK {
		t.Fatalf("enable switches failed: %d %s", w.Code, w.Body.String())
	}
	if !st.Config.OrderUpdateNotifyEnabled() || !st.Config.OrderExpiryNotifyEnabled() {
		t.Fatal("expected both order watch switches enabled")
	}

	// 3. 旧版 App 或旧网页客户端提交不含这两个字段的设置载荷 -> 必须保留原开启状态，绝不能静默关闭
	wLegacy := payRequest(r, http.MethodPost, "/settings", `{"endpoint":"ovh-eu","zone":"IE","defaultRetryInterval":45}`)
	if wLegacy.Code != http.StatusOK {
		t.Fatalf("legacy save failed: %d %s", wLegacy.Code, wLegacy.Body.String())
	}
	if !st.Config.OrderUpdateNotifyEnabled() || !st.Config.OrderExpiryNotifyEnabled() || st.Config.RetryInterval() != 45 {
		t.Fatalf("legacy payload omitting flags must preserve enabled switches: updates=%v expiry=%v retry=%d",
			st.Config.OrderUpdateNotifyEnabled(), st.Config.OrderExpiryNotifyEnabled(), st.Config.RetryInterval())
	}

	// 4. 显式传入 false -> 正常关闭
	wOff := payRequest(r, http.MethodPost, "/settings", `{"endpoint":"ovh-eu","zone":"IE","notifyOrderUpdates":false,"notifyOrderExpiry":false}`)
	if wOff.Code != http.StatusOK {
		t.Fatalf("explicit false save failed: %d %s", wOff.Code, wOff.Body.String())
	}
	if st.Config.OrderUpdateNotifyEnabled() || st.Config.OrderExpiryNotifyEnabled() {
		t.Fatal("explicit false must turn both switches off")
	}
}
