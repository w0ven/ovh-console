package handlers

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/gin-gonic/gin"
	ovhsdk "github.com/ovh/go-ovh/ovh"

	"github.com/ovh-buy/server/internal/app"
)

type renewalOptionService struct {
	Billing struct {
		Renew *struct {
			Capacities struct {
				Mode []string `json:"mode"`
			} `json:"capacities"`
			Current struct {
				Mode   string `json:"mode"`
				Period string `json:"period"`
			} `json:"current"`
		} `json:"renew"`
		// OVH 三区公开 schema 均允许 billing.lifecycle 为 null。
		// 涉及开启自动扣费续费，必须用指针严格区分“确认无待销毁动作（非 nil 切片）”与“lifecycle 缺失/null”。
		Lifecycle *struct {
			Current *struct {
				PendingActions  []string `json:"pendingActions"`
				TerminationDate string   `json:"terminationDate"`
			} `json:"current"`
		} `json:"lifecycle"`
	} `json:"billing"`
	ServiceID       int64 `json:"serviceId"`
	ParentServiceID int64 `json:"parentServiceId"`
	Resource        struct {
		Product struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"product"`
	} `json:"resource"`
}

func (s renewalOptionService) mode() string {
	if s.Billing.Renew != nil {
		return s.Billing.Renew.Current.Mode
	}
	return ""
}

func (s renewalOptionService) canEnableAutoRenewal() bool {
	if s.Billing.Renew == nil || s.mode() != "manual" || !slices.Contains(s.Billing.Renew.Capacities.Mode, "automatic") {
		return false
	}
	if s.Billing.Lifecycle == nil || s.Billing.Lifecycle.Current == nil || s.Billing.Lifecycle.Current.PendingActions == nil {
		return false
	}
	if s.Billing.Lifecycle.Current.TerminationDate != "" {
		return false
	}
	return !slices.ContainsFunc(s.Billing.Lifecycle.Current.PendingActions, func(action string) bool {
		switch action {
		case "terminate", TerminationAtExpiration, TerminationAtEngagement, "deleteAtExpiration":
			return true
		}
		return false
	})
}

func listRenewalOptions(ctx context.Context, client *ovhsdk.Client, parentID int64) ([]renewalOptionService, error) {
	var options []renewalOptionService
	err := client.GetWithContext(ctx, fmt.Sprintf("/services/%d/options", parentID), &options)
	return options, err
}

func GetRenewalOptions(state *app.State) gin.HandlerFunc {
	return func(c *gin.Context) {
		client, err := ovhClientFor(state, c)
		if err != nil {
			noOVHResp(c)
			return
		}
		id, err := serviceIDForDedicated(client, c.Param("service_name"))
		if err != nil {
			respondOVHError(c, err)
			return
		}
		options, err := listRenewalOptions(c.Request.Context(), client, id)
		if err != nil {
			respondOVHError(c, err)
			return
		}
		out := make([]gin.H, 0, len(options))
		for _, option := range options {
			if option.ServiceID <= 0 || option.ServiceID == id || (option.ParentServiceID != 0 && option.ParentServiceID != id) {
				continue
			}
			out = append(out, gin.H{
				"id": strconv.FormatInt(option.ServiceID, 10), "name": option.Resource.Product.Name,
				"description": option.Resource.Product.Description, "mode": option.mode(),
				"canEnableAutoRenewal": option.canEnableAutoRenewal(),
			})
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "options": out})
	}
}

func EnableOptionAutoRenewal(state *app.State) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("option_id"), 10, 64)
		var body struct {
			Confirm bool `json:"confirm"`
		}
		if err != nil || id <= 0 || c.ShouldBindJSON(&body) != nil || !body.Confirm || c.Query("account") == "" {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "code": "OPTION_RENEWAL_INVALID", "error": "请明确选择账户和附加服务，并确认开启自动续费"})
			return
		}
		client, err := ovhClientFor(state, c)
		if err != nil {
			noOVHResp(c)
			return
		}
		svc := c.Param("service_name")
		parentID, err := serviceIDForDedicated(client, svc)
		if err != nil {
			respondOVHError(c, err)
			return
		}
		ctx := c.Request.Context()
		options, err := listRenewalOptions(ctx, client, parentID)
		if err != nil {
			respondOVHError(c, err)
			return
		}
		belongs := func(s renewalOptionService) bool {
			return id != parentID && s.ServiceID == id && (s.ParentServiceID == 0 || s.ParentServiceID == parentID)
		}
		if !slices.ContainsFunc(options, belongs) {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "code": "OPTION_RENEWAL_NOT_FOUND", "error": "该项目不在当前服务器的附加服务列表内"})
			return
		}
		path := fmt.Sprintf("/services/%d", id)
		var option renewalOptionService
		if err := client.GetWithContext(ctx, path, &option); err != nil {
			respondOVHError(c, err)
			return
		}
		if !belongs(option) || option.ParentServiceID != parentID {
			c.JSON(http.StatusNotFound, gin.H{"success": false, "code": "OPTION_RENEWAL_NOT_FOUND", "error": "无法确认该项目属于当前服务器"})
			return
		}
		if option.mode() == "automatic" {
			c.JSON(http.StatusOK, gin.H{"success": true, "verified": true})
			return
		}
		if !option.canEnableAutoRenewal() {
			c.JSON(http.StatusConflict, gin.H{"success": false, "code": "RENEWAL_MODE_UNAVAILABLE", "error": "OVH 当前未允许该服务开启自动续费"})
			return
		}
		if err := client.PutWithContext(ctx, path, gin.H{"renew": gin.H{"mode": "automatic"}}, nil); err != nil {
			respondOVHError(c, err)
			return
		}
		var updated renewalOptionService
		err = client.GetWithContext(ctx, path, &updated)
		verified := err == nil && updated.ServiceID == id && updated.ParentServiceID == parentID && updated.mode() == "automatic"
		if state != nil && state.Logger != nil {
			state.Logger.Info(fmt.Sprintf("已为服务器 %s 附加服务 #%d 开启自动续费 (verified=%v)", svc, id, verified), "server_control")
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "verified": verified})
	}
}
