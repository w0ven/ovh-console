package handlers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestServerOptionAutoRenewal(t *testing.T) {
	st, _, _ := supportFixture(t)
	client, err := st.OVH.ClientFor("us")
	if err != nil {
		t.Fatal(err)
	}
	const manual = `{"serviceId":42,"parentServiceId":123,"resource":{"product":{"name":"ram-128g"}},"billing":{"lifecycle":{"current":{"pendingActions":[],"terminationDate":""}},"renew":{"capacities":{"mode":["automatic","manual"]},"current":{"mode":"manual","period":null}}}}`
	const missingLifecycle = `{"serviceId":44,"parentServiceId":123,"resource":{"product":{"name":"disk-nvme"}},"billing":{"renew":{"capacities":{"mode":["automatic","manual"]},"current":{"mode":"manual","period":null}}}}`
	const nullLifecycle = `{"serviceId":45,"parentServiceId":123,"resource":{"product":{"name":"bw-1g"}},"billing":{"lifecycle":null,"renew":{"capacities":{"mode":["automatic","manual"]},"current":{"mode":"manual","period":null}}}}`
	const unknown = `{"serviceId":43,"parentServiceId":123,"billing":{"renew":null}}`
	automatic := strings.Replace(manual, `"current":{"mode":"manual"`, `"current":{"mode":"automatic"`, 1)
	var writes int
	var applyUpdate bool
	readBack := manual
	client.Client.Transport = queuePreorderTransport(func(req *http.Request) (*http.Response, error) {
		path := strings.TrimPrefix(req.URL.Path, "/1.0")
		body, status := "null", http.StatusOK
		switch req.Method + " " + path {
		case "GET /auth/time":
			body = fmt.Sprint(time.Now().Unix())
		case "GET /dedicated/server/fixture/serviceInfos":
			body = `{"serviceId":123}`
		case "GET /services/123/options":
			body = `[` + manual + `,` + unknown + `,` + missingLifecycle + `,` + nullLifecycle + `]`
		case "GET /services/42":
			body = readBack
		case "GET /services/43":
			body = unknown
		case "GET /services/44":
			body = missingLifecycle
		case "GET /services/45":
			body = nullLifecycle
		case "PUT /services/42":
			writes++
			var payload map[string]any
			if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			renew, _ := payload["renew"].(map[string]any)
			if len(payload) != 1 || len(renew) != 1 || renew["mode"] != "automatic" {
				t.Errorf("unexpected renewal payload: %+v", payload)
			}
			if applyUpdate {
				readBack = automatic
			}
		default:
			t.Errorf("unexpected request %s %s", req.Method, path)
			status = http.StatusNotFound
		}
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
	})
	r := gin.New()
	r.GET("/:service_name/options", GetRenewalOptions(st))
	r.PUT("/:service_name/options/:option_id", EnableOptionAutoRenewal(st))
	const base = "/fixture/options"
	const account = "?account=us"
	const confirmed = `{"confirm":true}`
	list := payRequest(r, "GET", base+account, "")
	var response struct {
		Options []struct {
			ID, Mode             string
			CanEnableAutoRenewal bool
		}
	}
	if err := json.Unmarshal(list.Body.Bytes(), &response); err != nil || list.Code != 200 || len(response.Options) != 4 {
		t.Fatalf("list: %d %s", list.Code, list.Body)
	}
	if a := response.Options[0]; a.ID != "42" || a.Mode != "manual" || !a.CanEnableAutoRenewal {
		t.Fatalf("explicit empty pendingActions option must allow enabling: %+v", a)
	}
	for _, idx := range []int{1, 2, 3} {
		if opt := response.Options[idx]; opt.CanEnableAutoRenewal {
			t.Fatalf("option with missing/null renew or lifecycle must NOT allow auto-renewal: %+v", opt)
		}
	}
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"/42" + account, `{}`, 400},
		{"/42", confirmed, 400},
		{"/123" + account, confirmed, 404},
		{"/99" + account, confirmed, 404},
		{"/43" + account, confirmed, 409},
		{"/44" + account, confirmed, 409}, // missing lifecycle -> 0 upstream writes
		{"/45" + account, confirmed, 409}, // lifecycle: null -> 0 upstream writes
	} {
		got := payRequest(r, "PUT", base+tc.path, tc.body)
		if got.Code != tc.status || writes != 0 {
			t.Fatalf("%s: got %d with %d writes: %s", tc.path, got.Code, writes, got.Body)
		}
	}
	readBack = strings.Replace(manual, `"parentServiceId":123`, `"parentServiceId":999`, 1)
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 404 || writes != 0 {
		t.Fatalf("cross-server write: %d %s", got.Code, got.Body)
	}
	// detail returns lifecycle: null even if list had empty pendingActions -> 0 upstream writes
	readBack = strings.Replace(manual, `"lifecycle":{"current":{"pendingActions":[],"terminationDate":""}}`, `"lifecycle":null`, 1)
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 409 || writes != 0 {
		t.Fatalf("detail null lifecycle: %d %s writes=%d", got.Code, got.Body, writes)
	}
	// detail returns pendingActions: null -> 0 upstream writes
	readBack = strings.Replace(manual, `"pendingActions":[]`, `"pendingActions":null`, 1)
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 409 || writes != 0 {
		t.Fatalf("detail null pendingActions: %d %s writes=%d", got.Code, got.Body, writes)
	}
	// scheduled termination -> 0 upstream writes
	readBack = strings.Replace(manual, `"pendingActions":[]`, `"pendingActions":["terminateAtExpirationDate"]`, 1)
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 409 || writes != 0 {
		t.Fatalf("scheduled termination: %d %s writes=%d", got.Code, got.Body, writes)
	}
	readBack = manual
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 200 || writes != 1 || !strings.Contains(got.Body.String(), `"verified":false`) {
		t.Fatalf("unconfirmed read-back: %d %s writes=%d", got.Code, got.Body, writes)
	}
	applyUpdate = true
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 200 || writes != 2 || !strings.Contains(got.Body.String(), `"verified":true`) {
		t.Fatalf("read-back after empty success: %d %s writes=%d", got.Code, got.Body, writes)
	}
	if got := payRequest(r, "PUT", base+"/42"+account, confirmed); got.Code != 200 || writes != 2 || !strings.Contains(got.Body.String(), `"verified":true`) {
		t.Fatalf("already updated: %d %s writes=%d", got.Code, got.Body, writes)
	}
}
