package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func connectDevice(t *testing.T, server, token, query string) *testWS {
	t.Helper()
	ws := dialTestWS(t, server, "/ws?userId=u1&"+query)
	t.Cleanup(ws.close)
	ws.sendJSON(t, map[string]any{"type": "auth", "token": token})
	assertWSJSON(t, ws, map[string]any{"type": "auth_success"})
	return ws
}

func TestClientRoutingAndHeartbeat(t *testing.T) {
	s, token := newTestDeviceServer(t)
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()
	cli := connectDevice(t, ts.URL, token, "deviceId=d&channel=cli&connectionId=c&architecture=arm64")
	desktop := connectDevice(t, ts.URL, token, "deviceId=d&channel=desktop-dev&connectionId=app")
	connectDevice(t, ts.URL, token, "deviceId=view&channel=stream-viewer")
	connectDevice(t, ts.URL, token, "deviceId=host&channel=stream-host")
	h := s.hub("u1")
	if devices := h.devices(); len(devices) != 1 || devices[0].Architecture != "arm64" {
		t.Fatal(devices)
	}
	for _, filter := range []string{`"clientKinds":["desktop"]`, `"connectionId":"app"`} {
		done := make(chan *http.Response, 1)
		go func() {
			done <- postJSON(t, ts.URL+"/api/device/rpc", "service-token", `{"userId":"u1","deviceId":"d","timeout":1000,"method":"test",`+filter+`}`)
		}()
		req := desktop.readJSON(t)
		desktop.sendJSON(t, map[string]any{"type": "rpc_response", "requestId": req["requestId"], "result": map[string]any{"success": true}})
		assertJSON(t, <-done, map[string]any{"success": true, "client": map[string]any{"connectionId": "app", "channel": "desktop-dev"}})
	}
	wsExpectNoMessage(t, cli, 20*time.Millisecond)
	for body, code := range map[string]string{
		`{"userId":"u1","method":"test","connectionId":"gone"}`:   "CONNECTION_OFFLINE",
		`{"userId":"u1","method":"test","clientKinds":["other"]}`: "NO_CAPABLE_CONNECTION",
	} {
		res := postJSON(t, ts.URL+"/api/device/rpc", "service-token", body)
		assertStatus(t, res, 503)
		var result map[string]any
		decodeJSON(t, res, &result)
		if result["error"] != code {
			t.Fatal(result)
		}
	}
	for _, age := range []time.Duration{70 * time.Second, 91 * time.Second} {
		h.mu.Lock()
		for _, c := range h.connections {
			c.att.LastHeartbeat = time.Now().Add(-age).UnixMilli()
		}
		h.mu.Unlock()
		if _, failure := h.target("d", nil, "", true); failure["error"] != "DEVICE_OFFLINE" {
			t.Fatal(failure)
		}
		if (len(h.devices()) > 0) != (age < 90*time.Second) {
			t.Fatal(age)
		}
	}
}

func TestToolCompletionCallback(t *testing.T) {
	s, token := newTestDeviceServer(t)
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()
	var calls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if json.NewDecoder(r.Body).Decode(&body) != nil || r.Header.Get("Authorization") != "Bearer service-token" || body["deviceId"] != "d" || body["userId"] != "u1" || body["operationId"] != "op" || body["toolCallId"] != "call" || body["result"] == nil {
			t.Errorf("bad callback: %v", body)
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(429)
			return
		}
		w.WriteHeader(204)
	}))
	defer backend.Close()
	d := connectDevice(t, ts.URL, token, "deviceId=d&channel=desktop")
	other := connectDevice(t, ts.URL, token, "deviceId=other&channel=cli")
	done := make(chan *http.Response, 1)
	go func() {
		done <- postJSON(t, ts.URL+"/api/device/tool-call", "service-token", fmt.Sprintf(`{"userId":"u1","operationId":"op","clientKinds":["desktop"],"completion":{"callbackUrl":%q,"toolCallId":"call","ttlMs":60000},"toolCall":{"apiName":"runCommand"}}`, backend.URL))
	}()
	req := d.readJSON(t)
	if fmt.Sprint(req["completion"]) != "map[toolCallId:call]" {
		t.Fatal(req)
	}
	d.sendJSON(t, map[string]any{"type": "tool_call_response", "requestId": req["requestId"], "result": map[string]any{"success": true}})
	assertJSON(t, <-done, map[string]any{"success": true})
	for _, test := range []struct {
		ws             *testWS
		status, reason string
	}{
		{other, "rejected", "device_mismatch"}, {d, "retry", "callback_429"}, {d, "delivered", ""}, {d, "rejected", "not_registered"},
	} {
		test.ws.sendJSON(t, map[string]any{"type": "tool_call_completion", "operationId": "op", "toolCallId": "call", "result": map[string]bool{"success": true}})
		ack := test.ws.readJSON(t)
		if ack["type"] != "tool_call_completion_ack" || ack["status"] != test.status || (test.reason != "" && ack["reason"] != test.reason) {
			t.Fatal(ack)
		}
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

func TestRecoveryWindow(t *testing.T) {
	for raw, ms := range map[string]int64{
		`{}`: 45000, `{"recoveryWindowMs":-1}`: 0, `{"recoveryWindowMs":80000}`: 45000,
		`{"toolCall":{"apiName":"cancelNativeOperation"}}`:                   0,
		`{"toolCall":{"apiName":"cancelHeteroTask"},"recoveryWindowMs":123}`: 123,
	} {
		var b deviceHTTPBody
		if json.Unmarshal([]byte(raw), &b) != nil || b.recoveryWindow().Milliseconds() != ms {
			t.Fatal(raw)
		}
	}
}
