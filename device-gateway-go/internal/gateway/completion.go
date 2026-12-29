package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	minCompletionTTL = time.Minute
	maxCompletionTTL = 3 * time.Hour
	maxRegistrations = 200
)

type completionID struct {
	OperationID string `json:"operationId"`
	ToolCallID  string `json:"toolCallId"`
}

type registration struct {
	callback string
	device   string
	expires  time.Time
	inFlight bool
}

// Only the service can register a callback. Bind it before sending the first
// frame so even a result that arrives before the ordinary reply can be relayed.
func (h *hub) registerCompletion(body deviceHTTPBody, device string) string {
	var spec struct {
		CallbackURL string  `json:"callbackUrl"`
		ToolCallID  string  `json:"toolCallId"`
		TTL         float64 `json:"ttlMs"`
	}
	if body.OperationID == "" || json.Unmarshal(body.Completion, &spec) != nil || spec.ToolCallID == "" {
		return ""
	}
	u, err := url.Parse(spec.CallbackURL)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return ""
	}
	ttl := time.Duration(max(float64(minCompletionTTL.Milliseconds()), min(spec.TTL, float64(maxCompletionTTL.Milliseconds())))) * time.Millisecond
	id := completionID{body.OperationID, spec.ToolCallID}
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	for key, r := range h.completions {
		if !r.inFlight && !r.expires.After(now) {
			delete(h.completions, key)
		}
	}
	old := h.completions[id]
	if (old == nil && len(h.completions) >= maxRegistrations) || (old != nil && old.inFlight) {
		return ""
	}
	h.completions[id] = &registration{callback: spec.CallbackURL, device: device, expires: now.Add(ttl)}
	return id.ToolCallID
}

func (h *hub) claimCompletion(id completionID, device string) (*registration, string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.completions[id]
	switch {
	case id.OperationID == "" || id.ToolCallID == "":
		return nil, "invalid_completion"
	case r == nil:
		return nil, "not_registered"
	case r.inFlight:
		return nil, "in_flight"
	case !r.expires.After(time.Now()):
		delete(h.completions, id)
		return nil, "expired"
	case r.device != device:
		return nil, "device_mismatch"
	}
	r.inFlight = true
	return r, ""
}

var callbackClient = &http.Client{
	Timeout:       15 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (c *connection) handleCompletion(payload []byte, serviceToken string) {
	var msg struct {
		completionID
		Result json.RawMessage `json:"result,omitempty"`
	}
	_ = json.Unmarshal(payload, &msg)
	ack := func(status, reason string) {
		response := map[string]string{"operationId": msg.OperationID, "toolCallId": msg.ToolCallID, "type": "tool_call_completion_ack", "status": status}
		if reason != "" {
			response["reason"] = reason
		}
		_ = c.writeJSON(response)
	}
	h := c.hub
	reg, reason := h.claimCompletion(msg.completionID, c.att.DeviceID)
	if reg == nil {
		if reason == "in_flight" {
			ack("retry", reason)
		} else {
			ack("rejected", reason)
		}
		return
	}
	// Do not block the heartbeat or other RPC responses on callback I/O.
	go func() {
		body, _ := json.Marshal(map[string]any{"operationId": msg.OperationID, "toolCallId": msg.ToolCallID, "deviceId": c.att.DeviceID, "userId": h.userID, "result": msg.Result})
		status, reason := postCompletion(reg.callback, serviceToken, body)
		h.mu.Lock()
		if status == "retry" {
			reg.inFlight = false
		} else {
			delete(h.completions, msg.completionID)
		}
		h.mu.Unlock()
		ack(status, reason)
	}()
}

func postCompletion(endpoint, token string, body []byte) (string, string) {
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "rejected", "invalid_completion"
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := callbackClient.Do(req)
	if err != nil {
		return "retry", "network_error"
	}
	res.Body.Close()
	code := res.StatusCode
	if code >= 200 && code < 300 {
		return "delivered", ""
	}
	reason := "callback_" + strconv.Itoa(code)
	if code == 408 || code == 429 || code >= 500 {
		return "retry", reason
	}
	return "rejected", reason
}
