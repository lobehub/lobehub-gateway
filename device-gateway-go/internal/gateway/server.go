package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	defaultAuthTimeout          = 10 * time.Second
	defaultHeartbeatTimeout     = 90 * time.Second
	agentRunStaleHeartbeat      = 65 * time.Second
	defaultToolCallTimeout      = 30 * time.Second
	minToolCallTimeout          = 5 * time.Second
	toolCallRecoveryWindow      = 45 * time.Second
	defaultSystemInfoTimeout    = 10 * time.Second
	defaultDeviceRPCTimeout     = 10 * time.Second
	defaultDeviceMessageTimeout = 30 * time.Second
	defaultAgentRunTimeout      = 10 * time.Second
)

type Server struct {
	auth             *authResolver
	authTimeout      time.Duration
	cfg              Config
	heartbeatTimeout time.Duration
	hubs             map[string]*hub
	hubsMu           sync.Mutex
	metrics          *metricStore
}

func NewServer(cfg Config) *Server {
	return &Server{
		auth:             newAuthResolver(cfg),
		authTimeout:      defaultAuthTimeout,
		cfg:              cfg,
		heartbeatTimeout: defaultHeartbeatTimeout,
		hubs:             map[string]*hub{},
		metrics:          newMetricStore(),
	}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("OK"))
	})
	mux.HandleFunc("GET /ws", s.handleWebSocket)
	mux.HandleFunc("/api/device/", s.withServiceAuth(s.handleDeviceAPI))
	return mux
}

func (s *Server) hub(userID string) *hub {
	s.hubsMu.Lock()
	defer s.hubsMu.Unlock()
	if existing := s.hubs[userID]; existing != nil {
		return existing
	}
	h := newHub(userID)
	h.heartbeatTimeout = s.heartbeatTimeout
	s.hubs[userID] = h
	return h
}

func (s *Server) withServiceAuth(next func(http.ResponseWriter, *http.Request, deviceHTTPBody)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.ServiceToken == "" || r.Header.Get("Authorization") != "Bearer "+s.cfg.ServiceToken {
			writeText(w, http.StatusUnauthorized, "Unauthorized")
			return
		}

		payload, err := io.ReadAll(r.Body)
		if err != nil {
			writeText(w, http.StatusBadRequest, err.Error())
			return
		}
		var body deviceHTTPBody
		if len(payload) > 0 {
			if err := json.Unmarshal(payload, &body); err != nil {
				writeText(w, http.StatusBadRequest, err.Error())
				return
			}
			body.rawPayload = payload
		}
		if body.UserID == "" {
			writeText(w, http.StatusBadRequest, "Missing userId")
			return
		}
		next(w, r, body)
	}
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("userId")
	if userID == "" {
		writeText(w, http.StatusBadRequest, "Missing userId")
		return
	}

	ws, err := upgradeWebSocket(w, r)
	if err != nil {
		return
	}

	now := time.Now().UnixMilli()
	h := s.hub(userID)
	arch := []rune(strings.TrimSpace(r.URL.Query().Get("architecture")))
	conn := &connection{
		att: DeviceAttachment{
			Authenticated: false,
			Architecture:  string(arch[:min(len(arch), 20)]),
			Channel:       r.URL.Query().Get("channel"),
			ConnectedAt:   now,
			ConnectionID:  defaultString(r.URL.Query().Get("connectionId"), defaultString(r.URL.Query().Get("deviceId"), "unknown")),
			DeviceID:      defaultString(r.URL.Query().Get("deviceId"), "unknown"),
			Hostname:      r.URL.Query().Get("hostname"),
			LastHeartbeat: now,
			Platform:      r.URL.Query().Get("platform"),
		},
		authTimeout: s.authTimeout,
		hub:         h,
		metrics:     s.metrics,
		ws:          ws,
	}
	h.register(conn)
	conn.startAuthTimer()
	go conn.readLoop(s.auth, s.heartbeatTimeout)
}

func (s *Server) handleDeviceAPI(w http.ResponseWriter, r *http.Request, body deviceHTTPBody) {
	switch r.URL.Path {
	case "/api/device/status":
		s.handleStatus(w, r, body)
	case "/api/device/devices":
		s.handleDevices(w, r, body)
	case "/api/device/message-api":
		if r.Method == http.MethodPost {
			s.handleMessageAPI(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	case "/api/device/tool-call":
		if r.Method == http.MethodPost {
			s.handleToolCall(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	case "/api/device/system-info":
		if r.Method == http.MethodPost {
			s.handleSystemInfo(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	case "/api/device/metrics":
		if r.Method == http.MethodPost {
			s.handleMetrics(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	case "/api/device/rpc":
		if r.Method == http.MethodPost {
			s.handleRPC(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	case "/api/device/agent/run":
		if r.Method == http.MethodPost {
			s.handleAgentRun(w, r, body)
			return
		}
		writeText(w, http.StatusNotFound, "404 page not found")
	default:
		writeText(w, http.StatusNotFound, "404 page not found")
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	count := s.hub(body.UserID).deviceCount()
	writeJSON(w, http.StatusOK, map[string]any{"deviceCount": count, "online": count > 0})
}

func (s *Server) handleDevices(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	writeJSON(w, http.StatusOK, map[string]any{"devices": s.hub(body.UserID).devices()})
}

func (s *Server) handleToolCall(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	h := s.hub(body.UserID)
	timeout := normalizeToolCallTimeout(body.Timeout)
	recovery := body.recoveryWindow()
	// Recovery can outlast the HTTP server's default write timeout.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout + recovery + 5*time.Second))
	requestID := randomID()

	request := map[string]any{
		"requestId": requestID,
		"timeout":   int(timeout / time.Millisecond),
		"toolCall":  json.RawMessage(body.ToolCall),
		"type":      "tool_call_request",
	}
	if body.OperationID != "" {
		request["operationId"] = body.OperationID
	}

	msg, status := h.dispatchToolCall(body, requestID, timeout, recovery, request)
	switch status {
	case dispatchOK:
		writeMergedResult(w, http.StatusOK, true, msg.Result)
	case dispatchTimeout:
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"content": "工具调用超时（" + formatSeconds(timeout) + "s）", "error": "TIMEOUT", "success": false})
	case dispatchOffline:
		if _, failure := h.target(body.DeviceID, body.ClientKinds, "", false); failure["error"] == "NO_CAPABLE_CONNECTION" {
			failure["content"] = "设备上没有能处理此请求的客户端"
			writeJSON(w, 503, failure)
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"content": "桌面设备不在线", "error": "DEVICE_OFFLINE", "success": false})
	}
}

func (s *Server) handleSystemInfo(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	h := s.hub(body.UserID)
	target, failure := h.target(body.DeviceID, body.ClientKinds, "", false)
	if target == nil {
		writeJSON(w, http.StatusServiceUnavailable, failure)
		return
	}
	timeout := timeoutOrDefault(body.Timeout, defaultSystemInfoTimeout)
	requestID := randomID()

	msg, status := h.dispatch(target, requestID, timeout, map[string]any{"requestId": requestID, "type": "system_info_request"})
	switch status {
	case dispatchOK:
		writeMergedResult(w, http.StatusOK, true, msg.Result)
	case dispatchTimeout:
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "TIMEOUT", "success": false})
	case dispatchOffline:
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "DEVICE_OFFLINE", "success": false})
	}
}

func (s *Server) handleRPC(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	if strings.TrimSpace(body.Method) == "" {
		writeText(w, http.StatusBadRequest, "Missing method")
		return
	}
	h := s.hub(body.UserID)
	target, failure := h.target(body.DeviceID, body.ClientKinds, body.ConnectionID, false)
	if target == nil {
		writeJSON(w, http.StatusServiceUnavailable, failure)
		return
	}
	timeout := timeoutOrDefault(body.Timeout, defaultDeviceRPCTimeout)
	requestID := randomID()

	request := map[string]any{
		"method":    body.Method,
		"requestId": requestID,
		"timeout":   int(timeout / time.Millisecond),
		"type":      "rpc_request",
	}
	if len(body.Params) > 0 {
		request["params"] = json.RawMessage(body.Params)
	}

	msg, status := h.dispatch(target, requestID, timeout, request)
	switch status {
	case dispatchOK:
		var result map[string]json.RawMessage
		if json.Unmarshal(msg.Result, &result) != nil || result == nil {
			result = map[string]json.RawMessage{}
		}
		client := map[string]string{"connectionId": target.att.ConnectionID}
		if target.att.Channel != "" {
			client["channel"] = target.att.Channel
		}
		result["client"], _ = json.Marshal(client)
		writeJSON(w, http.StatusOK, result)
	case dispatchTimeout:
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "TIMEOUT", "success": false})
	case dispatchOffline:
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "DEVICE_OFFLINE", "success": false})
	}
}

func (s *Server) handleMessageAPI(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	h := s.hub(body.UserID)
	target, failure := h.target(body.DeviceID, body.ClientKinds, "", false)
	if target == nil {
		if failure["error"] == "DEVICE_OFFLINE" {
			failure["content"] = "桌面设备不在线"
		}
		writeJSON(w, http.StatusServiceUnavailable, failure)
		return
	}
	timeout := timeoutOrDefault(body.Timeout, defaultDeviceMessageTimeout)
	requestID := randomID()

	request := map[string]any{
		"requestId": requestID,
		"type":      "message_api_request",
	}
	if len(body.API) > 0 {
		request["api"] = json.RawMessage(body.API)
	}

	msg, status := h.dispatch(target, requestID, timeout, request)
	switch status {
	case dispatchOK:
		writeMergedResult(w, http.StatusOK, true, msg.Result)
	case dispatchTimeout:
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"content": "消息 API 调用超时（" + formatSeconds(timeout) + "s）", "error": "TIMEOUT", "success": false})
	case dispatchOffline:
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"content": "桌面设备不在线", "error": "DEVICE_OFFLINE", "success": false})
	}
}

func (s *Server) handleAgentRun(w http.ResponseWriter, _ *http.Request, body deviceHTTPBody) {
	if strings.TrimSpace(body.OperationID) == "" {
		writeText(w, http.StatusBadRequest, "Missing operationId")
		return
	}
	h := s.hub(body.UserID)
	target, failure := h.target(body.DeviceID, body.ClientKinds, "", true)
	if target == nil {
		writeJSON(w, http.StatusServiceUnavailable, failure)
		return
	}
	timeout := timeoutOrDefault(body.Timeout, defaultAgentRunTimeout)
	key := body.OperationID

	// Forward the request body verbatim minus clientKinds/deviceId/timeout, mirroring the
	// upstream TypeScript `const { clientKinds, deviceId, timeout, ...runParams } = body;
	// ws.send({ type: 'agent_run_request', ...runParams })` spread. Every
	// optional field (args, imageList, assistantMessageId, ingestWorkspaceId,
	// resumeFallbackSystemContext, workspaceId, ...) and future additions
	// reaches the device without per-field plumbing. Empty values are
	// preserved so device-side `if (msg.args)` vs `if (msg.args?.length)`
	// branches match the upstream behavior.
	msg, err := agentRunRequestPayload(body.rawPayload)
	if err != nil {
		writeText(w, http.StatusBadRequest, err.Error())
		return
	}

	result, status := h.dispatch(target, key, timeout, msg)
	switch status {
	case dispatchOK:
		if result.Status == "rejected" {
			errorText := defaultString(result.Reason, "DEVICE_REJECTED")
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": errorText, "success": false})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"success": true})
	case dispatchTimeout:
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "TIMEOUT", "success": false})
	case dispatchOffline:
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "DEVICE_OFFLINE", "success": false})
	}
}

// agentRunRequestPayload builds the `agent_run_request` WebSocket payload by
// forwarding every field of the HTTP request body except `clientKinds`, `deviceId` and
// `timeout`, then injecting `type: "agent_run_request"`. Field values are kept
// as raw JSON so empty arrays/objects and nulls survive verbatim, matching the
// upstream spread semantics.
func agentRunRequestPayload(raw json.RawMessage) (map[string]any, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	delete(fields, "clientKinds")
	delete(fields, "deviceId")
	delete(fields, "timeout")

	msg := map[string]any{"type": "agent_run_request"}
	for k, v := range fields {
		msg[k] = v
	}
	return msg, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeText(w http.ResponseWriter, status int, value string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(value))
}

func writeMergedResult(w http.ResponseWriter, status int, success bool, result json.RawMessage) {
	merged := map[string]any{"success": success}
	if len(result) > 0 {
		var resultMap map[string]any
		if err := json.Unmarshal(result, &resultMap); err == nil {
			for k, v := range resultMap {
				merged[k] = v
			}
		}
	}
	writeJSON(w, status, merged)
}

func (b deviceHTTPBody) recoveryWindow() time.Duration {
	if ms := b.RecoveryWindowMS; ms != nil {
		return time.Duration(max(0, min(*ms, float64(toolCallRecoveryWindow.Milliseconds())))) * time.Millisecond
	}
	var tool struct {
		APIName string `json:"apiName"`
	}
	if json.Unmarshal(b.ToolCall, &tool) == nil && (tool.APIName == "cancelHeteroTask" || tool.APIName == "cancelNativeOperation") {
		return 0
	}
	return toolCallRecoveryWindow
}

func timeoutOrDefault(ms int, fallback time.Duration) time.Duration {
	if ms <= 0 {
		return fallback
	}
	return time.Duration(ms) * time.Millisecond
}

func normalizeToolCallTimeout(ms int) time.Duration {
	timeout := timeoutOrDefault(ms, defaultToolCallTimeout)
	if timeout < minToolCallTimeout {
		return minToolCallTimeout
	}
	return timeout
}

func randomID() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return time.Now().Format(time.RFC3339Nano)
	}
	return hex.EncodeToString(buf)
}

func defaultString(value string, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func formatSeconds(d time.Duration) string {
	seconds := d.Seconds()
	text := strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.3f", seconds), "0"), ".")
	return text
}
