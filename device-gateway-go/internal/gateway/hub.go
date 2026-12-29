package gateway

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var errUserIDMismatch = errors.New("userId mismatch")

type pendingRequest struct {
	target  *connection
	resolve func(rpcEnvelope)
	timer   *time.Timer
	retry   func(*connection)
}

type dispatchStatus int

const (
	dispatchOK dispatchStatus = iota
	dispatchTimeout
	dispatchOffline
)

type hub struct {
	completions      map[completionID]*registration
	heartbeatTimeout time.Duration
	connections      map[string]*connection
	pending          map[string]*pendingRequest
	mu               sync.RWMutex
	userID           string
}

func newHub(userID string) *hub {
	return &hub{
		completions:      make(map[completionID]*registration),
		heartbeatTimeout: defaultHeartbeatTimeout,
		connections:      map[string]*connection{},
		pending:          map[string]*pendingRequest{},
		userID:           userID,
	}
}

func (h *hub) register(conn *connection) {
	h.mu.Lock()
	old := h.connections[conn.att.ConnectionID]
	h.connections[conn.att.ConnectionID] = conn
	h.mu.Unlock()

	if old != nil && old != conn {
		old.close(wsCloseNormal, "Replaced by new connection")
	}
}

func (h *hub) remove(conn *connection) {
	h.mu.Lock()
	if current := h.connections[conn.att.ConnectionID]; current == conn {
		delete(h.connections, conn.att.ConnectionID)
	}
	h.mu.Unlock()
	if conn.heartbeatTimer != nil {
		conn.heartbeatTimer.Stop()
	}
}

func (h *hub) markAuthenticated(conn *connection) {
	h.mu.Lock()
	conn.att.Authenticated = true
	conn.att.LastHeartbeat = time.Now().UnixMilli()
	h.mu.Unlock()
}

func (h *hub) recordHeartbeat(conn *connection) {
	h.mu.Lock()
	conn.att.LastHeartbeat = time.Now().UnixMilli()
	h.mu.Unlock()
}

func (h *hub) isAuthenticated(conn *connection) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return conn.att.Authenticated
}

func (h *hub) liveDevice(c *connection, now int64) bool {
	return c.att.Authenticated && c.att.Channel != "stream-viewer" && c.att.Channel != "stream-host" && now-c.att.LastHeartbeat <= h.heartbeatTimeout.Milliseconds()
}

func (h *hub) deviceCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := time.Now().UnixMilli()
	ids := map[string]struct{}{}
	for _, conn := range h.connections {
		if h.liveDevice(conn, now) {
			ids[conn.att.DeviceID] = struct{}{}
		}
	}
	return len(ids)
}

func (h *hub) devices() []GatewayDevice {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := time.Now().UnixMilli()
	byDevice := map[string]*GatewayDevice{}
	for _, conn := range h.connections {
		if !h.liveDevice(conn, now) {
			continue
		}
		channel := DeviceConnection{
			Channel:      conn.att.Channel,
			ConnectedAt:  conn.att.ConnectedAt,
			ConnectionID: conn.att.ConnectionID,
		}
		device := byDevice[conn.att.DeviceID]
		if device == nil {
			byDevice[conn.att.DeviceID] = &GatewayDevice{
				Channels:     []DeviceConnection{channel},
				Architecture: conn.att.Architecture,
				ConnectedAt:  conn.att.ConnectedAt,
				DeviceID:     conn.att.DeviceID,
				Hostname:     conn.att.Hostname,
				Platform:     conn.att.Platform,
			}
			continue
		}
		if conn.att.Architecture != "" && (device.Architecture == "" || conn.att.ConnectedAt > device.ConnectedAt) {
			device.Architecture = conn.att.Architecture
		}
		device.Channels = append(device.Channels, channel)
		if conn.att.ConnectedAt > device.ConnectedAt {
			device.ConnectedAt = conn.att.ConnectedAt
			device.Hostname = conn.att.Hostname
			device.Platform = conn.att.Platform
		}
	}
	devices := make([]GatewayDevice, 0, len(byDevice))
	for _, device := range byDevice {
		sort.SliceStable(device.Channels, func(i, j int) bool {
			return device.Channels[i].ConnectedAt > device.Channels[j].ConnectedAt
		})
		devices = append(devices, *device)
	}
	sort.SliceStable(devices, func(i, j int) bool {
		return devices[i].ConnectedAt > devices[j].ConnectedAt
	})
	return devices
}

// Select and diagnose against the same heartbeat snapshot.
func (h *hub) target(deviceID string, kinds clientKinds, connectionID string, agentRun bool) (*connection, map[string]any) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := time.Now().UnixMilli()
	var best *connection
	var channels []any
	online := false
	for _, c := range h.connections {
		if !h.liveDevice(c, now) {
			continue
		}
		online = true
		if deviceID != "" && deviceID != c.att.DeviceID {
			continue
		}
		if c.att.Channel == "" {
			channels = append(channels, nil)
		} else {
			channels = append(channels, c.att.Channel)
		}
		if (connectionID != "" && connectionID != c.att.ConnectionID) || !kinds.matches(c.att.Channel) {
			continue
		}
		if best == nil || byDispatchPriority(c.att, best.att) < 0 {
			best = c
		}
	}
	if best != nil && (!agentRun || now-best.att.LastHeartbeat <= agentRunStaleHeartbeat.Milliseconds()) {
		return best, nil
	}
	failure := map[string]any{"success": false, "error": "DEVICE_OFFLINE"}
	switch {
	case !online || best != nil:
	case len(channels) == 0:
		failure["error"] = "DEVICE_NOT_FOUND"
	case connectionID != "":
		failure["error"] = "CONNECTION_OFFLINE"
	default:
		failure["error"] = "NO_CAPABLE_CONNECTION"
		failure["channels"] = channels
		failure["clientKinds"] = kinds
	}
	return nil, failure
}

func byDispatchPriority(a DeviceAttachment, b DeviceAttachment) int {
	if byChannel := channelRank(a.Channel) - channelRank(b.Channel); byChannel != 0 {
		return byChannel
	}
	if a.ConnectedAt > b.ConnectedAt {
		return -1
	}
	if a.ConnectedAt < b.ConnectedAt {
		return 1
	}
	return 0
}

func channelRank(channel string) int {
	switch channel {
	case "cli":
		return 0
	case "cli-dev":
		return 1
	case "desktop":
		return 2
	case "desktop-dev":
		return 3
	default:
		return 4
	}
}

func (h *hub) setPending(target *connection, key string, timeout time.Duration, resolve func(rpcEnvelope), onTimeout func()) {
	p := &pendingRequest{target: target, resolve: resolve}
	h.mu.Lock()
	p.timer = time.AfterFunc(timeout, func() {
		h.mu.Lock()
		if h.pending[key] != p {
			h.mu.Unlock()
			return
		}
		delete(h.pending, key)
		h.mu.Unlock()
		onTimeout()
	})
	h.pending[key] = p
	h.mu.Unlock()
}

func (h *hub) clearPending(key string) {
	h.mu.Lock()
	pending, ok := h.pending[key]
	if ok {
		delete(h.pending, key)
	}
	h.mu.Unlock()
	if ok {
		pending.timer.Stop()
	}
}

func (h *hub) resolvePending(source *connection, msg rpcEnvelope) {
	key := msg.RequestID
	if key == "" {
		key = msg.OperationID
	}
	if key == "" {
		return
	}
	h.mu.Lock()
	pending := h.pending[key]
	if pending == nil || pending.target != source {
		h.mu.Unlock()
		return
	}
	delete(h.pending, key)
	h.mu.Unlock()
	pending.timer.Stop()
	pending.resolve(msg)
}

func (h *hub) dispatch(target *connection, key string, timeout time.Duration, payload map[string]any) (rpcEnvelope, dispatchStatus) {
	resultCh := make(chan rpcEnvelope, 1)
	timeoutCh := make(chan struct{}, 1)
	h.setPending(target, key, timeout, func(msg rpcEnvelope) { resultCh <- msg }, func() { timeoutCh <- struct{}{} })
	if err := target.writeJSON(payload); err != nil {
		h.clearPending(key)
		return rpcEnvelope{}, dispatchOffline
	}
	select {
	case msg := <-resultCh:
		return msg, dispatchOK
	case <-timeoutCh:
		return rpcEnvelope{}, dispatchTimeout
	}
}

// Retry only the selected physical device and installation, using the same request ID.
func (h *hub) retryPending(conn *connection) {
	h.mu.RLock()
	retries := make([]func(*connection), 0)
	for _, p := range h.pending {
		if p.retry != nil {
			retries = append(retries, p.retry)
		}
	}
	h.mu.RUnlock()
	for _, retry := range retries {
		retry(conn)
	}
}

func (h *hub) dispatchToolCall(body deviceHTTPBody, key string, timeout, recovery time.Duration, payload map[string]any) (rpcEnvelope, dispatchStatus) {
	result := make(chan rpcEnvelope, 1)
	expired := make(chan struct{}, 1)
	var mu sync.Mutex
	var bound *connection
	attempts := 0
	delivered := false
	finished := false
	defer func() { mu.Lock(); finished = true; mu.Unlock() }()
	retry := func(trigger *connection) {
		mu.Lock()
		defer mu.Unlock()
		if finished || attempts >= 4 {
			return
		}
		if bound != nil && trigger != nil && (trigger.att.DeviceID != bound.att.DeviceID || trigger.att.ConnectionID != bound.att.ConnectionID) {
			return
		}
		deviceID, id := body.DeviceID, ""
		if bound != nil {
			deviceID, id = bound.att.DeviceID, bound.att.ConnectionID
		}
		target, _ := h.target(deviceID, body.ClientKinds, id, false)
		if target == nil {
			return
		}
		h.mu.Lock()
		pending := h.pending[key]
		if pending == nil {
			h.mu.Unlock()
			return
		}
		pending.target = target
		h.mu.Unlock()
		if bound == nil {
			bound = target
			if toolID := h.registerCompletion(body, target.att.DeviceID); toolID != "" {
				payload["completion"] = map[string]string{"toolCallId": toolID}
			}
		}
		attempts++
		if target.writeJSON(payload) == nil {
			delivered = true
		}
	}
	h.setPending(nil, key, timeout+recovery, func(msg rpcEnvelope) { result <- msg }, func() { expired <- struct{}{} })
	h.mu.Lock()
	p, ok := h.pending[key]
	if ok && recovery > 0 {
		p.retry = retry
	}
	h.mu.Unlock()
	retry(nil)
	if recovery == 0 && !delivered {
		h.clearPending(key)
		return rpcEnvelope{}, dispatchOffline
	}
	select {
	case msg := <-result:
		return msg, dispatchOK
	case <-expired:
		mu.Lock()
		defer mu.Unlock()
		if delivered {
			return rpcEnvelope{}, dispatchTimeout
		}
		return rpcEnvelope{}, dispatchOffline
	}
}
