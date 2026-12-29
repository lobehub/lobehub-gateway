package gateway

import (
	"encoding/json"
	"slices"
)

type DeviceAttachment struct {
	Architecture  string `json:"architecture,omitempty"`
	Authenticated bool   `json:"authenticated"`
	Channel       string `json:"channel,omitempty"`
	ConnectedAt   int64  `json:"connectedAt"`
	ConnectionID  string `json:"connectionId"`
	DeviceID      string `json:"deviceId"`
	Hostname      string `json:"hostname"`
	LastHeartbeat int64  `json:"lastHeartbeat"`
	Platform      string `json:"platform"`
}

type DeviceConnection struct {
	Channel      string `json:"channel,omitempty"`
	ConnectedAt  int64  `json:"connectedAt"`
	ConnectionID string `json:"connectionId"`
}

type GatewayDevice struct {
	Architecture string             `json:"architecture,omitempty"`
	Channels     []DeviceConnection `json:"channels"`
	ConnectedAt  int64              `json:"connectedAt"`
	DeviceID     string             `json:"deviceId"`
	Hostname     string             `json:"hostname"`
	Platform     string             `json:"platform"`
}

type authMessage struct {
	ServerURL string `json:"serverUrl,omitempty"`
	Token     string `json:"token"`
	TokenType string `json:"tokenType,omitempty"`
	Type      string `json:"type"`
}

type rpcEnvelope struct {
	OperationID string          `json:"operationId,omitempty"`
	Reason      string          `json:"reason,omitempty"`
	RequestID   string          `json:"requestId,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Status      string          `json:"status,omitempty"`
	Type        string          `json:"type"`
}

type clientKinds []string

// A nonempty filter with only unknown entries must match no clients.
func (k *clientKinds) UnmarshalJSON(raw []byte) error {
	var values []any
	if json.Unmarshal(raw, &values) != nil || len(values) == 0 {
		return nil
	}
	*k = clientKinds{}
	for _, v := range values {
		if v == "cli" || v == "desktop" {
			*k = append(*k, v.(string))
		}
	}
	return nil
}

func (k clientKinds) matches(channel string) bool {
	if k == nil {
		return true
	}
	switch channel {
	case "desktop-dev":
		channel = "desktop"
	case "cli-dev":
		channel = "cli"
	}
	return slices.Contains(k, channel)
}

type deviceHTTPBody struct {
	ClientKinds      clientKinds     `json:"clientKinds"`
	ConnectionID     string          `json:"connectionId"`
	RecoveryWindowMS *float64        `json:"recoveryWindowMs"`
	Completion       json.RawMessage `json:"completion"`
	AgentType        string          `json:"agentType,omitempty"`
	API              json.RawMessage `json:"api,omitempty"`
	CWD              string          `json:"cwd,omitempty"`
	DeviceID         string          `json:"deviceId,omitempty"`
	JWT              string          `json:"jwt,omitempty"`
	Method           string          `json:"method,omitempty"`
	OperationID      string          `json:"operationId,omitempty"`
	Params           json.RawMessage `json:"params,omitempty"`
	Prompt           string          `json:"prompt,omitempty"`
	ResumeSessionID  string          `json:"resumeSessionId,omitempty"`
	Since            json.RawMessage `json:"since,omitempty"`
	SystemContext    string          `json:"systemContext,omitempty"`
	Timeout          int             `json:"timeout,omitempty"`
	ToolCall         json.RawMessage `json:"toolCall,omitempty"`
	TopicID          string          `json:"topicId,omitempty"`
	UserID           string          `json:"userId"`

	// rawPayload preserves the original HTTP request body so handlers that need
	// verbatim forwarding (e.g. agent run) can mirror the upstream TypeScript
	// `...runParams` spread without enumerating every optional field. Populated
	// by withServiceAuth; not serialized.
	rawPayload json.RawMessage `json:"-"`
}
