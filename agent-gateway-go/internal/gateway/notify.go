package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
)

var userTopic = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

func (s *Server) handleNotify(w http.ResponseWriter, r *http.Request) {
	var body struct {
		UserIDs   []string        `json:"userIds"`
		ChannelID any             `json:"channelId"`
		Topic     any             `json:"topic"`
		Version   any             `json:"version"`
		Message   json.RawMessage `json:"message"`
	}
	channel := r.URL.Path == "/api/channels/notify"
	raw, err := io.ReadAll(r.Body)
	valid := err == nil && json.Unmarshal(raw, &body) == nil && body.UserIDs != nil && !slices.Contains(body.UserIDs, "")
	event := map[string]any{}
	if channel {
		id, _ := body.ChannelID.(string)
		if !valid || id == "" {
			writeText(w, 400, "Expected { channelId, userIds }")
			return
		}
		event["type"] = "channel_changed"
		event["channelId"] = id
		if v, ok := body.Version.(float64); ok && v >= 0 && v < 1<<53 && v == math.Trunc(v) {
			event["version"] = v
		}
		var preview bytes.Buffer
		if len(body.Message) > 0 && body.Message[0] == '{' && json.Compact(&preview, body.Message) == nil && preview.Len() <= 4096 {
			event["message"] = json.RawMessage(preview.Bytes())
		}
	} else {
		topic, _ := body.Topic.(string)
		if !valid || !userTopic.MatchString(topic) {
			writeText(w, 400, "Expected { topic, userIds }")
			return
		}
		event["type"] = "user_changed"
		event["topic"] = topic
	}
	if len(body.UserIDs) > 500 {
		writeText(w, 400, "At most 500 userIds per request")
		return
	}
	recipients := map[string]bool{}
	for _, id := range body.UserIDs {
		recipients[id] = true
	}
	// One pass over the active hubs, independent of operation subscriptions.
	s.v2Mu.RLock()
	for conn := range s.v2Connections {
		if recipients[conn.userID] {
			go conn.writeJSONOrClose(event)
		}
	}
	s.v2Mu.RUnlock()
	writeJSON(w, http.StatusAccepted, map[string]int{"accepted": len(recipients)})
}
