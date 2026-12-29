package gateway

import (
	"testing"
	"time"
)

func TestNotifyUserHubs(t *testing.T) {
	_, ts, sign := newV2TestServer(t)
	defer ts.Close()
	a := dialV2(t, ts.URL, sign, "a")
	defer a.close()
	b := dialV2(t, ts.URL, sign, "b")
	defer b.close()
	a.readJSON(t)
	b.readJSON(t)
	channels := ts.URL + "/api/channels/notify"
	users := ts.URL + "/api/users/notify"
	ids := []string{"a", "a", "offline"}
	got := postJSONBody(t, channels, map[string]any{"channelId": "c", "userIds": ids, "message": map[string]string{"text": "hi"}, "version": 42}, 202)
	if got["accepted"] != float64(2) {
		t.Fatal(got)
	}
	if m := a.readJSON(t); m["type"] != "channel_changed" || m["message"] == nil || m["version"] != float64(42) || m["channelId"] != "c" {
		t.Fatal(m)
	}
	postJSON(t, channels, map[string]any{"channelId": "c", "userIds": ids, "message": []int{1}, "version": -1}, 202)
	if m := a.readJSON(t); m["message"] != nil || m["version"] != nil {
		t.Fatal(m)
	}
	postJSON(t, users, map[string]any{"topic": "contacts", "userIds": ids}, 202)
	if m := a.readJSON(t); m["type"] != "user_changed" || m["topic"] != "contacts" {
		t.Fatal(m)
	}
	postJSON(t, users, map[string]any{"topic": "BAD", "userIds": ids}, 400)
	postJSON(t, channels, map[string]any{"channelId": "c"}, 400)
	wsExpectNoMessage(t, b, 50*time.Millisecond)
}

func TestParkSurvivesClosingEvents(t *testing.T) {
	s, ts, _ := newV2TestServer(t)
	defer ts.Close()
	base := ts.URL + "/api/operations/"
	postJSON(t, base+"init", map[string]any{"operationId": "op", "userId": "u"}, 200)
	postJSON(t, base+"park", map[string]any{"operationId": "op"}, 400)
	until := time.Now().Add(time.Hour).UnixMilli()
	for i := 0; i < 2; i++ {
		res := postJSONBody(t, base+"park", map[string]any{"operationId": "op", "parkedUntil": until - int64(i), "stepIndex": i}, 200)
		if res["parkedUntil"] != float64(until) {
			t.Fatal(res)
		}
	}
	op := s.getOperation("op")
	op.pushEvent(agentStreamEvent{Type: "step_complete", StepIndex: 1})
	op.mu.Lock()
	op.lastEventAt = time.Now().Add(-time.Hour)
	op.mu.Unlock()
	op.fireWatchdog()
	op.mu.Lock()
	if op.record.Status != StatusRunning || op.parkedUntil != until {
		t.Error("park did not protect the operation")
	}
	op.mu.Unlock()
	op.pushEvent(agentStreamEvent{Type: "step_start", StepIndex: 2})
	op.mu.Lock()
	if op.parkedUntil != 0 {
		t.Error("new step did not resume")
	}
	op.mu.Unlock()
	op.park(until, nil)
	op.updateStatus(StatusRunning, "")
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.parkedUntil != 0 {
		t.Error("status did not resume")
	}
	op.stopWatchdogLocked()
}
