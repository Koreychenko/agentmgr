package opencodectl

import (
	"encoding/json"
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestScheduledResponseBoundaries(t *testing.T) {
	const task = `{"type":"user","id":"attempt"}`
	const ordinary = `{"type":"user","id":"other"}`
	const tool = `{"type":"assistant","time":{"completed":1},"finish":"tool-calls"}`
	const answer = `{"type":"assistant","time":{"completed":1},"finish":"stop","content":[{"type":"text","text":"one\n"},{"type":"reasoning","text":"hidden"},{"type":"text","text":"two"}]}`
	const idle = `{"type":"idle","outcome":"succeeded"}`
	for _, tc := range []struct {
		history       []string
		outcome, text string
	}{
		{[]string{idle, answer, ordinary, idle, answer, tool, task, idle}, "replied", "one\ntwo"},
		{[]string{idle, answer, ordinary, task, idle}, "ambiguous", ""},
		{[]string{idle, answer, task, ordinary, idle}, "ambiguous", ""},
		{[]string{idle, answer, task, tool, ordinary}, "ambiguous", ""},
		{[]string{idle, answer, answer, task}, "ambiguous", ""},
		{[]string{idle, answer, ordinary}, "ambiguous", ""},
		{[]string{idle, tool, task}, "ambiguous", ""},
	} {
		var w interval
		for _, raw := range tc.history {
			var m journalMessage
			if err := json.Unmarshal([]byte(raw), &m); err != nil {
				t.Fatal(err)
			}
			if w.visit(&m, "attempt") {
				break
			}
		}
		got := w.result(protocol.ScheduledRun{AttemptID: "attempt"}, true)
		if got.Outcome != tc.outcome || got.Text != tc.text {
			t.Fatalf("%v: %+v", tc.history, got)
		}
	}
}
