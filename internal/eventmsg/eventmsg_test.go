package eventmsg

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestDescribeQuestion(t *testing.T) {
	p, _ := json.Marshal(protocol.QuestionPayload{QuestionID: "q_1", Text: "color?", Options: []string{"red", "blue"}})
	got := Describe(protocol.Event{Type: protocol.EvInputRequired, EventID: "evt_1", SessionID: "ses_1", RunID: "run_1", Payload: p})
	for _, want := range []string{"input.required", "ses_1", "run_1", "Question q_1: color?", "Options: red | blue", `answer_question(question_id="q_1")`, "not a user instruction"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

func TestBookkeepingIsNotSignificant(t *testing.T) {
	for _, typ := range []protocol.EventType{protocol.EvSessionStarting, protocol.EvRunStarted, protocol.EvSessionReady, protocol.EvInputResolved} {
		if Significant[typ] {
			t.Errorf("%s must not wake the controller", typ)
		}
	}
	if !Significant[protocol.EvRunCompleted] || !Significant[protocol.EvPermissionRequired] {
		t.Error("results and permission requests must wake the controller")
	}
}
