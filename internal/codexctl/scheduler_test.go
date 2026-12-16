package codexctl

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestScheduledTurnIdentity(t *testing.T) {
	const input = `{"type":"userMessage","clientId":"attempt"}`
	const ordinary = `{"type":"userMessage","clientId":"ordinary"}`
	const comment = `{"type":"agentMessage","phase":"commentary","text":"progress"}`
	answer := strings.Repeat("reply ", 12000)
	final := `{"type":"agentMessage","phase":"final_answer","text":"` + answer + `"}`
	for _, tc := range []struct{ items, status, turn, outcome, text string }{
		{ordinary + "," + final, "completed", "", "", ""},
		{input + "," + comment + "," + final, "completed", "", "replied", answer},
		{input + "," + comment, "completed", "turn", "no_text", ""},
		{input + "," + ordinary + "," + final, "completed", "", "ambiguous", ""},
		{ordinary + "," + final, "completed", "turn", "ambiguous", ""},
		{input, "inProgress", "", "admitted", ""},
		{input, "interrupted", "turn", "interrupted", ""},
	} {
		var turn nativeTurn
		if err := json.Unmarshal([]byte(`{"id":"turn","status":"`+tc.status+`","items":[`+tc.items+`]}`), &turn); err != nil {
			t.Fatal(err)
		}
		got, found := turn.result(protocol.ScheduledRun{TurnID: tc.turn, AttemptID: "attempt"})
		if found != (tc.outcome != "") || got.Outcome != tc.outcome || got.Text != tc.text {
			t.Fatalf("want %q got %q with %d bytes", tc.outcome, got.Outcome, len(got.Text))
		}
	}
}
