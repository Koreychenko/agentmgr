package turnsched

import (
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestClaudeWake(t *testing.T) {
	const prompt = "<task-notification>\n<summary>Stop hook feedback</summary>\n</task-notification>\n<system-reminder>\nStop hook blocking error from command \"cmd\": marker\n\n</system-reminder>"
	fresh := func() claudeState {
		return claudeState{Marker: "marker", Context: "private", Receipt: protocol.ScheduledReceipt{RunID: "run", AttemptID: "wake"}}
	}
	for _, msg := range []string{"ordinary", "marker", prompt + "\nordinary"} {
		a := fresh()
		if a.submit(ClaudeHook{PromptID: "other", Prompt: msg}) != "" || a.Receipt.Outcome != "ambiguous" || a.Context != "" {
			t.Fatal("unmatched input consumed or stranded wake", a)
		}
		a.stop(ClaudeHook{PromptID: "other", Answer: "wrong"})
		if a.submit(ClaudeHook{PromptID: "late", Prompt: prompt}) != "" || a.Receipt.Text != "" {
			t.Fatal("reused wake")
		}
	}
	for event, want := range map[string]string{"Interrupt": "interrupted", "StopFailure": "failed", "Stop": "replied"} {
		a := fresh()
		answer := strings.Repeat("α\n", 20000)
		if a.submit(ClaudeHook{PromptID: "scheduled", Prompt: prompt}) != "private" {
			t.Fatal("wake lost")
		}
		a.stop(ClaudeHook{PromptID: "other", Answer: "wrong"})
		a.stop(ClaudeHook{PromptID: "scheduled", Event: event, Answer: answer})
		if a.Busy != "" || a.Receipt.Outcome != want || (event == "Stop" && a.Receipt.Text != answer) || (event != "Stop" && a.Receipt.Text != "") {
			t.Fatal(event, a.Receipt.Outcome)
		}
	}
}
