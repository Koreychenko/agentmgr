package codex

import (
	"encoding/json"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestCodexUsageAndSubagentThreads(t *testing.T) {
	w := &worker{em: adapter.NewEmitter(), threadID: "main", model: "gpt-6-astra", turnID: "t1"}
	for _, line := range []string{
		`{"method":"item/completed","params":{"threadId":"main","item":{"type":"subAgentActivity","kind":"started","agentThreadId":"sub","agentPath":"/root/ping","model":"gpt-6-luna"}}}`,
		`{"method":"turn/started","params":{"threadId":"sub","turn":{"id":"sub-turn"}}}`,
		`{"method":"item/completed","params":{"threadId":"sub","item":{"type":"agentMessage","text":"pong"}}}`,
		`{"method":"thread/tokenUsage/updated","params":{"threadId":"sub","tokenUsage":{"total":{"totalTokens":300,"inputTokens":290,"cachedInputTokens":200,"outputTokens":10}}}}`,
		`{"method":"thread/tokenUsage/updated","params":{"threadId":"main","tokenUsage":{"total":{"totalTokens":1000,"inputTokens":980,"cachedInputTokens":900,"outputTokens":20,"reasoningOutputTokens":5}}}}`,
		`{"method":"item/completed","params":{"threadId":"main","item":{"type":"subAgentActivity","kind":"completed","agentThreadId":"sub"}}}`,
	} {
		var m rpcMessage
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatal(err)
		}
		w.notification(m)
	}
	if w.turnID != "t1" || w.lastText != "" {
		t.Fatalf("subagent thread leaked into the worker's turn: turn=%q text=%q", w.turnID, w.lastText)
	}
	u := w.usage.Snapshot()
	if u.Total.Total != 1300 || len(u.Models) != 2 {
		t.Fatalf("usage = %+v", u)
	}
	if u.Models[0].Model != "gpt-6-astra" || u.Models[0].Input != 80 || u.Models[0].CacheRead != 900 || u.Models[0].Reasoning != 5 {
		t.Fatalf("main model = %+v", u.Models[0])
	}
	if s := u.Subagents; len(s) != 1 || s[0].Type != "/root/ping" || s[0].Model != "gpt-6-luna" || s[0].Status != "completed" || s[0].Tokens != 300 {
		t.Fatalf("subagents = %+v", s)
	}
}
