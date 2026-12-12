package claude

import (
	"encoding/json"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestClaudeUsage(t *testing.T) {
	w := &worker{em: adapter.NewEmitter(), usage: adapter.UsageTracker{SubagentsCounted: true}}
	for _, line := range []string{
		`{"type":"system","subtype":"init","session_id":"s","model":"claude-haiku-5-5"}`,
		`{"type":"assistant","message":{"id":"m1","model":"claude-haiku-5-5","usage":{"input_tokens":2,"output_tokens":7,"cache_read_input_tokens":100,"cache_creation_input_tokens":10}}}`,
		`{"type":"assistant","message":{"id":"m1","model":"claude-haiku-5-5","usage":{"input_tokens":2,"output_tokens":7,"cache_read_input_tokens":100,"cache_creation_input_tokens":10}}}`,
		`{"type":"system","subtype":"task_started","task_id":"a1","subagent_type":"general-purpose"}`,
		`{"type":"system","subtype":"task_notification","task_id":"a1","status":"completed","usage":{"total_tokens":500}}`,
		`{"type":"user","message":{"content":[{"type":"tool_result"}]},"tool_use_result":{"agentId":"a1","resolvedModel":"claude-haiku-5-5","totalTokens":500,"status":"completed"}}`,
	} {
		var f streamFrame
		if err := json.Unmarshal([]byte(line), &f); err != nil {
			t.Fatal(err)
		}
		w.handle(f)
	}
	u := w.usage.Snapshot()
	if u.Model != "claude-haiku-5-5" || u.Total.Total != 119 || u.Total.CacheRead != 100 {
		t.Fatalf("live usage = %+v", u)
	}
	if s := u.Subagents; len(s) != 1 || s[0].Type != "general-purpose" || s[0].Model != "claude-haiku-5-5" || s[0].Status != "completed" || s[0].Tokens != 500 {
		t.Fatalf("subagents = %+v", s)
	}
	var f streamFrame
	_ = json.Unmarshal([]byte(`{"type":"result","subtype":"success","result":"ok","modelUsage":{"claude-haiku-5-5":{"inputTokens":6,"outputTokens":302,"cacheReadInputTokens":1000,"cacheCreationInputTokens":50,"thinkingTokens":3}}}`), &f)
	w.handle(f)
	if u := w.usage.Snapshot(); u.Total.Total != 1358 || u.Total.Reasoning != 3 || len(u.Models) != 1 {
		t.Fatalf("usage after result = %+v", u)
	}
}
