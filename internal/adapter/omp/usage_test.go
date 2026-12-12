package omp

import (
	"encoding/json"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestOMPUsage(t *testing.T) {
	w := &worker{em: adapter.NewEmitter(), pending: map[string]chan json.RawMessage{}}
	ready := func() {}
	for _, line := range []string{
		`{"type":"message_end","message":{"role":"assistant","model":"gpt-6-astra","content":[],"usage":{"input":100,"output":10,"cacheRead":0,"cacheWrite":0,"totalTokens":110}}}`,
		`{"type":"message_end","message":{"role":"user","content":[]}}`,
		`{"type":"tool_execution_update","toolName":"task","partialResult":{"details":{"progress":[{"id":"A","agent":"sonic","status":"running","tokens":0}]}}}`,
		`{"type":"tool_execution_update","toolName":"task","partialResult":{"details":{"progress":[{"id":"A","agent":"sonic","status":"completed","tokens":800,"resolvedModelIdentity":"openai-codex/gpt-6-luna"}]}}}`,
		`{"type":"message_end","message":{"role":"assistant","model":"gpt-6-astra","content":[],"usage":{"input":5,"output":1,"cacheRead":90,"cacheWrite":0,"totalTokens":96}}}`,
	} {
		var f rpcFrame
		if err := json.Unmarshal([]byte(line), &f); err != nil {
			t.Fatal(err)
		}
		w.handle(f, []byte(line), ready)
	}
	u := w.usage.Snapshot()
	if u.Model != "gpt-6-astra" || u.Total.Total != 1006 || len(u.Models) != 2 {
		t.Fatalf("usage = %+v", u)
	}
	if s := u.Subagents; len(s) != 1 || s[0].Status != "completed" || s[0].Tokens != 800 || s[0].Model != "gpt-6-luna" {
		t.Fatalf("subagents = %+v", s)
	}
}
