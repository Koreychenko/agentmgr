package adapter

import (
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestUsageAddsSubagentsToTheirModel(t *testing.T) {
	var u UsageTracker
	u.SetModel("big")
	u.Add("big", protocol.Tokens{Input: 10, Output: 5, Total: 15})
	u.Add("big", protocol.Tokens{Input: 1, Output: 1, Total: 2})
	u.Subagent(protocol.SubagentUsage{ID: "a", Type: "sonic", Status: "running"})
	u.Subagent(protocol.SubagentUsage{ID: "a", Model: "small", Status: "completed", Tokens: 100})
	s := u.Snapshot()
	if s.Model != "big" || s.Total.Total != 117 || len(s.Models) != 2 {
		t.Fatalf("snapshot = %+v", s)
	}
	if s.Models[0].Model != "big" || s.Models[0].Input != 11 || s.Models[1].Model != "small" || s.Models[1].Total != 100 {
		t.Fatalf("models = %+v", s.Models)
	}
	if got := s.Subagents[0]; got.Type != "sonic" || got.Model != "small" || got.Status != "completed" || got.Tokens != 100 {
		t.Fatalf("subagent = %+v", got)
	}
}

func TestUsagePendingIsReplacedByTotals(t *testing.T) {
	u := UsageTracker{SubagentsCounted: true}
	u.SetPending("m1", "x", protocol.Tokens{Total: 10})
	u.SetPending("m1", "x", protocol.Tokens{Total: 12}) // same message again
	u.SetPending("m2", "x", protocol.Tokens{Total: 5})
	u.Subagent(protocol.SubagentUsage{ID: "s", Model: "x", Tokens: 50})
	if got := u.Snapshot().Total.Total; got != 17 {
		t.Fatalf("pending total = %d, want 17 (subagents already counted)", got)
	}
	u.ReplaceAll(map[string]protocol.Tokens{"x": {Total: 70}})
	if got := u.Snapshot().Total.Total; got != 70 {
		t.Fatalf("total after replace = %d", got)
	}
}
