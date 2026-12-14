package opencode

import "testing"

func TestProfile(t *testing.T) {
	p := profile()
	if p.Name != "opencode" || len(p.Args) != 1 || p.Args[0] != "acp" {
		t.Fatalf("command %q %v", p.Name, p.Args)
	}
	if !p.WorkerTools || !p.UsagePerTurn || !p.UsageInputExcludesCache || !p.Elicitation || !p.Resume ||
		!p.Steering || !p.DenialEndsTurn || !p.ChildSessions || p.UsageCumulative || p.AuthHint == "" {
		t.Fatalf("features %+v", p)
	}
	if Starter("opencode") == nil {
		t.Fatal("no starter")
	}
}
