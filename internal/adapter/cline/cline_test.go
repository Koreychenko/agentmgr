package cline

import (
	"reflect"
	"testing"
)

func TestClineProfile(t *testing.T) {
	p := profile()
	if want := []string{"--acp"}; !reflect.DeepEqual(p.Args, want) {
		t.Fatalf("argv = %q, want %q", p.Args, want)
	}
	for _, a := range p.Args {
		if a == "--auto-approve" || a == "-y" || a == "--yolo" {
			t.Fatalf("argv %q enables auto-approval", p.Args)
		}
	}
	if p.WorkerTools {
		t.Fatal("Cline ignores session/new mcpServers; worker-tools must not be claimed")
	}
	if !p.SilentFailures || p.UsageCumulative || p.PermissionTimeout != 0 || p.Env != nil || p.FailureText != nil {
		t.Fatalf("profile = %+v", p)
	}
}
