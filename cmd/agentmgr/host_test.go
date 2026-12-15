//go:build linux

package main

import (
	"flag"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/deploy"
	"github.com/koreychenko/agentmgr/internal/config"
)

func TestRemoteArch(t *testing.T) {
	for in, want := range map[string]string{"Linux x86_64\n": "amd64", "Linux aarch64": "arm64"} {
		if got, err := remoteArch(in); err != nil || got != want {
			t.Fatalf("remoteArch(%q) = %q, %v", in, got, err)
		}
	}
	for _, in := range []string{"Darwin arm64", "Linux riscv64", ""} {
		if _, err := remoteArch(in); err == nil {
			t.Fatalf("remoteArch(%q) accepted", in)
		}
	}
}

func TestShellQuoting(t *testing.T) {
	if got := shq("~/.local/bin/agent mgr"); got != `~/'.local/bin/agent mgr'` {
		t.Fatalf("shq = %s", got)
	}
	if got := shq("a'b"); got != `'a'\''b'` {
		t.Fatalf("shq = %s", got)
	}
}

func TestUnitUsesInstallPath(t *testing.T) {
	if !strings.Contains(deploy.SupervisorUnit, "%h/"+config.DefaultRemoteBinary+" supervisor") {
		t.Fatal("unit ExecStart does not use the default install path")
	}
	unit := strings.ReplaceAll(deploy.SupervisorUnit, "%h/"+config.DefaultRemoteBinary, unitPath("/opt/agentmgr/agentmgr"))
	if !strings.Contains(unit, "ExecStart=/opt/agentmgr/agentmgr supervisor") {
		t.Fatalf("unit = %s", unit)
	}
}

func TestNameAndFlags(t *testing.T) {
	for _, args := range [][]string{{"devbox", "-ssh", "me@h"}, {"-ssh", "me@h", "devbox"}} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		target := fs.String("ssh", "", "")
		name, err := nameAndFlags(fs, args)
		if err != nil || name != "devbox" || *target != "me@h" {
			t.Fatalf("%v: name=%q target=%q err=%v", args, name, *target, err)
		}
	}
	for _, args := range [][]string{{"local"}, {"Dev Box"}, {}} {
		if _, err := nameAndFlags(flag.NewFlagSet("t", flag.ContinueOnError), args); err == nil {
			t.Fatalf("%v accepted", args)
		}
	}
}
