//go:build linux

package main

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/mcpserver"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Scheduler calls are bound by a synchronous PreToolUse hook; only the event
// waiter is asynchronous, and no hook carries a credential.
func TestClaudeSettingsBindSchedulerCalls(t *testing.T) {
	data, err := claudeSettings("/bin/agentmgr", false)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "AGENTMGR_CONTROLLER") {
		t.Fatal("credential in Claude settings")
	}
	type hook struct {
		Command     string `json:"command"`
		AsyncRewake bool   `json:"asyncRewake"`
	}
	var s struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []hook `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatal(err)
	}
	commands := func(event string) map[string]bool {
		out := map[string]bool{}
		for _, g := range s.Hooks[event] {
			for _, h := range g.Hooks {
				if strings.HasSuffix(h.Command, " claude-hook") && h.AsyncRewake {
					t.Fatalf("%s: binding hook must be synchronous", event)
				}
				out[h.Command[strings.LastIndexByte(h.Command, ' ')+1:]] = true
			}
		}
		return out
	}
	for event, want := range map[string][]string{
		"SessionStart": {"claude-hook", "claude-wait"},
		"Stop":         {"claude-wait"},
		"SessionEnd":   {"claude-hook"},
		"PreToolUse":   {"claude-hook"},
	} {
		got := commands(event)
		for _, w := range want {
			if !got[w] {
				t.Errorf("%s lacks %s", event, w)
			}
		}
	}
	match := regexp.MustCompile(s.Hooks["PreToolUse"][0].Matcher)
	for _, name := range mcpserver.SchedulerTools {
		if !match.MatchString("mcp__agentmgr__" + name) {
			t.Errorf("PreToolUse does not bind %s", name)
		}
	}
	for _, name := range []string{"mcp__agentmgr__start_session", "mcp__other__schedule_task", "mcp__agentmgr__schedule_task_x", "Bash"} {
		if match.MatchString(name) {
			t.Errorf("PreToolUse matches %s", name)
		}
	}
}

// A print launch (claude -p) keeps the synchronous binding hooks but has no
// asyncRewake waiter, which would keep print mode from exiting, and it writes
// its own settings file so it never replaces an interactive launch's hooks.
func TestClaudePrintLaunchHasNoWaiter(t *testing.T) {
	for _, c := range []struct {
		args []string
		want bool
	}{
		{nil, false},
		{[]string{"-p", "hi"}, true},
		{[]string{"--model", "opus", "--print", "hi"}, true},
		{[]string{"--resume", "x"}, false},
		{[]string{"--", "-p"}, false},
		{[]string{"--continue", "--", "--print"}, false},
	} {
		if got := claudePrintMode(c.args); got != c.want {
			t.Errorf("claudePrintMode(%q) = %v", c.args, got)
		}
	}
	if claudeSettingsFile(true) == claudeSettingsFile(false) {
		t.Fatal("print and interactive launches share a settings file")
	}

	data, err := claudeSettings("/bin/agentmgr", true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "claude-wait") || strings.Contains(string(data), "asyncRewake") {
		t.Fatalf("print settings arm a waiter: %s", data)
	}
	var s struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Hooks["Stop"]; ok {
		t.Error("print settings have a Stop hook")
	}
	for _, event := range []string{"SessionStart", "SessionEnd", "PreToolUse"} {
		g := s.Hooks[event]
		if len(g) != 1 || len(g[0].Hooks) != 1 || !strings.HasSuffix(g[0].Hooks[0].Command, " claude-hook") {
			t.Errorf("%s: %+v", event, g)
		}
	}
	interactive, err := claudeSettings("/bin/agentmgr", false)
	if err != nil {
		t.Fatal(err)
	}
	var si struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(interactive, &si); err != nil {
		t.Fatal(err)
	}
	if s.Hooks["PreToolUse"][0].Matcher != si.Hooks["PreToolUse"][0].Matcher {
		t.Error("print launch binds a different set of scheduler calls")
	}
}

func TestNativeMCPArgsCarryNoCredential(t *testing.T) {
	cfg := config.Default()
	cfg.ManagerSocket, cfg.DBPath = "/run/m.sock", "/data/agentmgr/manager.db"
	for _, agent := range []protocol.AgentType{protocol.AgentClaude, protocol.AgentCodex, protocol.AgentOpenCode} {
		args := nativeMCPArgs(cfg, agent)
		want := []string{"mcp", "-socket", "/run/m.sock", "-native", string(agent), "-state", "/data/agentmgr/controllers"}
		if strings.Join(args, " ") != strings.Join(want, " ") {
			t.Fatalf("%s: %v", agent, args)
		}
	}
}
