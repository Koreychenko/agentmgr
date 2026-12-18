package acp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// launchScheduled starts the fake OpenCode agent as a scheduled worker. admit
// sees how many prompts the agent had received when it was called.
func launchScheduled(t *testing.T, prompt string, admit func(id string, promptsSoFar int) error) (*harness, string, error) {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "agent.log")
	envPath := filepath.Join(dir, "env.log")
	t.Setenv("ACP_FAKE_AGENT", "1")
	t.Setenv("ACP_FAKE_MODE", "oc")
	t.Setenv("ACP_FAKE_LOG", logPath)
	t.Setenv("ACP_FAKE_ENVLOG", envPath)
	t.Setenv("AGENTMGR_CONTROLLER", "deadbeef-controller-token")
	t.Setenv("AGENTMGR_SOCKET", "/run/manager.sock")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	prof := ocProfile
	prof.WorkerTools = true // must still attach nothing for a scheduled worker
	prof.Args = []string{"-test.run=^$"}
	h := &harness{t: t, log: logPath}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w, err := startWorker(ctx, self, prof, adapter.StartSpec{Cwd: dir, Prompt: prompt, Scheduled: true, ScheduledRunID: "run-7",
		SelfBinary: "/opt/agentmgr", SupervisorSocket: "/run/sup.sock", SessionID: "ignored",
		Admit: func(id string) error { return admit(id, len(h.sent("session/prompt"))) }})
	if err != nil {
		return nil, envPath, err
	}
	h.w = w
	t.Cleanup(func() {
		w.Kill(syscall.SIGKILL)
		for range w.Events() {
		}
	})
	return h, envPath, nil
}

func TestScheduledOpenCodeIsIsolatedAndAdmittedBeforePrompt(t *testing.T) {
	var admitted []string
	h, envPath, err := launchScheduled(t, "TASK", func(id string, prompts int) error {
		if prompts != 0 {
			t.Errorf("admitted after %d prompt(s)", prompts)
		}
		admitted = append(admitted, id)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ev := h.next(adapter.Ready); ev.NativeSessionID != "ses_0123456789abABCDEFGHIJklmn" {
		t.Fatalf("ready = %+v", ev)
	}
	done := h.next(adapter.RunCompleted)
	if len(admitted) != 1 || admitted[0] != "ses_0123456789abABCDEFGHIJklmn" {
		t.Fatalf("admitted %v", admitted)
	}
	servers := h.sent("session/new")[0]["params"].(map[string]any)["mcpServers"].([]any)
	if len(servers) != 0 {
		t.Fatalf("a scheduled worker got MCP servers: %v", servers)
	}
	prompts := h.sent("session/prompt")
	if len(prompts) != 1 {
		t.Fatalf("prompts sent: %d", len(prompts))
	}
	text := promptText(prompts[0])
	if !strings.HasPrefix(text, adapter.ScheduledInstructions+"\n\nTASK") || strings.Contains(text, "ask_controller") {
		t.Fatalf("prompt = %q", text)
	}
	if !strings.Contains(done.Text, "echo:") {
		t.Fatalf("result = %+v", done)
	}
	if c := h.w.Capabilities(); c["task_completion"] == protocol.CapSupported {
		t.Fatalf("task_completion offered without worker-tools: %v", c)
	}
	env, _ := os.ReadFile(envPath)
	for _, kv := range strings.Split(string(env), "\n") {
		if strings.HasPrefix(kv, "AGENTMGR_") && kv != "AGENTMGR_SCHEDULE_RUN_ID=run-7" {
			t.Fatalf("leaked into the worker environment: %q", kv)
		}
	}
	if !strings.Contains(string(env), "AGENTMGR_SCHEDULE_RUN_ID=run-7") {
		t.Fatal("run id missing from the worker environment")
	}
}

// A denial from the scheduled runner reaches the agent as a one-time reject.
func TestScheduledOpenCodePermissionDenied(t *testing.T) {
	h, _, err := launchScheduled(t, "OCDENY", func(string, int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	ev := h.next(adapter.Permission)
	if err := ev.Respond(adapter.Reply{Allow: false}); err != nil {
		t.Fatal(err)
	}
	done := h.next(adapter.RunCompleted)
	if !strings.Contains(done.Text, "permission request was denied") {
		t.Fatalf("result = %+v", done)
	}
	var reply map[string]any
	for _, m := range h.sent("") {
		if m["method"] == nil && m["result"] != nil {
			reply = m
		}
	}
	if reply == nil || !strings.Contains(stringify(reply), `"optionId":"reject"`) {
		t.Fatalf("permission reply = %v", reply)
	}
}

func TestScheduledOpenCodeAdmissionFailureSendsNoPrompt(t *testing.T) {
	_, _, err := launchScheduled(t, "TASK", func(string, int) error { return errors.New("store closed") })
	if err == nil || !strings.Contains(err.Error(), "store closed") {
		t.Fatalf("err = %v", err)
	}
	h := &harness{t: t, log: os.Getenv("ACP_FAKE_LOG")}
	if n := len(h.sent("session/prompt")); n != 0 {
		t.Fatalf("%d prompt(s) sent after a failed admission", n)
	}
}

func TestScheduledSpecValidation(t *testing.T) {
	for _, spec := range []adapter.StartSpec{
		{Scheduled: true, Prompt: "p", ResumeSessionID: "ses_x", Admit: func(string) error { return nil }},
		{Scheduled: true, Admit: func(string) error { return nil }},
		{Scheduled: true, Prompt: "p"},
	} {
		if _, err := startWorker(context.Background(), "/nonexistent/acp-agent", ocProfile, spec); err == nil ||
			strings.Contains(err.Error(), "start opencode") {
			t.Fatalf("spec %+v: err = %v", spec, err)
		}
	}
}

func stringify(m map[string]any) string {
	b, _ := json.Marshal(m)
	return string(b)
}
