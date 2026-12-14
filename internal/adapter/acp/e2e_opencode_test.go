package acp_test

// End-to-end test against the real OpenCode CLI (opt-in):
//
//	AGENTMGR_ACP_E2E_OPENCODE=/path/to/opencode go test ./internal/adapter/acp -run E2EOpenCode -v
//
// OpenCode runs fully isolated: temporary HOME, XDG directories, database and
// config directory, no model catalogue fetch, no auto-update; its only
// provider is the scripted OpenAI-compatible server on loopback.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/opencode"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

func init() {
	scenarios["ocperm"] = []step{
		{tools: []string{"shell"}, args: map[string]any{"command": "rm -rf ./victim-dir", "description": "remove victim"}},
		{text: "Done with the permission scenario."},
	}
	scenarios["ocedit"] = []step{
		{tools: []string{"write"}, args: map[string]any{"path": "note.txt", "content": "hello\n"}},
		{text: "Done with the edit scenario."},
	}
	scenarios["ocquestion"] = []step{
		{tools: []string{"question"}, args: map[string]any{"questions": []any{
			map[string]any{"header": "Colour", "question": "Which colour?", "options": []any{
				map[string]any{"label": "red", "description": "warm"}, map[string]any{"label": "blue", "description": "cool"}}},
			map[string]any{"header": "Size", "question": "Which size?", "options": []any{
				map[string]any{"label": "small", "description": "s"}, map[string]any{"label": "large", "description": "l"}}},
		}}},
		{text: "Native question answered."},
	}
	scenarios["ocask"] = []step{
		// Session MCP servers are Code Mode tools in OpenCode: called from execute.
		{tools: []string{"execute"}, args: map[string]any{"code": `return await tools.agentmgr.ask_controller({ question: "Which colour?", options: ["red", "blue"] })`}},
		{text: "Controller answered."},
	}
	scenarios["occomplete"] = []step{
		{tools: []string{"execute"}, args: map[string]any{"code": `return await tools.agentmgr.report_task_complete({ summary: "all done" })`}},
		{text: "Reported completion."},
	}
	scenarios["ocsteer"] = []step{
		{sleep: 6 * time.Second, text: "First reply."},
		{text: "Reply after the steer."},
	}
	scenarios["ocsubperm"] = []step{
		{tools: []string{"subagent"}, args: map[string]any{"agent": "general", "description": "sub", "prompt": "SCENARIO:ocsubshell"}},
		{text: "Subagent launched."},
		{text: "Subagent finished."},
	}
	scenarios["ocsubshell"] = []step{
		{tools: []string{"shell"}, args: map[string]any{"command": "touch sub-made", "description": "touch"}},
		{text: "Sub done."},
	}
}

// openCodeEnv isolates OpenCode in e.home with the scripted provider and
// permission rules that ask before shell commands and edits.
func openCodeEnv(t *testing.T, e *e2e) {
	cfgDir := filepath.Join(e.home, "oc-config")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	model := map[string]any{"name": "Fake", "capabilities": map[string]any{"tools": true, "input": []string{"text"}, "output": []string{"text"}},
		"cost": map[string]any{"input": 0, "output": 0}, "limit": map[string]any{"context": 128000, "output": 8000}}
	cfg := map[string]any{
		"update": "disable",
		"model":  "fake/fake-model",
		"providers": map[string]any{"fake": map[string]any{"name": "Fake", "package": "aisdk:@ai-sdk/openai-compatible",
			"settings": map[string]any{"apiKey": "dummy-key", "baseURL": e.url}, "models": map[string]any{"fake-model": model}}},
		"permissions": []map[string]any{
			{"action": "shell", "resource": "*", "effect": "ask"},
			{"action": "edit", "resource": "*", "effect": "ask"},
		},
	}
	b, _ := json.Marshal(cfg)
	if err := os.WriteFile(filepath.Join(cfgDir, "opencode.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	models := filepath.Join(e.home, "models.json")
	_ = os.WriteFile(models, []byte("{}"), 0o600)
	for k, v := range map[string]string{
		"OPENCODE_CONFIG_DIR": cfgDir, "OPENCODE_DB": filepath.Join(e.home, "opencode.db"),
		"OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_MODELS_FETCH": "true", "OPENCODE_MODELS_PATH": models,
		"OPENCODE_DISABLE_FILEWATCHER": "true", "OPENCODE_FLAGS": "-full_codemode",
		"XDG_CACHE_HOME": filepath.Join(e.home, "cache"), "XDG_CONFIG_HOME": filepath.Join(e.home, "xdg-config"),
		"XDG_DATA_HOME": filepath.Join(e.home, "data"), "XDG_STATE_HOME": filepath.Join(e.home, "state"),
	} {
		t.Setenv(k, v)
	}
	for _, k := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CLI_CONFIG_CONTENT", "OPENCODE_SERVER_PASSWORD"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

// processesWithHome lists live processes whose environment has HOME=home.
func processesWithHome(home string) []string {
	var out []string
	ents, _ := os.ReadDir("/proc")
	for _, d := range ents {
		pid, err := strconv.Atoi(d.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		env, err := os.ReadFile(filepath.Join("/proc", d.Name(), "environ"))
		if err != nil {
			continue
		}
		for _, kv := range strings.Split(string(env), "\x00") {
			if kv == "HOME="+home {
				cmd, _ := os.ReadFile(filepath.Join("/proc", d.Name(), "cmdline"))
				out = append(out, fmt.Sprintf("%d %s", pid, strings.ReplaceAll(string(cmd), "\x00", " ")))
			}
		}
	}
	return out
}

func waitNoProcesses(t *testing.T, home string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		left := processesWithHome(home)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("processes left after the worker ended: %v", left)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestE2EOpenCode(t *testing.T) {
	bin := os.Getenv("AGENTMGR_ACP_E2E_OPENCODE")
	if bin == "" {
		t.Skip("set AGENTMGR_ACP_E2E_OPENCODE to an opencode binary")
	}
	e := setup(t)
	openCodeEnv(t, e)
	st := opencode.Starter(bin)

	w, ev := e.start(st, "SCENARIO:ocperm")
	c := w.Capabilities()
	for _, k := range []string{"questions", "permissions", "interrupt", "steer", "task_completion", "usage"} {
		if c[k] != protocol.CapSupported {
			t.Fatalf("capability %s = %v (%v)", k, c[k], c)
		}
	}
	if c["probe"] != protocol.CapUnsupported {
		t.Fatalf("probe = %v", c["probe"])
	}
	ready := next(t, ev, adapter.Ready)
	if !strings.HasPrefix(ready.NativeSessionID, "ses_") || protocol.ValidateResume(protocol.AgentOpenCode, ready.NativeSessionID) != nil {
		t.Fatalf("native session id %q", ready.NativeSessionID)
	}
	native := ready.NativeSessionID

	// Denied shell command.
	p := next(t, ev, adapter.Permission)
	t.Logf("permission: action=%q options=%v", p.Action, p.Options)
	if !strings.Contains(p.Action, "rm -rf ./victim-dir") {
		t.Fatalf("permission action = %q", p.Action)
	}
	if err := p.Respond(adapter.Reply{Allow: false}); err != nil {
		t.Fatal(err)
	}
	// OpenCode ends its turn on a plain denial; that is a completed run.
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !strings.Contains(r.Text, "permission request was denied") {
		t.Fatalf("perm run = %v %q", r.Kind, r.Text)
	} else {
		t.Logf("denied run: %q", r.Text)
	}
	if _, err := os.Stat(filepath.Join(e.work, "victim-dir")); err != nil {
		t.Fatalf("denied command ran: %v", err)
	}

	// Allowed edit (once).
	if err := w.Send(context.Background(), "SCENARIO:ocedit", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	p = next(t, ev, adapter.Permission)
	if err := p.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted {
		t.Fatalf("edit run = %v %q", r.Kind, r.Text)
	}
	if b, err := os.ReadFile(filepath.Join(e.work, "note.txt")); err != nil || string(b) != "hello\n" {
		t.Fatalf("allowed edit: %q %v", b, err)
	}

	// Native question tool through elicitation/create: one controller
	// question per form field; an unusable answer is asked again.
	if err := w.Send(context.Background(), "SCENARIO:ocquestion", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	q1 := next(t, ev, adapter.Question)
	q2 := next(t, ev, adapter.Question)
	t.Logf("question 1: %q %v", q1.Text, q1.Options)
	t.Logf("question 2: %q %v", q2.Text, q2.Options)
	if !strings.Contains(q1.Text, "Which colour?") || strings.Join(q1.Options, ",") != "red,blue" ||
		!strings.Contains(q2.Text, "Which size?") {
		t.Fatalf("questions = %+v / %+v", q1, q2)
	}
	if err := q1.Respond(adapter.Reply{Text: "Blue"}); err != nil {
		t.Fatal(err)
	}
	if err := q2.Respond(adapter.Reply{Text: "medium-ish"}); err != nil { // no option: goes to "type your own answer"
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !strings.Contains(r.Text, "Native question answered") {
		t.Fatalf("question run = %v %q", r.Kind, r.Text)
	}
	if !e.llm.sawToolResult(`"Which colour?"="blue"`) || !e.llm.sawToolResult(`"Which size?"="medium-ish"`) {
		t.Fatalf("answers did not reach the model")
	}

	// ask_controller and report_task_complete through worker-tools.
	if err := w.Send(context.Background(), "SCENARIO:ocask", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !e.llm.sawToolResult("blue") {
		t.Fatalf("ask run = %v %q", r.Kind, r.Text)
	}
	if err := w.Send(context.Background(), "SCENARIO:occomplete", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	next(t, ev, adapter.RunCompleted)
	var kinds []string
	for _, r := range e.sup.requests() {
		kinds = append(kinds, r.Kind+":"+r.Text)
	}
	if strings.Join(kinds, ",") != "question:Which colour?,task_complete:all done" {
		t.Fatalf("worker-tools requests = %v", kinds)
	}

	// Permission from a subagent reaches the controller.
	if err := w.Send(context.Background(), "SCENARIO:ocsubperm", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	p = next(t, ev, adapter.Permission)
	t.Logf("subagent permission: %q", p.Action)
	if !strings.Contains(p.Action, "touch sub-made") {
		t.Fatalf("subagent permission action = %q", p.Action)
	}
	if err := p.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatal(err)
	}
	// The run waits for the background subagent and ends with the parent's
	// continuation after it.
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !strings.Contains(r.Text, "Subagent finished.") {
		t.Fatalf("subagent run = %v %q", r.Kind, r.Text)
	}
	if _, err := os.Stat(filepath.Join(e.work, "sub-made")); err != nil {
		t.Fatalf("subagent command did not run: %v", err)
	}

	// Steer into a running turn: it joins the same run, which completes once.
	if err := w.Send(context.Background(), "SCENARIO:ocsteer", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if err := w.Send(context.Background(), "STEERED-TEXT please", protocol.DeliverSteer); err != nil {
		t.Fatalf("steer: %v", err)
	}
	var usage *protocol.Usage
	for {
		x := next(t, ev, append(runEnd, adapter.UsageUpdated)...)
		if x.Kind == adapter.UsageUpdated {
			usage = x.Usage
			continue
		}
		if x.Kind != adapter.RunCompleted || x.Text != "Reply after the steer." {
			t.Fatalf("steered run = %v %q", x.Kind, x.Text)
		}
		break
	}
	if !e.llm.lastRequestHas("STEERED-TEXT") {
		t.Fatal("the steered text did not reach the model")
	}
	// Usage is per turn and summed: model and totals are reported.
	if usage == nil || usage.Total.Total == 0 || usage.Model != "fake/fake-model" {
		t.Fatalf("usage = %+v", usage)
	}
	t.Logf("usage: model=%s %+v", usage.Model, usage.Total)

	// Interrupt a running turn.
	if err := w.Send(context.Background(), "SCENARIO:slow", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if err := w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if x := next(t, ev, runEnd...); x.Kind != adapter.RunCancelled {
		t.Fatalf("interrupted run = %v %q", x.Kind, x.Text)
	}

	// Provider failure.
	if err := w.Send(context.Background(), "SCENARIO:fail", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	r := next(t, ev, runEnd...)
	t.Logf("provider failure: %v %q", r.Kind, r.Text)
	if r.Kind != adapter.RunFailed {
		t.Fatalf("provider failure reported as %v %q", r.Kind, r.Text)
	}

	// Close: the agent and its private server exit, nothing is left behind.
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-drain(ev):
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not exit after Close")
	}
	waitNoProcesses(t, e.home)

	// Resume the stored native session in a new process.
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	w2, err := st(ctx, adapter.StartSpec{SessionID: "e2e-2", Cwd: e.work, Prompt: "SCENARIO:resumecheck RESUMED-PROMPT where were we?",
		ResumeSessionID: native, SupervisorSocket: e.sup.socket, SelfBinary: e.self})
	cancel()
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	ev2 := w2.Events()
	if rd := next(t, ev2, adapter.Ready); rd.NativeSessionID != native {
		t.Fatalf("resumed session id = %q, want %q", rd.NativeSessionID, native)
	}
	if r := next(t, ev2, runEnd...); r.Kind != adapter.RunCompleted {
		t.Fatalf("resumed run = %v %q", r.Kind, r.Text)
	}
	if !e.llm.lastRequestHas("RESUMED-PROMPT") || !e.llm.lastRequestHas("SCENARIO:ocperm") {
		t.Fatal("the resumed turn did not carry the earlier history")
	}
	// Hard kill of the process group leaves nothing behind either.
	w2.Kill(syscall.SIGKILL)
	<-drain(ev2)
	waitNoProcesses(t, e.home)

	// Wrong directory or unknown session: start fails, nothing is created.
	ctx, cancel = context.WithTimeout(context.Background(), 90*time.Second)
	_, err = st(ctx, adapter.StartSpec{SessionID: "e2e-3", Cwd: e.home, Prompt: "x", ResumeSessionID: native})
	cancel()
	if err == nil || !strings.Contains(err.Error(), "session/resume") {
		t.Fatalf("resume in another cwd: %v", err)
	}
	t.Logf("resume in another cwd: %v", err)
	ctx, cancel = context.WithTimeout(context.Background(), 90*time.Second)
	_, err = st(ctx, adapter.StartSpec{SessionID: "e2e-4", Cwd: e.work, Prompt: "x", ResumeSessionID: "ses_000000000000AAAAAAAAAAAAAA"})
	cancel()
	if err == nil {
		t.Fatal("resume of an unknown session succeeded")
	}
	t.Logf("resume of an unknown session: %v", err)
	waitNoProcesses(t, e.home)
}

// lastRequestHas reports whether the latest request with tools (a turn, not
// a title request) carried s in any message.
func (f *fakeLLM) lastRequestHas(s string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.reqs) - 1; i >= 0; i-- {
		if _, ok := f.reqs[i]["tools"]; !ok {
			continue
		}
		msgs, _ := f.reqs[i]["messages"].([]any)
		for _, m := range msgs {
			if strings.Contains(textOf(m.(map[string]any)["content"]), s) {
				return true
			}
		}
		return false
	}
	return false
}
