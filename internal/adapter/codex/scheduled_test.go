package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestMain(m *testing.M) {
	if os.Getenv("CODEX_FAKE_APP_SERVER") == "1" {
		fakeAppServer()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeAppServer is a scripted `codex app-server`: every received line goes to
// $CODEX_FAKE_LOG, its environment to $CODEX_FAKE_ENVLOG. A prompt with PERM
// asks for a command approval and reports the decision as its answer.
func fakeAppServer() {
	_ = os.WriteFile(os.Getenv("CODEX_FAKE_ENVLOG"), []byte(strings.Join(os.Environ(), "\n")), 0o600)
	logf, _ := os.OpenFile(os.Getenv("CODEX_FAKE_LOG"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	var wmu sync.Mutex
	out := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	note := func(method string, params any) { out(map[string]any{"method": method, "params": params}) }
	approval := make(chan string, 1)
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Bytes()
		_, _ = logf.Write(append(append([]byte{}, line...), '\n'))
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		switch m.Method {
		case "":
			if string(m.ID) == `"srv1"` {
				var r struct {
					Decision string `json:"decision"`
				}
				_ = json.Unmarshal(m.Result, &r)
				approval <- r.Decision
			}
		case "initialize":
			out(map[string]any{"id": m.ID, "result": map[string]any{}})
		case "initialized":
		case "thread/start":
			out(map[string]any{"id": m.ID, "result": map[string]any{"thread": map[string]any{"id": "thr_sched"}, "model": "gpt-test"}})
		case "turn/start":
			var p struct {
				Input []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(m.Params, &p)
			text := p.Input[0].Text
			out(map[string]any{"id": m.ID, "result": map[string]any{"turn": map[string]any{"id": "turn1", "status": "inProgress"}}})
			go func() {
				note("turn/started", map[string]any{"threadId": "thr_sched", "turn": map[string]any{"id": "turn1"}})
				answer := "done: " + text
				if strings.Contains(text, "PERM") {
					out(map[string]any{"id": "srv1", "method": "item/commandExecution/requestApproval",
						"params": map[string]any{"threadId": "thr_sched", "command": "rm -rf /tmp/x", "cwd": "/tmp"}})
					answer = "approval: " + <-approval
				}
				note("item/completed", map[string]any{"threadId": "thr_sched", "item": map[string]any{"type": "agentMessage", "text": answer}})
				note("turn/completed", map[string]any{"threadId": "thr_sched", "turn": map[string]any{"id": "turn1", "status": "completed"}})
			}()
		case "turn/interrupt":
			out(map[string]any{"id": m.ID, "result": map[string]any{}})
		default:
			if len(m.ID) > 0 {
				out(map[string]any{"id": m.ID, "error": map[string]any{"code": -32601, "message": "unknown"}})
			}
		}
	}
}

type codexRig struct {
	w       *worker
	log     string
	envPath string
}

func (r *codexRig) sent(method string) []map[string]any {
	f, err := os.Open(r.log)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil && m["method"] == method {
			out = append(out, m)
		}
	}
	return out
}

func startScheduledCodex(t *testing.T, prompt string, admit func(r *codexRig, id string) error) (*codexRig, error) {
	t.Helper()
	dir := t.TempDir()
	r := &codexRig{log: filepath.Join(dir, "server.log"), envPath: filepath.Join(dir, "env.log")}
	t.Setenv("CODEX_FAKE_APP_SERVER", "1")
	t.Setenv("CODEX_FAKE_LOG", r.log)
	t.Setenv("CODEX_FAKE_ENVLOG", r.envPath)
	t.Setenv("AGENTMGR_CONTROLLER", "deadbeef-controller-token")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// The test binary ignores "app-server"; -test.run keeps it from running tests.
	w, err := start(ctx, self, []string{"-test.run=^$"}, adapter.StartSpec{Cwd: dir, Prompt: prompt, Scheduled: true,
		ScheduledRunID: "run-9", SessionID: "ignored", SelfBinary: "/opt/agentmgr", SupervisorSocket: "/run/sup.sock",
		Admit: func(id string) error { return admit(r, id) }})
	if err != nil {
		return r, err
	}
	r.w = w
	t.Cleanup(func() {
		w.Kill(syscall.SIGKILL)
		for range w.Events() {
		}
	})
	return r, nil
}

func nextEvent(t *testing.T, w *worker, kinds ...adapter.Kind) adapter.Event {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case ev, ok := <-w.Events():
			if !ok {
				t.Fatalf("events closed while waiting for %v", kinds)
			}
			for _, k := range kinds {
				if ev.Kind == k {
					return ev
				}
			}
		case <-timeout:
			t.Fatalf("timeout waiting for %v", kinds)
		}
	}
}

func TestScheduledCodexFreshThreadAdmittedBeforeTurn(t *testing.T) {
	var admitted []string
	r, err := startScheduledCodex(t, "TASK", func(r *codexRig, id string) error {
		if n := len(r.sent("turn/start")); n != 0 {
			t.Errorf("admitted after %d turn(s)", n)
		}
		admitted = append(admitted, id)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, r.w, adapter.Ready); ev.NativeSessionID != "thr_sched" {
		t.Fatalf("ready = %+v", ev)
	}
	done := nextEvent(t, r.w, adapter.RunCompleted)
	if done.Text != "done: TASK" || len(admitted) != 1 || admitted[0] != "thr_sched" {
		t.Fatalf("result %+v, admitted %v", done, admitted)
	}
	ts := r.sent("thread/start")
	if len(ts) != 1 || len(r.sent("thread/resume")) != 0 {
		t.Fatalf("thread/start %d, resume %d", len(ts), len(r.sent("thread/resume")))
	}
	p := ts[0]["params"].(map[string]any)
	if p["dynamicTools"] != nil || p["developerInstructions"] != adapter.ScheduledInstructions || p["ephemeral"] != nil {
		t.Fatalf("thread/start params = %v", p)
	}
	if n := len(r.sent("turn/start")); n != 1 {
		t.Fatalf("%d turn(s) started", n)
	}
	env, _ := os.ReadFile(r.envPath)
	for _, kv := range strings.Split(string(env), "\n") {
		if strings.HasPrefix(kv, "AGENTMGR_") && kv != "AGENTMGR_SCHEDULE_RUN_ID=run-9" {
			t.Fatalf("leaked into the worker environment: %q", kv)
		}
	}
	// No worker-tools MCP override on the command line either.
	if args := strings.Join(r.w.proc.Cmd.Args, " "); strings.Contains(args, "agentmgr_worker") || strings.Contains(args, "/run/sup.sock") {
		t.Fatalf("argv = %s", args)
	}
}

func TestScheduledCodexDeclinedApproval(t *testing.T) {
	r, err := startScheduledCodex(t, "PERM", func(*codexRig, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	ev := nextEvent(t, r.w, adapter.Permission)
	if !strings.Contains(ev.Action, "rm -rf /tmp/x") {
		t.Fatalf("permission = %+v", ev)
	}
	if err := ev.Respond(adapter.Reply{Allow: false}); err != nil {
		t.Fatal(err)
	}
	if done := nextEvent(t, r.w, adapter.RunCompleted); done.Text != "approval: decline" {
		t.Fatalf("result = %+v", done)
	}
}

func TestScheduledCodexAdmissionFailureStartsNoTurn(t *testing.T) {
	r, err := startScheduledCodex(t, "TASK", func(*codexRig, string) error { return errors.New("store closed") })
	if err == nil || !strings.Contains(err.Error(), "store closed") {
		t.Fatalf("err = %v", err)
	}
	if n := len(r.sent("turn/start")); n != 0 {
		t.Fatalf("%d turn(s) started after a failed admission", n)
	}
}
