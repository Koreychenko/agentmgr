package claude

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestMain(m *testing.M) {
	if os.Getenv("CLAUDE_FAKE") == "1" {
		fakeClaude()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeClaude is a scripted `claude -p` in stream-json mode. It writes its
// argv and environment to $CLAUDE_FAKE_DIR and answers each user message with
// one turn. A message containing WRONGID names another session.
func fakeClaude() {
	dir := os.Getenv("CLAUDE_FAKE_DIR")
	_ = os.WriteFile(filepath.Join(dir, "args"), []byte(strings.Join(os.Args[1:], "\n")), 0o600)
	_ = os.WriteFile(filepath.Join(dir, "env"), []byte(strings.Join(os.Environ(), "\n")), 0o600)
	id := ""
	for i, a := range os.Args {
		if a == "--session-id" && i+1 < len(os.Args) {
			id = os.Args[i+1]
		}
	}
	out := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	turns := 0
	for sc.Scan() {
		var m struct {
			Type    string `json:"type"`
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil || m.Type != "user" {
			continue
		}
		turns++
		sid := id
		if strings.Contains(m.Message.Content, "WRONGID") {
			sid = "00000000-0000-0000-0000-000000000000"
		}
		out(map[string]any{"type": "system", "subtype": "init", "session_id": sid, "model": "claude-test"})
		out(map[string]any{"type": "assistant", "session_id": sid, "message": map[string]any{"id": "m1", "model": "claude-test",
			"content": []any{map[string]any{"type": "text", "text": "working"}}}})
		out(map[string]any{"type": "result", "subtype": "success", "session_id": sid,
			"result": "done: " + strings.TrimSpace(m.Message.Content[strings.LastIndex(m.Message.Content, "\n")+1:]) + " #" + string(rune('0'+turns))})
	}
}

func startScheduledClaude(t *testing.T, mode, prompt string, admit func(id string) error) (*worker, string, error) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("CLAUDE_FAKE", "1")
	t.Setenv("CLAUDE_FAKE_DIR", dir)
	t.Setenv("AGENTMGR_CONTROLLER", "deadbeef-controller-token")
	t.Setenv("AGENTMGR_SESSION_ID", "ses_parent")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	w, err := start(self, mode, adapter.StartSpec{Cwd: dir, Prompt: prompt, Scheduled: true, ScheduledRunID: "run-3",
		SessionID: "ses_ignored", SelfBinary: "/opt/agentmgr", SupervisorSocket: "/run/sup.sock", Admit: admit})
	if err != nil {
		return nil, dir, err
	}
	t.Cleanup(func() {
		w.Kill(syscall.SIGKILL)
		for range w.Events() {
		}
	})
	return w, dir, nil
}

func nextEvent(t *testing.T, w *worker, kinds ...adapter.Kind) (adapter.Event, bool) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case ev, ok := <-w.Events():
			if !ok {
				return adapter.Event{}, false
			}
			for _, k := range kinds {
				if ev.Kind == k {
					return ev, true
				}
			}
		case <-timeout:
			t.Fatalf("timeout waiting for %v", kinds)
		}
	}
}

func TestScheduledClaudeAdmitsChosenSessionBeforeStart(t *testing.T) {
	var admitted []string
	w, dir, err := startScheduledClaude(t, "dontAsk", "TASK", func(id string) error {
		if _, err := os.Stat(filepath.Join(os.Getenv("CLAUDE_FAKE_DIR"), "args")); err == nil {
			t.Error("the process ran before admission")
		}
		admitted = append(admitted, id)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ready, ok := nextEvent(t, w, adapter.Ready)
	if !ok || len(admitted) != 1 || ready.NativeSessionID != admitted[0] {
		t.Fatalf("ready %+v, admitted %v", ready, admitted)
	}
	done, ok := nextEvent(t, w, adapter.RunCompleted)
	if !ok || done.Text != "done: TASK #1" {
		t.Fatalf("result = %+v", done)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "args"))
	args := strings.Split(string(raw), "\n")
	joined := strings.Join(args, " ")
	for _, banned := range []string{"--mcp-config", "--settings", "--resume", "--allowedTools", "worker-tools", "/run/sup.sock", "ses_ignored"} {
		if strings.Contains(joined, banned) {
			t.Fatalf("scheduled argv contains %q: %s", banned, joined)
		}
	}
	for _, want := range []string{"--session-id " + admitted[0], "--disallowedTools " + scheduledDisallowed, "--permission-mode dontAsk"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("scheduled argv lacks %q: %s", want, joined)
		}
	}
	if strings.Contains(joined, "bypassPermissions") || strings.Contains(joined, "dangerously") {
		t.Fatalf("permission bypass in argv: %s", joined)
	}
	env, _ := os.ReadFile(filepath.Join(dir, "env"))
	for _, kv := range strings.Split(string(env), "\n") {
		if strings.HasPrefix(kv, "AGENTMGR_") && kv != "AGENTMGR_SCHEDULE_RUN_ID=run-3" {
			t.Fatalf("leaked into the worker environment: %q", kv)
		}
	}
	// Closing stdin ends the worker; exactly one turn ran.
	_ = w.Close()
	for range w.Events() {
	}
	if st := w.Exit(); st.Code == nil || *st.Code != 0 {
		t.Fatalf("exit = %+v", st)
	}
}

func TestScheduledClaudeAdmissionFailureNeverStarts(t *testing.T) {
	_, dir, err := startScheduledClaude(t, "", "TASK", func(string) error { return errors.New("store closed") })
	if err == nil || !strings.Contains(err.Error(), "store closed") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "args")); err == nil {
		t.Fatal("claude started after a failed admission")
	}
}

func TestScheduledClaudeRejectsAnotherSession(t *testing.T) {
	w, _, err := startScheduledClaude(t, "", "WRONGID", func(string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if ev, ok := nextEvent(t, w, adapter.Ready, adapter.RunCompleted, adapter.RunFailed); ok {
		t.Fatalf("a worker naming another session produced %+v", ev)
	}
}

func TestScheduledClaudeSpecValidation(t *testing.T) {
	for _, spec := range []adapter.StartSpec{
		{Scheduled: true, Prompt: "p", ResumeSessionID: "bf93b17c-f870-4822-a59e-fdb58daaa208", Admit: func(string) error { return nil }},
		{Scheduled: true, Admit: func(string) error { return nil }},
		{Scheduled: true, Prompt: "p"},
	} {
		if _, err := start("/nonexistent/claude", "", spec); err == nil || strings.Contains(err.Error(), "start claude") {
			t.Fatalf("spec %+v: err = %v", spec, err)
		}
	}
}
