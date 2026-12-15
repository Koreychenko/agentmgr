//go:build e2e

package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/claude"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// A real Claude worker: two background shells outlive the first turn, one
// ends (Claude may take a turn of its own), a controller turn runs while the
// other still runs, and release (takeover) is refused until all ended.
// Uses a real Claude login and consumes quota (AGENTMGR_E2E_MODEL, default haiku).
func TestE2EClaudeBackgroundAcrossTurns(t *testing.T) {
	if os.Getenv("AGENTMGR_E2E_CLAUDE") != "1" {
		t.Skip("set AGENTMGR_E2E_CLAUDE=1")
	}
	model := os.Getenv("AGENTMGR_E2E_MODEL")
	if model == "" {
		model = "haiku"
	}
	t.Setenv("ANTHROPIC_MODEL", model)
	for _, k := range []string{"CLAUDE_CODE_CHILD_NOTES_DIR", "AGENTMGR_SESSION_ID", "AGENTMGR_WORKER"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	bin := filepath.Join(t.TempDir(), "agentmgr")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/agentmgr").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	dir := t.TempDir()
	cfg := config.Default()
	cfg.SupervisorSocket = filepath.Join(t.TempDir(), "s.sock")
	l, err := ListenUnix(cfg.SupervisorSocket)
	if err != nil {
		t.Fatal(err)
	}
	s := New(cfg, map[protocol.AgentType]adapter.Starter{protocol.AgentClaude: claude.Starter("claude", "")}, bin, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.SetInteractive(protocol.AgentClaude, func(string) (string, []string) { return "claude", nil })
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = s.Serve(ctx, l) }()
	defer func() { cancel(); <-stopped }()

	const prompt = "Use the Bash tool with run_in_background set to true to start two separate background commands, one call each: " +
		"first `sleep 15`, then `sleep 45`. Do not wait for them and do not check on them. Then reply with just STARTED."
	if err := s.start(link.StartWorker{SessionID: "ses_test", RunID: "run_1", AgentType: protocol.AgentClaude, Cwd: dir, Prompt: prompt}); err != nil {
		t.Fatal(err)
	}

	var seq int64
	var trace []string
	var bg protocol.BackgroundPayload
	runs := map[string]int{}
	// next handles events until done returns true.
	next := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			events, wake := s.eventsAfter(seq)
			for _, ev := range events {
				seq = ev.HostSeq
				switch ev.Type {
				case protocol.EvPermissionRequired:
					var p protocol.PermissionPayload
					_ = json.Unmarshal(ev.Payload, &p)
					if p.Action != "Bash" || !strings.Contains(string(p.Input), "sleep") {
						t.Fatalf("unexpected request %s: %s", p.Action, p.Input)
					}
					if err := s.resolvePermission(link.PermissionInput{SessionID: "ses_test", PermissionID: p.PermissionID, Allow: true}); err != nil {
						t.Fatal(err)
					}
				case protocol.EvBackgroundChanged:
					bg = protocol.BackgroundPayload{}
					_ = json.Unmarshal(ev.Payload, &bg)
					x := fmt.Sprintf("background %s tasks=%d", bg.State, len(bg.Tasks))
					if bg.Turn {
						x += " +own turn"
					}
					trace = append(trace, x)
				case protocol.EvRunStarted, protocol.EvRunCompleted:
					runs[ev.RunID+" "+string(ev.Type)]++
					trace = append(trace, string(ev.Type)+" "+ev.RunID)
				case protocol.EvSessionStartFailed, protocol.EvRunFailed, protocol.EvInputRequired, protocol.EvRunCancelled, protocol.EvAgentCrashed:
					t.Fatalf("%s: %s\ntrace %q", ev.Type, ev.Payload, trace)
				case protocol.EvSessionExited:
					trace = append(trace, "session.exited "+ev.Reason)
				}
				if done() {
					break
				}
			}
			if done() {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for %s: %v\ntrace %q", what, ctx.Err(), trace)
			case <-wake:
			}
		}
	}
	refused := func(when string) {
		t.Helper()
		if err := s.release("ses_test"); protocol.CodeOf(err) != protocol.ErrBusy {
			t.Fatalf("release %s: %v\ntrace %q", when, err, trace)
		}
	}

	next("the first turn to end with both shells running", func() bool {
		return runs["run_1 run.completed"] > 0 && bg.State == protocol.BackgroundRunning && len(bg.Tasks) == 2
	})
	refused("with two background shells")
	next("the first shell to end", func() bool { return bg.State == protocol.BackgroundRunning && len(bg.Tasks) == 1 && !bg.Turn })
	refused("with one background shell")
	if err := s.send(ctx, link.SendInput{SessionID: "ses_test", RunID: "run_2", Text: "Reply with just PONG. Do not use any tool."}); err != nil {
		t.Fatal(err)
	}
	next("the controller turn to end", func() bool { return runs["run_2 run.completed"] > 0 })
	if bg.State != protocol.BackgroundRunning || len(bg.Tasks) != 1 {
		t.Fatalf("background work after the controller turn: %+v\ntrace %q", bg, trace)
	}
	refused("after the controller turn")
	next("all background work, and Claude's own turns, to end", func() bool {
		if bg.State != protocol.BackgroundNone {
			return false
		}
		// Claude's own turn on the last notification may still start;
		// release decides on the worker's current state.
		return s.release("ses_test") == nil
	})
	next("the released worker to exit", func() bool {
		return len(trace) > 0 && trace[len(trace)-1] == "session.exited released_for_handoff"
	})
	t.Logf("trace:\n  %s", strings.Join(trace, "\n  "))
}
