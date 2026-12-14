//go:build e2e

package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/claude"
	"github.com/koreychenko/agentmgr/internal/adapter/codex"
	"github.com/koreychenko/agentmgr/internal/adapter/omp"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Uses real logins and quota. The second prompt does not contain the answer.
func TestE2EResume(t *testing.T) {
	if os.Getenv("AGENTMGR_E2E_RESUME") != "1" {
		t.Skip("set AGENTMGR_E2E_RESUME=1")
	}
	bin := filepath.Join(t.TempDir(), "agentmgr")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/agentmgr").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	starters := map[protocol.AgentType]adapter.Starter{
		protocol.AgentClaude: claude.Starter("claude", "auto"),
		protocol.AgentOMP:    omp.Starter("omp"),
		protocol.AgentCodex:  codex.Starter("codex"),
	}
	for agent := range starters {
		t.Run(string(agent), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			dir := t.TempDir()
			id, word := uuid.NewString(), uuid.NewString()[:8]
			args := []string{"-p", "--session-id", id}
			if agent == protocol.AgentCodex {
				args = []string{"exec", "--skip-git-repo-check", "--json"}
			}
			cmd := exec.CommandContext(ctx, string(agent), append(args, "Remember the codeword "+word+". Say only OK. Do not use any tools.")...)
			cmd.Dir = dir
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("seed: %v: %.250s", err, out)
			}
			if agent == protocol.AgentCodex {
				var frame struct {
					ID string `json:"thread_id"`
				}
				if err := json.NewDecoder(bytes.NewReader(out)).Decode(&frame); err != nil || frame.ID == "" {
					t.Fatalf("missing thread: %v", err)
				}
				id = frame.ID
			}
			cfg := config.Default()
			cfg.SupervisorSocket = filepath.Join(dir, "s.sock")
			l, err := ListenUnix(cfg.SupervisorSocket)
			if err != nil {
				t.Fatal(err)
			}
			s := New(cfg, starters, bin, slog.New(slog.NewTextHandler(io.Discard, nil)))
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = s.Serve(ctx, l) }()
			defer func() { cancel(); <-stopped }()
			in := link.StartWorker{SessionID: "ses_test", RunID: "run_test", AgentType: agent, Cwd: dir, ResumeSessionID: id,
				Prompt: "Call report_task_complete with just the codeword from my previous message as summary, then repeat it in your final answer. Use no other tools."}
			body, _ := json.Marshal(in)
			if _, err := s.Handle(ctx, link.OpResumeWorker, body); err != nil {
				t.Fatal(err)
			}
			var seq int64
			var ready, reported bool
			for {
				events, wake := s.eventsAfter(seq)
				for _, ev := range events {
					seq = ev.HostSeq
					switch ev.Type {
					case protocol.EvSessionReady:
						ready = bytes.Contains(ev.Payload, []byte(id))
					case protocol.EvTaskCompleted:
						reported = bytes.Contains(ev.Payload, []byte(word))
					case protocol.EvRunCompleted:
						if !ready || !reported {
							t.Fatalf("ready=%t reported=%t: %.250s", ready, reported, ev.Payload)
						}
						return
					case protocol.EvSessionStartFailed, protocol.EvRunFailed, protocol.EvSessionExited, protocol.EvPermissionRequired, protocol.EvInputRequired:
						t.Fatalf("%s: %.350s", ev.Type, ev.Payload)
					}
				}
				select {
				case <-wake:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		})
	}
}
