//go:build e2e

package supervisor

import (
	"context"
	"encoding/json"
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

// Uses a real Claude login and consumes quota. Never select a persistent update.
func TestE2EClaudePermissions(t *testing.T) {
	if os.Getenv("AGENTMGR_E2E_CLAUDE") != "1" {
		t.Skip("set AGENTMGR_E2E_CLAUDE=1")
	}
	bin := filepath.Join(t.TempDir(), "agentmgr")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/agentmgr").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, tc := range []struct {
		name, mode string
		prompts    int
	}{{"once", "manual", 2}, {"session", "manual", 1}, {"auto", "auto", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			dir := t.TempDir()
			cfg := config.Default()
			cfg.SupervisorSocket = filepath.Join(t.TempDir(), "s.sock")
			l, err := ListenUnix(cfg.SupervisorSocket)
			if err != nil {
				t.Fatal(err)
			}
			s := New(cfg, map[protocol.AgentType]adapter.Starter{protocol.AgentClaude: claude.Starter("claude", tc.mode)}, bin, slog.New(slog.NewTextHandler(io.Discard, nil)))
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = s.Serve(ctx, l) }()
			defer func() { cancel(); <-stopped }()
			const prompt = "Use Write to create first.txt containing exactly ok. Wait for success, then use Write to create second.txt containing exactly ok. No Bash, no retries. Reply done."
			if err := s.start(link.StartWorker{SessionID: "ses_test", RunID: "run_test", AgentType: protocol.AgentClaude, Cwd: dir, Prompt: prompt}); err != nil {
				t.Fatal(err)
			}
			var seq int64
			count := 0
			for {
				events, wake := s.eventsAfter(seq)
				for _, ev := range events {
					seq = ev.HostSeq
					switch ev.Type {
					case protocol.EvPermissionRequired:
						var p protocol.PermissionPayload
						if err := json.Unmarshal(ev.Payload, &p); err != nil {
							t.Fatal(err)
						}
						var in struct {
							Path    string `json:"file_path"`
							Content string `json:"content"`
						}
						names := []string{"first.txt", "second.txt"}
						if p.Action != "Write" || count >= tc.prompts || json.Unmarshal(p.Input, &in) != nil || in.Path != filepath.Join(dir, names[count]) || strings.TrimSuffix(in.Content, "\n") != "ok" {
							t.Fatalf("unexpected request %s: %s", p.Action, p.Input)
						}
						decision := link.PermissionInput{SessionID: "ses_test", PermissionID: p.PermissionID, Allow: true}
						if tc.name == "session" {
							for _, o := range p.Options {
								var u map[string]string
								if json.Unmarshal(o.Update, &u) == nil && len(u) == 3 && u["type"] == "setMode" && u["destination"] == "session" && u["mode"] == "acceptEdits" {
									decision.Option = o.ID
									break
								}
							}
							if decision.Option == "" {
								t.Fatal("no session-only acceptEdits option")
							}
						}
						if err := s.resolvePermission(decision); err != nil {
							t.Fatal(err)
						}
						count++
					case protocol.EvSessionStartFailed, protocol.EvRunFailed, protocol.EvInputRequired, protocol.EvRunCancelled:
						t.Fatalf("%s: %s", ev.Type, ev.Payload)
					case protocol.EvRunCompleted:
						t.Logf("%s: %d prompts", tc.mode, count)
						if count != tc.prompts {
							t.Fatalf("want %d prompts: %s", tc.prompts, ev.Payload)
						}
						for _, name := range []string{"first.txt", "second.txt"} {
							b, err := os.ReadFile(filepath.Join(dir, name))
							if err != nil || strings.TrimSuffix(string(b), "\n") != "ok" {
								t.Fatalf("%s: %v, result %s", name, err, ev.Payload)
							}
						}
						return
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-wake:
				}
			}
		})
	}
}
