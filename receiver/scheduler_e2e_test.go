//go:build linux

package receiver_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Opt in with an absolute path to the just-built agentmgr. Uses real OMP
// and model credentials, but private manager/supervisor sockets and storage.
func TestScheduledTurnInOMP(t *testing.T) {
	bin := os.Getenv("AGENTMGR_SCHEDULER_E2E")
	if bin == "" {
		t.Skip("set AGENTMGR_SCHEDULER_E2E to an agentmgr binary for a live OMP test")
	}
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+root, "XDG_CONFIG_HOME="+root, "XDG_STATE_HOME="+root, "XDG_CACHE_HOME="+root, "AGENTMGR_WORKER=")
		cmd.Stderr = os.Stderr
		return cmd
	}
	serve := command("serve")
	if err := serve.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = serve.Process.Signal(os.Interrupt); _ = serve.Wait() }()
	socket := filepath.Join(root, "agentmgr", "manager.sock")
	for i := 0; ; i++ {
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if i == 200 {
			t.Fatal("isolated manager did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	session := uuid.NewString()
	word := "cobalt-" + uuid.NewString()[:8]
	task := "Reply only with the code I asked you to remember, without using tools."
	var client *manager.Client
	runOMP := func(selector, setup, expectedSchedule string) {
		t.Helper()
		omp := command("omp", "--mode", "rpc", "--no-extensions", "--no-skills", "--no-lsp", "--only-mcp=none", "--offline", "--session-dir="+filepath.Join(root, "sessions"), "--model=openai-codex/gpt-6.3-astra", selector)
		in, err := omp.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		out, err := omp.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = omp.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = in.Close(); _ = omp.Wait() }()
		scan := bufio.NewScanner(out)
		scan.Buffer(nil, 16<<20)
		var users int
		var runID, attempt string
		var marker, answered bool
		created := setup == ""
		wantUsers := 0
		if setup != "" {
			wantUsers = 1
		}
		for scan.Scan() {
			var frame struct {
				Type    string
				Message struct {
					Role, CustomType, Attribution string
					Details                       protocol.ScheduledRun
					Content                       json.RawMessage
				}
			}
			if err := json.Unmarshal(scan.Bytes(), &frame); err != nil {
				t.Fatal(err)
			}
			switch frame.Type {
			case "ready":
				if setup == "" {
					continue
				}
				if err := json.NewEncoder(in).Encode(map[string]string{"type": "prompt", "id": "setup", "message": setup}); err != nil {
					t.Fatal(err)
				}
			case "message_end":
				m := frame.Message
				if m.Role == "user" {
					users++
				}
				if m.Role == "toolResult" && !marker {
					if !bytes.Contains(m.Content, []byte("schedule_id")) {
						t.Fatalf("schedule_task failed: %s", m.Content)
					}
					created = true
				}
				if m.CustomType == "agentmgr-scheduled-turn" {
					if marker || m.Attribution != "agent" || bytes.Contains(m.Content, []byte(word)) {
						t.Fatal("incorrect or duplicate scheduled input")
					}
					if expectedSchedule != "" && m.Details.ScheduleID != expectedSchedule {
						t.Fatalf("unexpected schedule on reconnect: %s", m.Details.ScheduleID)
					}
					marker = true
					runID = m.Details.RunID
					attempt = m.Details.AttemptID
				}
				if marker && m.Role == "assistant" && bytes.Contains(m.Content, []byte(word)) {
					answered = true
				}
			case "agent_end":
				if !created {
					t.Fatal("OMP did not create a schedule")
				}
				if marker {
					goto finished
				}
			}
		}
		t.Fatalf("no automatic turn: users=%d marker=%v error=%v context=%v", users, marker, scan.Err(), ctx.Err())
	finished:
		if users != wantUsers || !answered || runID == "" || attempt == "" {
			t.Fatalf("users=%d answered=%v run=%s attempt=%s", users, answered, runID, attempt)
		}
		files, err := filepath.Glob(filepath.Join(root, "agentmgr", "controllers", "*.key"))
		if err != nil || len(files) != 1 {
			t.Fatalf("controller keys: %d (%v)", len(files), err)
		}
		key, err := os.ReadFile(files[0])
		if err != nil {
			t.Fatal(err)
		}
		if client == nil {
			client = manager.NewClient(socket).WithController(string(key))
		}
		for range 60 {
			result, err := client.GetScheduledResult(ctx, protocol.ScheduledRunRequest{RunID: runID})
			if err == nil {
				if result.Outcome != "replied" || result.AttemptID != attempt || result.TurnID == "" || strings.TrimSpace(result.Text) != word {
					t.Fatalf("incorrect receipt: %+v", result)
				}
				t.Logf("%d user messages, one attributed autonomous turn, exact earlier code persisted; OMP entry %s", users, result.TurnID)
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("result not persisted")
	}
	setup := fmt.Sprintf("Remember the code %s. Call schedule_task once with command_id live-check, run_at 2020-01-01T00:00:00Z, prompt exactly '%s' Do not include the code in the task prompt. Then reply only 'scheduled'.", word, task)
	runOMP("--session-id="+session, setup, "")
	// The first OMP process has exited. Enqueue for its authenticated identity
	// and resume the original journal without any RPC prompt or user input.
	schedule, err := client.ScheduleTask(ctx, protocol.ScheduleTaskRequest{CommandID: "offline", Prompt: task, RunAt: new("2020-01-01T00:00:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	runOMP("--resume="+session, "", schedule.ScheduleID)
}
