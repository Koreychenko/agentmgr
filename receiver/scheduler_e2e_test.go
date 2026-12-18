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

// workerSaved reports whether a saved OMP session journal names the worker.
func workerSaved(t *testing.T, dir, worker string) bool {
	t.Helper()
	found := false
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".jsonl") {
			return nil
		}
		f, err := os.Open(path)
		if err != nil {
			return nil
		}
		defer f.Close()
		head := bufio.NewScanner(f)
		head.Buffer(nil, 1<<20)
		if strings.Contains(path, worker) || (head.Scan() && strings.Contains(head.Text(), worker)) {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

type noticeFrame struct {
	Content json.RawMessage
	Details struct {
		RunID           string `json:"run_id"`
		AttemptID       string `json:"attempt_id"`
		WorkerSessionID string `json:"worker_session_id"`
		ScheduleID      string `json:"schedule_id"`
		Outcome         string `json:"outcome"`
	}
}

type controllerRun struct {
	users    int
	toolText []string
	notices  []noticeFrame
}

// Opt in with an absolute path to the just-built agentmgr. Uses real OMP and
// model credentials, but a private daemon, sockets and storage. The scheduled
// occurrence becomes due only after the controller has exited: the daemon
// must run it in a fresh, saved, isolated OMP worker, and the controller only
// receives the stored result's notice when it is resumed, exactly once.
func TestScheduledRunExecutesWhileControllerClosed(t *testing.T) {
	bin := os.Getenv("AGENTMGR_SCHEDULER_E2E")
	if bin == "" {
		t.Skip("set AGENTMGR_SCHEDULER_E2E to an agentmgr binary for a live OMP test")
	}
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Second)
	defer cancel()
	model := "--model=openai-codex/gpt-6.3-astra"
	quiet := []string{"--no-extensions", "--no-skills", "--no-lsp", "--only-mcp=none", "--offline"}
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+root, "XDG_CONFIG_HOME="+root, "XDG_STATE_HOME="+root, "XDG_CACHE_HOME="+root,
			"AGENTMGR_WORKER=", "AGENTMGR_SCHEDULE_WORKER_ARGS=")
		cmd.Stderr = os.Stderr
		return cmd
	}
	// Worker test flags belong to the private daemon, never the controller.
	workerArgs, _ := json.Marshal(append([]string{model, "--auto-approve"}, quiet...))
	serve := command("serve")
	serve.Env = append(serve.Env, "AGENTMGR_SCHEDULE_WORKER_ARGS="+string(workerArgs))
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
	sessions := filepath.Join(root, "sessions")
	session := uuid.NewString()
	word := "cobalt-" + uuid.NewString()[:8]
	// The worker must not see the controller's history, so it cannot know the
	// code; it proves tool access under its worker credential instead.
	task := "If you know a code word from an earlier conversation, reply with only that word. Otherwise read the AGENTMGR_SCHEDULE_RUN_ID environment variable with bash, call get_scheduled_run with that run_id, and reply with only its schedule_id."

	// controller runs `agentmgr omp` in RPC mode. With setup it sends one
	// prompt and returns after that turn; with window it watches for that
	// long; otherwise it returns after the turn a result notice started.
	controller := func(selector, setup string, window time.Duration) controllerRun {
		t.Helper()
		args := append([]string{"omp", "--mode", "rpc", "--session-dir=" + sessions, model}, quiet...)
		omp := command(append(args, selector)...)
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
		defer func() {
			_ = in.Close()
			done := make(chan struct{})
			go func() { _ = omp.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(15 * time.Second):
				_ = omp.Process.Kill()
				<-done
			}
		}()
		frames := make(chan []byte)
		go func() {
			defer close(frames)
			scan := bufio.NewScanner(out)
			scan.Buffer(nil, 16<<20)
			for scan.Scan() {
				frames <- bytes.Clone(scan.Bytes())
			}
		}()
		var timer <-chan time.Time
		if window > 0 {
			timer = time.After(window)
		}
		var r controllerRun
		for {
			select {
			case <-timer:
				return r
			case <-ctx.Done():
				t.Fatalf("controller timed out: %+v", r)
			case raw, ok := <-frames:
				if !ok {
					t.Fatalf("controller exited early: %+v", r)
				}
				var frame struct {
					Type    string
					Message struct {
						Role, CustomType, Attribution string
						Details                       json.RawMessage
						Content                       json.RawMessage
					}
				}
				if err := json.Unmarshal(raw, &frame); err != nil {
					t.Fatal(err)
				}
				switch frame.Type {
				case "ready":
					if setup != "" {
						if err := json.NewEncoder(in).Encode(map[string]string{"type": "prompt", "id": "setup", "message": setup}); err != nil {
							t.Fatal(err)
						}
					}
				case "message_end":
					m := frame.Message
					switch {
					case m.Role == "user":
						r.users++
					case m.Role == "toolResult":
						r.toolText = append(r.toolText, string(m.Content))
					case m.CustomType == "agentmgr-scheduled-turn":
						t.Fatal("scheduled job injected into the controller transcript")
					case m.CustomType == "agentmgr-scheduled-result":
						if m.Attribution != "agent" {
							t.Fatalf("notice not agent-attributed: %s", m.Content)
						}
						n := noticeFrame{Content: m.Content}
						if err := json.Unmarshal(m.Details, &n.Details); err != nil {
							t.Fatal(err)
						}
						r.notices = append(r.notices, n)
					}
				case "agent_end":
					if window == 0 && (setup != "" || len(r.notices) > 0) {
						return r
					}
				}
			}
		}
	}

	// 1. The controller schedules for the far future, then exits.
	runAt := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	setup := fmt.Sprintf("Remember the code %s. Call schedule_task once with command_id live-check, run_at %s, prompt exactly '%s' Do not include the code in the task prompt. Then reply only 'scheduled'.", word, runAt, task)
	first := controller("--session-id="+session, setup, 0)
	if first.users != 1 || len(first.notices) != 0 || len(first.toolText) == 0 || !strings.Contains(strings.Join(first.toolText, "\n"), "schedule_id") {
		t.Fatalf("schedule_task did not succeed: %+v", first)
	}
	keys, err := filepath.Glob(filepath.Join(root, "agentmgr", "controllers", "*.key"))
	if err != nil || len(keys) != 1 {
		t.Fatalf("controller keys: %d (%v)", len(keys), err)
	}
	key, err := os.ReadFile(keys[0])
	if err != nil {
		t.Fatal(err)
	}
	client := manager.NewClient(socket).WithController(string(key))
	runs, err := client.ListScheduledRuns(ctx, protocol.ListScheduledRunsRequest{})
	if err != nil || len(runs.Runs) != 1 {
		t.Fatalf("runs: %+v (%v)", runs, err)
	}
	runID := runs.Runs[0].RunID
	if _, err := client.GetScheduledResult(ctx, protocol.ScheduledRunRequest{RunID: runID}); err == nil {
		t.Fatal("ran before it was due")
	}

	// 2. Only now, with no controller process left, the run becomes due.
	due := time.Now().Add(3 * time.Second).UTC().Format(time.RFC3339)
	if _, err := client.RescheduleRun(ctx, protocol.RescheduleRunRequest{CommandID: "e2e-due", RunID: runID, RunAt: due}); err != nil {
		t.Fatal(err)
	}
	var result protocol.ScheduledResult
	for {
		if result, err = client.GetScheduledResult(ctx, protocol.ScheduledRunRequest{RunID: runID}); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("daemon did not run the scheduled task while the controller was closed: %v", err)
		case <-time.After(time.Second):
		}
	}
	run, err := client.GetScheduledRun(ctx, protocol.ScheduledRunRequest{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	worker := result.WorkerSessionID
	if result.Outcome != "replied" || worker == "" || run.WorkerSessionID != worker || !strings.Contains(result.TurnID, worker) ||
		result.Prompt != task || strings.Contains(result.Text, word) || strings.TrimSpace(result.Text) != run.ScheduleID {
		t.Fatalf("incorrect result: %+v (run %+v)", result, run)
	}
	if !workerSaved(t, sessions, worker) {
		t.Fatalf("worker session %s was not saved next to the controller's sessions", worker)
	}

	// 3. Resuming the controller, with no prompt, delivers the notice once.
	resumed := controller("--resume="+session, "", 0)
	if resumed.users != 0 || len(resumed.notices) != 1 {
		t.Fatalf("resume: users=%d notices=%d", resumed.users, len(resumed.notices))
	}
	n := resumed.notices[0]
	if n.Details.RunID != runID || n.Details.AttemptID != result.AttemptID || n.Details.WorkerSessionID != worker ||
		n.Details.ScheduleID != run.ScheduleID || n.Details.Outcome != "replied" {
		t.Fatalf("notice details: %+v", n.Details)
	}
	for _, want := range []string{runID, result.AttemptID, worker, `get_scheduled_result(run_id=\"` + runID + `\")`} {
		if !bytes.Contains(n.Content, []byte(want)) {
			t.Fatalf("notice lacks %s: %s", want, n.Content)
		}
	}
	if bytes.Contains(n.Content, []byte(word)) || bytes.Contains(n.Content, key) {
		t.Fatalf("notice leaks: %s", n.Content)
	}

	// 4. The notice was consumed: another resume shows nothing new.
	again := controller("--resume="+session, "", 8*time.Second)
	if again.users != 0 || len(again.notices) != 0 {
		t.Fatalf("notice repeated: %+v", again)
	}
	t.Logf("daemon ran isolated worker %s while the controller was closed; one notice on resume", worker)
}
