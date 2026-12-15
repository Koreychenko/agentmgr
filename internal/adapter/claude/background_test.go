package claude

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

func newTestWorker() *worker {
	return &worker{em: adapter.NewEmitter(), usage: adapter.UsageTracker{SubagentsCounted: true}}
}

func feed(t *testing.T, w *worker, lines ...string) {
	t.Helper()
	for _, line := range lines {
		var f streamFrame
		if err := json.Unmarshal([]byte(line), &f); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		w.handle(f)
	}
}

// drain returns the events emitted so far, written as short strings: the
// background state with its task IDs, or the turn event.
func drain(w *worker) []string {
	var out []string
	for {
		select {
		case ev := <-w.em.C():
			switch ev.Kind {
			case adapter.Background:
				s := "bg:" + string(ev.Background.State)
				for _, t := range ev.Background.Tasks {
					s += " " + t.ID + "/" + t.Kind
				}
				out = append(out, s)
			case adapter.RunCompleted:
				out = append(out, "run:completed")
			case adapter.Ready:
				out = append(out, "ready")
			case adapter.TurnStarted:
				out = append(out, "turn")
			case adapter.TurnExpected:
				out = append(out, "expect")
			}
		default:
			return out
		}
	}
}

func eq(a, b []string) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

// The fixture is a capture of Claude Code 2.1.347 in stream-json mode (paths
// redacted): two background shells started in the first turn, the first
// ending after the turn and starting a turn of its own, a controller turn
// while the second still runs, the second ending (another turn of its own),
// then a repeated initialize answered with an empty level.
func TestClaudeBackgroundCapturedLifecycle(t *testing.T) {
	f, err := os.Open("testdata/background_lifecycle.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := newTestWorker()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		feed(t, w, sc.Text())
	}
	got := drain(w)
	want := []string{"ready", "turn",
		"bg:running b3wic8zj5/shell",
		"bg:running b3wic8zj5/shell b7nw77w33/shell",
		"run:completed", // STARTED: the turn ends, both shells still run
		// A ends outside a turn: Claude announces its own turn before
		// the level drops, then takes it.
		"expect", "bg:running b7nw77w33/shell",
		"turn", "run:completed",
		"turn", "run:completed", // PING: B still runs across this turn
		"expect", "bg:none",
		"turn", "run:completed", // Claude's own turn about B's notification
	}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

func TestClaudeBackgroundLevelDecides(t *testing.T) {
	w := newTestWorker()
	level := func(ids ...string) string {
		var tasks []string
		for _, id := range ids {
			tasks = append(tasks, fmt.Sprintf(`{"task_id":%q,"run_id":"r-%s","task_type":"local_bash","description":"secret command"}`, id, id))
		}
		return `{"type":"system","subtype":"background_tasks_changed","tasks":[` + strings.Join(tasks, ",") + `]}`
	}
	feed(t, w,
		// Order against task_started is unspecified: an edge first is fine.
		`{"type":"system","subtype":"task_started","task_id":"a","is_backgrounded":true,"task_type":"local_bash"}`,
		level("a"),
		level("a"), // duplicate: no new event
		`{"type":"system","subtype":"task_started","task_id":"b","is_backgrounded":true,"task_type":"local_bash"}`,
		level("a", "b"),
		// a's notification must not hide b, and a late or duplicate
		// notification changes nothing once the level is known.
		`{"type":"system","subtype":"task_notification","task_id":"a","status":"completed"}`,
		level("b"),
		`{"type":"system","subtype":"task_notification","task_id":"a","status":"completed"}`,
		// A late task_started for a task the level no longer lists.
		`{"type":"system","subtype":"task_started","task_id":"a","is_backgrounded":true,"task_type":"local_bash"}`,
		// b leaves the level with no notification at all (its process ended).
		level(),
	)
	got := drain(w)
	// Ends outside a turn announce Claude's own turn, a repeated one does not.
	want := []string{"bg:unknown", "bg:running a/shell", "bg:running a/shell b/shell", "expect", "bg:running b/shell", "bg:none"}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

func TestClaudeBackgroundAmbientAndKinds(t *testing.T) {
	w := newTestWorker()
	feed(t, w,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"m","task_type":"dream","ambient":true}]}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"m","task_type":"dream","ambient":true},{"task_id":"s","task_type":"local_agent"},{"task_id":"x","task_type":"something_new"}]}`,
	)
	got := drain(w)
	want := []string{"bg:running s/subagent x/other"}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

// Without a level (a CLI that predates it) a background task is unknown,
// never running; its reported end clears it.
func TestClaudeBackgroundWithoutLevel(t *testing.T) {
	w := newTestWorker()
	feed(t, w,
		`{"type":"system","subtype":"task_started","task_id":"f","is_backgrounded":false,"subagent_type":"general-purpose"}`,
		`{"type":"system","subtype":"task_started","task_id":"g","subagent_type":"general-purpose"}`,
		`{"type":"system","subtype":"task_updated","task_id":"f","patch":{"is_backgrounded":true}}`,
		`{"type":"system","subtype":"task_started","task_id":"b","is_backgrounded":true,"task_type":"local_bash"}`,
		`{"type":"system","subtype":"task_updated","task_id":"f","patch":{"status":"completed"}}`,
		`{"type":"system","subtype":"task_notification","task_id":"f","status":"completed"}`,
		`{"type":"system","subtype":"task_notification","task_id":"b","status":"failed"}`,
	)
	got := drain(w)
	want := []string{"bg:unknown", "expect", "expect", "bg:none"}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

func TestClaudeBackgroundUnreadableLevel(t *testing.T) {
	w := newTestWorker()
	feed(t, w,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"a","task_type":"local_bash"}]}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":{"oops":1}}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[]}`,
	)
	got := drain(w)
	want := []string{"bg:running a/shell", "bg:unknown", "bg:none"}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

// Reported tasks never carry descriptions or commands.
func TestClaudeBackgroundSanitized(t *testing.T) {
	w := newTestWorker()
	feed(t, w, `{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"a","run_id":"r1","task_type":"local_bash","description":"curl secret"}]}`)
	ev := <-w.em.C()
	b, _ := json.Marshal(ev.Background)
	if strings.Contains(string(b), "secret") || ev.Background.State != protocol.BackgroundRunning {
		t.Fatalf("payload %s", b)
	}
}

// A background task that ends during a turn after its last model output is
// taken in a turn of Claude's own after it: announced at the result. One the
// model sees in the same turn is not.
func TestClaudeBackgroundNoticeDuringTurn(t *testing.T) {
	w := newTestWorker()
	feed(t, w,
		`{"type":"system","subtype":"init","session_id":"s"}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"a","task_type":"local_bash"},{"task_id":"b","task_type":"local_bash"}]}`,
		`{"type":"system","subtype":"task_notification","task_id":"a","status":"completed"}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"b","task_type":"local_bash"}]}`,
		`{"type":"assistant","message":{"content":[{"type":"text","text":"a is done"}]}}`,
		`{"type":"system","subtype":"task_notification","task_id":"b","status":"completed"}`,
		`{"type":"system","subtype":"background_tasks_changed","tasks":[]}`,
		`{"type":"result","subtype":"success","result":"ok"}`,
		// A foreground task's notification in a turn announces nothing.
		`{"type":"system","subtype":"init","session_id":"s"}`,
		`{"type":"system","subtype":"task_started","task_id":"f","is_backgrounded":false}`,
		`{"type":"system","subtype":"task_notification","task_id":"f","status":"completed"}`,
		`{"type":"result","subtype":"success","result":"ok"}`,
	)
	got := drain(w)
	want := []string{"ready", "turn", "bg:running a/shell b/shell", "bg:running b/shell", "bg:none", "run:completed", "expect",
		"turn", "run:completed"}
	if !eq(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}
