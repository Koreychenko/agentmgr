package mcpserver

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

type seenRequest struct {
	path, bearer string
	body         string
}

// recordingManager answers every scheduler request with {} and records it.
func recordingManager(t *testing.T) (*manager.Client, func() []seenRequest) {
	t.Helper()
	dir, err := os.MkdirTemp("", "mcp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "m.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var seen []seenRequest
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, seenRequest{r.URL.Path, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), string(body)})
		mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return manager.NewClient(socket), func() []seenRequest {
		mu.Lock()
		defer mu.Unlock()
		out := append([]seenRequest{}, seen...)
		seen = nil
		return out
	}
}

func connectNative(t *testing.T, c *manager.Client, s turnsched.Sessions) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	st, ct := mcp.NewInMemoryTransports()
	if _, err := NewNative(c, s).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func callMeta(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any, meta mcp.Meta) *mcp.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args, Meta: meta})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

const (
	threadA = "0b6c9a52-0d8e-4f0f-9b38-1b0c8f6f2a11"
	threadB = "11111111-2222-4333-8444-555555555555"
)

func codexMeta(id string) mcp.Meta {
	return mcp.Meta{"threadId": id, "x-codex-turn-metadata": map[string]any{"thread_id": id, "thread_source": "user"}}
}

func TestNativeSchedulerCallsAreBoundToTheCallingSession(t *testing.T) {
	c, seen := recordingManager(t)
	s := turnsched.Sessions{Dir: t.TempDir(), Agent: protocol.AgentCodex}
	for _, id := range []string{threadA, threadB} {
		if err := s.Register(id, turnsched.Registration{Cwd: "/work/" + id}); err != nil {
			t.Fatal(err)
		}
	}
	cs := connectNative(t, c, s)
	task := map[string]any{"command_id": "c1", "prompt": "p", "run_at": "2040-01-01T00:00:00Z"}

	// No harness metadata: refused before anything reaches the manager, and
	// arguments cannot name an owner.
	if res := callMeta(t, cs, "schedule_task", map[string]any{"command_id": "c0", "prompt": "p", "run_at": "2040-01-01T00:00:00Z", "owner": threadA}, nil); !res.IsError {
		t.Fatal("unbound schedule_task accepted")
	}
	if got := seen(); len(got) != 0 {
		t.Fatalf("unbound call reached the manager: %+v", got)
	}

	if res := callMeta(t, cs, "schedule_task", task, codexMeta(threadA)); res.IsError {
		t.Fatalf("schedule_task: %+v", res.Content)
	}
	got := seen()
	if len(got) != 2 || got[0].path != "/v1/scheduler/bind" || got[1].path != "/v1/scheduler/schedule_task" ||
		len(got[0].bearer) != 64 || got[0].bearer != got[1].bearer {
		t.Fatalf("schedule_task must bind first, as the session: %+v", got)
	}
	var b protocol.ScheduleBinding
	if err := json.Unmarshal([]byte(got[0].body), &b); err != nil || b.Agent != protocol.AgentCodex || b.Cwd != "/work/"+threadA {
		t.Fatalf("binding %s", got[0].body)
	}
	if strings.Contains(got[0].body+got[1].body, got[0].bearer) {
		t.Fatal("capability leaked into a request body")
	}
	ownerA := got[0].bearer

	// Another thread of the same server is another owner; reads do not bind.
	if res := callMeta(t, cs, "list_schedules", map[string]any{}, codexMeta(threadB)); res.IsError {
		t.Fatal(res.Content)
	}
	got = seen()
	if len(got) != 1 || got[0].path != "/v1/scheduler/list_schedules" || got[0].bearer == ownerA || len(got[0].bearer) != 64 {
		t.Fatalf("list_schedules: %+v", got)
	}
	if res := callMeta(t, cs, "list_schedules", map[string]any{}, codexMeta(threadA)); res.IsError || seen()[0].bearer != ownerA {
		t.Fatal("same session, different capability")
	}

	// A session whose project directory was never registered cannot schedule.
	const unregistered = "22222222-2222-4333-8444-555555555555"
	if res := callMeta(t, cs, "schedule_task", task, codexMeta(unregistered)); !res.IsError {
		t.Fatal("unregistered session scheduled")
	}
	if got := seen(); len(got) != 0 {
		t.Fatalf("unregistered schedule_task reached the manager: %+v", got)
	}
}

// One Claude MCP process outlives /clear: each call is bound by its own
// PreToolUse record, never by a session remembered from an earlier call.
func TestNativeClaudeCallsFollowTheirHook(t *testing.T) {
	c, seen := recordingManager(t)
	s := turnsched.Sessions{Dir: t.TempDir(), Agent: protocol.AgentClaude}
	const launch = "launch_test"
	t.Setenv("AGENTMGR_CLAUDE_LAUNCH", launch)
	cs := connectNative(t, c, s)
	task := map[string]any{"command_id": "c1", "prompt": "p", "run_at": "2040-01-01T00:00:00Z"}
	bearers := map[string]string{}
	for i, id := range []string{threadA, threadB} {
		tool := "toolu_" + id
		if err := s.ObserveClaude(turnsched.ClaudeHook{SessionID: id, Event: "PreToolUse", ToolID: tool, Cwd: "/p"}, launch, "/p"); err != nil {
			t.Fatal(err)
		}
		if res := callMeta(t, cs, "schedule_task", task, mcp.Meta{"claudecode/toolUseId": tool}); res.IsError {
			t.Fatalf("call %d: %+v", i, res.Content)
		}
		got := seen()
		if len(got) != 2 || got[0].path != "/v1/scheduler/bind" {
			t.Fatalf("call %d: %+v", i, got)
		}
		bearers[id] = got[1].bearer
		// The record is single-use.
		if res := callMeta(t, cs, "list_schedules", map[string]any{}, mcp.Meta{"claudecode/toolUseId": tool}); !res.IsError {
			t.Fatal("PreToolUse record reused")
		}
	}
	if bearers[threadA] == bearers[threadB] {
		t.Fatal("two Claude sessions share an owner")
	}
}

func TestSchedulerToolDescriptionsCoverAllHarnesses(t *testing.T) {
	c, _ := recordingManager(t)
	cs := connectNative(t, c, turnsched.Sessions{})
	tools, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, tl := range tools.Tools {
		for _, name := range SchedulerTools {
			if tl.Name == name {
				found++
			}
		}
		if tl.Name == "schedule_task" {
			for _, want := range []string{"same harness", "Claude Code", "Codex", "OpenCode", "while this session is closed", "get_scheduled_result", "notice"} {
				if !strings.Contains(tl.Description, want) {
					t.Errorf("schedule_task description lacks %q", want)
				}
			}
			if strings.Contains(tl.Description, "OMP subagent") {
				t.Error("schedule_task still describes OMP-only execution")
			}
		}
	}
	if found != len(SchedulerTools) {
		t.Fatalf("%d of %d scheduler tools listed", found, len(SchedulerTools))
	}
}
