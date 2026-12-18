package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

func TestSchedulerToolsAndControllerIsolation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	socket := filepath.Join(dir, "manager.sock")
	st, err := store.Open(ctx, filepath.Join(dir, "manager.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := manager.New(st, config.Default(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: manager.NewHandler(svc, slog.New(slog.NewTextHandler(io.Discard, nil)))}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	const owner = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const other = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	client := manager.NewClient(socket).WithController(owner)
	// The OMP receiver registers its controller before scheduling.
	if err := client.BindSchedule(ctx, protocol.ScheduleBinding{Agent: protocol.AgentOMP, Cwd: dir}); err != nil {
		t.Fatal(err)
	}
	local, err := NewLocal(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	tools, err := local.Tools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"schedule_task": true, "list_schedules": true, "get_schedule": true, "edit_schedule": true, "pause_schedule": true, "list_scheduled_runs": true, "get_scheduled_run": true, "edit_scheduled_run": true, "reschedule_run": true, "cancel_scheduled_run": true, "get_scheduled_result": true}
	for _, tool := range tools {
		delete(want, tool.Name)
	}
	if len(want) != 0 {
		t.Fatalf("missing scheduler tools: %v", want)
	}

	past := time.Now().Add(-time.Minute).Format(time.RFC3339)
	created := callSchedulerTool(t, ctx, local, "schedule_task", map[string]any{"command_id": "schedule-create", "prompt": "scheduled prompt", "run_at": past, "cron": nil, "timezone": nil})
	var schedule protocol.Schedule
	if err := json.Unmarshal(created, &schedule); err != nil || schedule.ScheduleID == "" {
		t.Fatalf("schedule_task returned invalid schedule: %s (%v)", created, err)
	}
	listed := callSchedulerTool(t, ctx, local, "list_schedules", map[string]any{})
	var schedules protocol.Schedules
	if err := json.Unmarshal(listed, &schedules); err != nil || len(schedules.Schedules) != 1 {
		t.Fatalf("list_schedules did not return created schedule: %s (%v)", listed, err)
	}

	otherLocal, err := NewLocal(ctx, manager.NewClient(socket).WithController(other))
	if err != nil {
		t.Fatal(err)
	}
	defer otherLocal.Close()
	assertToolError(t, ctx, otherLocal, "get_schedule", map[string]any{"schedule_id": schedule.ScheduleID})
	assertToolError(t, ctx, otherLocal, "edit_schedule", map[string]any{"command_id": "other-edit", "schedule_id": schedule.ScheduleID, "prompt": "spoof"})
	assertToolError(t, ctx, otherLocal, "pause_schedule", map[string]any{"command_id": "other-pause", "schedule_id": schedule.ScheduleID, "paused": true})

	// A caller-supplied owner is not part of the typed input schema and cannot
	// be used to list another controller's schedules.
	assertToolError(t, ctx, otherLocal, "get_schedule", map[string]any{"schedule_id": schedule.ScheduleID, "owner": owner})

	unbound, err := NewLocal(ctx, manager.NewClient(socket))
	if err != nil {
		t.Fatal(err)
	}
	defer unbound.Close()
	assertToolError(t, ctx, unbound, "list_schedules", map[string]any{})
	call := func(tool string, args map[string]any) json.RawMessage {
		return callSchedulerTool(t, ctx, local, tool, args)
	}
	replayed := call("schedule_task", map[string]any{"command_id": "schedule-create", "prompt": "scheduled prompt", "run_at": past})
	if !bytes.Equal(created, replayed) {
		t.Fatalf("command replay: %s vs %s", created, replayed)
	}
	assertToolError(t, ctx, local, "schedule_task", map[string]any{"command_id": "schedule-create", "prompt": "different", "run_at": past})
	call("edit_schedule", map[string]any{"schedule_id": schedule.ScheduleID, "command_id": "update", "prompt": "new series prompt"})
	call("pause_schedule", map[string]any{"schedule_id": schedule.ScheduleID, "command_id": "pause", "paused": true})
	var runs protocol.ScheduledRuns
	if err := json.Unmarshal(call("list_scheduled_runs", map[string]any{}), &runs); err != nil || len(runs.Runs) != 1 || runs.Runs[0].Prompt != "new series prompt" {
		t.Fatalf("runs: %+v, %v", runs, err)
	}
	runID := runs.Runs[0].RunID
	key := map[string]any{"run_id": runID}
	assertToolError(t, ctx, otherLocal, "get_scheduled_run", key)
	assertToolError(t, ctx, otherLocal, "edit_scheduled_run", map[string]any{"run_id": runID, "command_id": "edit", "prompt": "steal"})
	assertToolError(t, ctx, otherLocal, "reschedule_run", map[string]any{"run_id": runID, "command_id": "move", "run_at": past})
	assertToolError(t, ctx, otherLocal, "cancel_scheduled_run", map[string]any{"run_id": runID, "command_id": "cancel"})
	otherRuns := callSchedulerTool(t, ctx, otherLocal, "list_scheduled_runs", map[string]any{"schedule_id": schedule.ScheduleID})
	if err := json.Unmarshal(otherRuns, &runs); err != nil || len(runs.Runs) != 0 {
		t.Fatalf("leaked runs: %s", otherRuns)
	}
	call("edit_scheduled_run", map[string]any{"run_id": runID, "command_id": "edit", "prompt": "one occurrence"})
	call("reschedule_run", map[string]any{"run_id": runID, "command_id": "move", "run_at": "2020-01-01T00:00:00Z"})
	call("edit_schedule", map[string]any{"schedule_id": schedule.ScheduleID, "command_id": "move-series", "run_at": "2040-01-01T00:00:00Z"})
	var def protocol.Schedule
	if err := json.Unmarshal(call("get_schedule", map[string]any{"schedule_id": schedule.ScheduleID}), &def); err != nil || def.Prompt != "new series prompt" || def.RunAt != "2040-01-01T00:00:00Z" || !def.Paused {
		t.Fatalf("override changed schedule: %+v", def)
	}

	// Execution, results and notices are the daemon's (manager tests); here
	// only the owner may read a run's result.
	assertToolError(t, ctx, otherLocal, "get_scheduled_result", key)
	call("schedule_task", map[string]any{"command_id": "second", "prompt": "cancel me", "cron": "0 9 * * *", "timezone": "Europe/Paris"})
	if err := json.Unmarshal(call("list_scheduled_runs", map[string]any{}), &runs); err != nil || len(runs.Runs) != 2 {
		t.Fatal("missing recurring run")
	}
	if !bytes.Contains(call("cancel_scheduled_run", map[string]any{"command_id": "cancel", "run_id": runs.Runs[0].RunID}), []byte(`"cancelled"`)) {
		t.Fatal("not cancelled")
	}
}

func callSchedulerTool(t *testing.T, ctx context.Context, local *Local, name string, args map[string]any) json.RawMessage {
	t.Helper()
	result, err := local.Call(ctx, name, mustJSON(t, args))
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError {
		text := ""
		if len(result.Content) > 0 {
			if c, ok := result.Content[0].(*mcp.TextContent); ok {
				text = c.Text
			}
		}
		t.Fatalf("%s failed: %s", name, text)
	}
	for _, item := range result.Content {
		if text, ok := item.(*mcp.TextContent); ok && json.Valid([]byte(text.Text)) {
			return json.RawMessage(text.Text)
		}
	}
	t.Fatalf("%s returned no JSON content", name)
	return nil
}

func assertToolError(t *testing.T, ctx context.Context, local *Local, name string, args map[string]any) {
	t.Helper()
	result, err := local.Call(ctx, name, mustJSON(t, args))
	if err != nil {
		t.Fatal(err)
	}
	if !result.IsError {
		t.Fatalf("%s unexpectedly succeeded", name)
	}
}

func mustJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
