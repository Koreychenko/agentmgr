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
	"strings"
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

	// Use the adapter protocol over the same private socket, not a result-writing tool.
	httpClient := http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}}
	defer httpClient.CloseIdleConnections()
	post := func(token, op string, body any, success bool) protocol.ScheduledRun {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", "http://agentmgr/v1/scheduler/"+op, bytes.NewReader(mustJSON(t, body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if (resp.StatusCode == 200) != success {
			t.Fatalf("%s returned %d", op, resp.StatusCode)
		}
		var r protocol.ScheduledRun
		if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := post(owner, "claim", protocol.ScheduledClaim{AttemptID: protocol.NewID("attempt")}, true); r.RunID != "" {
		t.Fatal("paused run dispatched")
	}
	call("pause_schedule", map[string]any{"schedule_id": schedule.ScheduleID, "command_id": "resume", "paused": false})
	if r := post(other, "claim", protocol.ScheduledClaim{AttemptID: protocol.NewID("attempt")}, true); r.RunID != "" {
		t.Fatal("wrong session received a grant")
	}
	claim := protocol.ScheduledClaim{AttemptID: protocol.NewID("attempt")}
	lost := post(owner, "claim", claim, true)
	if prior := post(owner, "inflight", struct{}{}, true); prior.RunID != runID || prior.AttemptID != claim.AttemptID {
		t.Fatalf("cannot identify lost grant: %+v", prior)
	}
	release := protocol.ScheduledReceipt{RunID: lost.RunID, AttemptID: claim.AttemptID, Outcome: "deferred"}
	post(owner, "receipt", release, true)
	claim.AttemptID = protocol.NewID("attempt")
	grant := post(owner, "claim", claim, true)
	post(owner, "receipt", release, false)
	if grant.RunID != runID || grant.AttemptID != claim.AttemptID || grant.Prompt != "one occurrence" || grant.RunAt != "2020-01-01T00:00:00Z" {
		t.Fatalf("grant: %+v", grant)
	}
	if r := post(owner, "claim", protocol.ScheduledClaim{AttemptID: protocol.NewID("attempt")}, true); r.RunID != "" {
		t.Fatal("duplicate grant")
	}
	assertToolError(t, ctx, local, "cancel_scheduled_run", map[string]any{"command_id": "late", "run_id": runID})
	receipt := protocol.ScheduledReceipt{RunID: runID, AttemptID: grant.AttemptID, TurnID: "omp-entry", Outcome: "admitted"}
	post(other, "receipt", receipt, false)
	post(owner, "receipt", receipt, true)
	if !bytes.Contains(call("get_scheduled_run", key), []byte(`"admitted"`)) {
		t.Fatal("missing admission")
	}
	assertToolError(t, ctx, local, "get_scheduled_result", key)
	receipt.Outcome = "replied"
	receipt.Text = strings.Repeat("actual reply\n", 5000)
	post(owner, "receipt", receipt, true)
	post(owner, "receipt", receipt, true)
	receipt.Text = "different"
	post(owner, "receipt", receipt, false)
	assertToolError(t, ctx, otherLocal, "get_scheduled_result", key)
	var actual protocol.ScheduledResult
	if err := json.Unmarshal(call("get_scheduled_result", key), &actual); err != nil || actual.Text != strings.Repeat("actual reply\n", 5000) || actual.TurnID != "omp-entry" || actual.AttemptID != grant.AttemptID {
		t.Fatalf("wrong result: %v, %d bytes", err, len(actual.Text))
	}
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
