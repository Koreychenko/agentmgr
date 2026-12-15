package claude

import (
	"encoding/json"
	"slices"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// background follows one Claude Code process's background tasks (shells,
// subagents, monitors, workflows started with run_in_background or moved to
// the background), which can outlive the turn that started them.
//
// Claude Code reports them in two ways. task_started, task_updated and
// task_notification are per-task edges; system/background_tasks_changed is a
// level: the complete set of live background tasks, sent on every change of
// membership. Claude Code documents the level as the signal for "is
// background work running": edges can be missed (a task can leave with
// neither, e.g. when its process ends) and their order against the level is
// unspecified. The level is per process and nothing is sent at startup, so a
// new process starts with no background work.
//
// Once a level has been seen it alone decides. Before that (always, for a CLI
// that predates the level), a task moved to the background makes the state
// unknown, never running: only its notification ends that.
//
// Only the reader goroutine uses it.
type background struct {
	levelSeen bool
	level     []protocol.BackgroundTask
	edges     map[string]bool // backgrounded task IDs not yet ended, before any level
	// unreadable: the last level could not be read; unknown until the next.
	unreadable bool
	reported   *protocol.BackgroundPayload
}

// levelTask is one entry of background_tasks_changed. Descriptions are never
// read: they can contain commands and paths.
type levelTask struct {
	TaskID   string `json:"task_id"`
	RunID    string `json:"run_id"`
	TaskType string `json:"task_type"`
	// Ambient marks housekeeping tasks that are not activity; Claude Code
	// asks hosts to leave them out of activity indicators.
	Ambient bool `json:"ambient"`
}

// taskKinds maps Claude Code task types to the fixed kinds agentmgr reports.
var taskKinds = map[string]string{"local_bash": "shell", "local_agent": "subagent", "local_workflow": "workflow",
	"monitor_mcp": "monitor", "monitor_ws": "monitor", "remote_agent": "subagent", "in_process_teammate": "subagent"}

// setLevel replaces the known set with a background_tasks_changed payload.
// A payload that cannot be read makes the state unknown until the next one.
func (b *background) setLevel(raw json.RawMessage) {
	var tasks []levelTask
	if len(raw) > 0 && json.Unmarshal(raw, &tasks) != nil {
		b.unreadable = true
		return
	}
	b.levelSeen, b.unreadable, b.edges = true, false, nil
	b.level = b.level[:0]
	for _, t := range tasks {
		if t.Ambient || t.TaskID == "" {
			continue
		}
		kind := taskKinds[t.TaskType]
		if kind == "" {
			kind = "other"
		}
		b.level = append(b.level, protocol.BackgroundTask{ID: t.TaskID, RunID: t.RunID, Kind: kind})
	}
}

// backgrounded records an edge: a task started in, or moved to, the background.
func (b *background) backgrounded(taskID string) {
	if b.levelSeen || taskID == "" {
		return
	}
	if b.edges == nil {
		b.edges = map[string]bool{}
	}
	b.edges[taskID] = true
}

// has reports whether taskID is known as live background work.
func (b *background) has(taskID string) bool {
	if b.edges[taskID] {
		return true
	}
	for _, t := range b.level {
		if t.ID == taskID {
			return true
		}
	}
	return false
}

// ended records an edge: the task's end was reported.
func (b *background) ended(taskID string) {
	delete(b.edges, taskID)
}

func (b *background) state() protocol.BackgroundPayload {
	switch {
	case b.unreadable:
		return protocol.BackgroundPayload{State: protocol.BackgroundUnknown}
	case b.levelSeen && len(b.level) > 0:
		return protocol.BackgroundPayload{State: protocol.BackgroundRunning, Tasks: slices.Clone(b.level)}
	case b.levelSeen:
		return protocol.BackgroundPayload{State: protocol.BackgroundNone}
	case len(b.edges) > 0:
		return protocol.BackgroundPayload{State: protocol.BackgroundUnknown}
	}
	return protocol.BackgroundPayload{State: protocol.BackgroundNone}
}

// changed returns the state if it differs from the one last returned.
func (b *background) changed() *protocol.BackgroundPayload {
	cur := b.state()
	if b.reported == nil && cur.State == protocol.BackgroundNone {
		b.reported = &cur // a process starts with none; nothing to report
		return nil
	}
	if b.reported != nil && b.reported.State == cur.State && slices.Equal(b.reported.Tasks, cur.Tasks) {
		return nil
	}
	b.reported = &cur
	out := cur
	out.Tasks = slices.Clone(cur.Tasks)
	return &out
}

// taskPatch is the part of task_updated's patch that matters here.
type taskPatch struct {
	IsBackgrounded *bool  `json:"is_backgrounded"`
	Status         string `json:"status"`
}

// terminalTaskStatus reports whether a task status ends its run.
func terminalTaskStatus(s string) bool {
	switch s {
	case "completed", "failed", "killed", "stopped", "cancelled":
		return true
	}
	return false
}
