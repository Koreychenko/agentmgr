package protocol

import (
	"errors"
	"reflect"
	"time"
)

// ErrOverviewStreamUnsupported means the manager predates /v1/overview/stream.
var ErrOverviewStreamUnsupported = errors.New("manager does not support the overview stream; upgrade and restart it for live updates")

// Overview is a read-only projection of one manager. It must not embed the
// controller's session, event, host or request types: those carry private data.
type Overview struct {
	SnapshotAt time.Time         `json:"snapshot_at"`
	Sessions   []OverviewSession `json:"sessions"`
}

type OverviewSession struct {
	SessionID     string     `json:"session_id"`
	RunID         string     `json:"run_id"`
	Host          string     `json:"host"`
	AgentType     AgentType  `json:"agent_type"`
	Title         string     `json:"title,omitempty"`
	Run           RunState   `json:"run"`
	Health        Health     `json:"health"`
	Closed        bool       `json:"closed"`
	LastContactAt *time.Time `json:"last_contact_at,omitempty"`
	// Stale means the manager has lost observation of the session (its host
	// link is down), so the states shown are the last ones known. Quiet
	// means only that no worker event arrived for a while on a link that is
	// still up: a quiet session's state is current.
	Stale bool `json:"stale"`
	Quiet bool `json:"quiet,omitempty"`
	// HostLost says the session's host is not connected now, also for a
	// closed session (whose state is final and so never stale): its
	// supervisor cannot confirm anything about it.
	HostLost bool `json:"host_lost,omitempty"`
	// Background is "running" while the worker reports live background
	// tasks (BackgroundTasks of them) and "unknown" when such work was seen
	// but cannot be followed now; empty otherwise.
	Background      Background         `json:"background,omitempty"`
	BackgroundTasks int                `json:"background_tasks,omitempty"`
	Attention       []string           `json:"attention"`
	Milestone       *OverviewMilestone `json:"milestone,omitempty"`
	// Control is the handoff state (empty: worker). ControlNote is one of a
	// fixed set of codes, never free text.
	Control     Control `json:"control,omitempty"`
	ControlNote string  `json:"control_note,omitempty"`
}

// OverviewMilestone describes a recorded fact, never a worker's free-form output.
type OverviewMilestone struct {
	RunID  string    `json:"run_id"`
	Source string    `json:"source"`
	Text   string    `json:"text"`
	At     time.Time `json:"at"`
}

// contactSlack is how far last_contact_at may move before it alone is worth
// a new snapshot; viewers show it with minute precision.
const contactSlack = 30 * time.Second

// SameOverview reports whether b shows nothing new compared with a.
func SameOverview(a, b Overview) bool {
	if len(a.Sessions) != len(b.Sessions) {
		return false
	}
	for i := range a.Sessions {
		x, y := a.Sessions[i], b.Sessions[i]
		if (x.LastContactAt == nil) != (y.LastContactAt == nil) ||
			(x.LastContactAt != nil && y.LastContactAt.Sub(*x.LastContactAt).Abs() >= contactSlack) {
			return false
		}
		x.LastContactAt, y.LastContactAt = nil, nil
		if !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}
