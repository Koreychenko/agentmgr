package protocol

import "time"

// Overview is a read-only projection of one manager. It must not embed the
// controller's session, event, host or request types: those carry private data.
type Overview struct {
	SnapshotAt time.Time         `json:"snapshot_at"`
	Sessions   []OverviewSession `json:"sessions"`
}

type OverviewSession struct {
	SessionID     string             `json:"session_id"`
	RunID         string             `json:"run_id"`
	Host          string             `json:"host"`
	AgentType     AgentType          `json:"agent_type"`
	Title         string             `json:"title,omitempty"`
	Run           RunState           `json:"run"`
	Health        Health             `json:"health"`
	Closed        bool               `json:"closed"`
	LastContactAt *time.Time         `json:"last_contact_at,omitempty"`
	Stale         bool               `json:"stale"`
	Attention     []string           `json:"attention"`
	Milestone     *OverviewMilestone `json:"milestone,omitempty"`
}

// OverviewMilestone describes a recorded fact, never a worker's free-form output.
type OverviewMilestone struct {
	RunID  string    `json:"run_id"`
	Source string    `json:"source"`
	Text   string    `json:"text"`
	At     time.Time `json:"at"`
}
