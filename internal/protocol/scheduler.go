package protocol

// Controller identity comes from the connection, never from tool arguments.
type ScheduleTaskRequest struct {
	CommandID string  `json:"command_id"`
	Prompt    string  `json:"prompt"`
	RunAt     *string `json:"run_at,omitempty" jsonschema:"one-shot RFC3339 instant with offset; null for recurring schedules"`
	Cron      *string `json:"cron,omitempty" jsonschema:"null for one-shot; otherwise minute hour day-of-month month day-of-week"`
	Timezone  *string `json:"timezone,omitempty" jsonschema:"null for one-shot; otherwise IANA time zone for cron"`
}

type ScheduleRequest struct {
	ScheduleID string `json:"schedule_id"`
}

type EditScheduleRequest struct {
	CommandID  string  `json:"command_id"`
	ScheduleID string  `json:"schedule_id"`
	Prompt     *string `json:"prompt,omitempty"`
	RunAt      *string `json:"run_at,omitempty"`
	Cron       *string `json:"cron,omitempty"`
	Timezone   *string `json:"timezone,omitempty"`
}

type PauseScheduleRequest struct {
	CommandID  string `json:"command_id"`
	ScheduleID string `json:"schedule_id"`
	Paused     bool   `json:"paused" jsonschema:"true to pause; false to resume"`
}

type Schedule struct {
	ScheduleID string `json:"schedule_id"`
	Prompt     string `json:"prompt"`
	RunAt      string `json:"run_at,omitempty"`
	Cron       string `json:"cron,omitempty"`
	Timezone   string `json:"timezone,omitempty"`
	Paused     bool   `json:"paused"`
}

type Schedules struct {
	Schedules []Schedule `json:"schedules"`
}

type ListScheduledRunsRequest struct {
	ScheduleID string `json:"schedule_id,omitempty"`
	Limit      int    `json:"limit,omitempty" jsonschema:"default 100, maximum 500"`
	Offset     int    `json:"offset,omitempty"`
}

type ScheduledRunRequest struct {
	RunID string `json:"run_id"`
}

type EditScheduledRunRequest struct {
	CommandID string `json:"command_id"`
	RunID     string `json:"run_id"`
	Prompt    string `json:"prompt"`
}

type RescheduleRunRequest struct {
	CommandID string `json:"command_id"`
	RunID     string `json:"run_id"`
	RunAt     string `json:"run_at" jsonschema:"new RFC3339 instant with offset"`
}

type CancelScheduledRunRequest struct {
	CommandID string `json:"command_id"`
	RunID     string `json:"run_id"`
}

type ScheduledRun struct {
	RunID      string `json:"run_id"`
	ScheduleID string `json:"schedule_id"`
	Occurrence string `json:"occurrence"` // original series instant, immutable across individual edits
	RunAt      string `json:"run_at"`
	Prompt     string `json:"prompt"`
	State      string `json:"state"`
	AttemptID  string `json:"attempt_id,omitempty"`
	TurnID     string `json:"turn_id,omitempty"` // Native turn or input ID, not a local turn index.
}

type ScheduledRuns struct {
	Runs []ScheduledRun `json:"runs"`
}

type ScheduledResult struct {
	RunID      string `json:"run_id"`
	AttemptID  string `json:"attempt_id"`
	TurnID     string `json:"turn_id,omitempty"`
	Outcome    string `json:"outcome"`
	Text       string `json:"text"`
	Error      string `json:"error,omitempty"`
	RecordedAt string `json:"recorded_at"`
}

// ScheduledClaim is adapter-only. A fresh nonce generated before each
// request lets a receiver identify its own grant even if the response drops.
type ScheduledClaim struct {
	AttemptID string `json:"attempt_id"`
}

// Adapter-only receipts. A dispatch grant is single-use, never replayed.
type ScheduledReceipt struct {
	RunID     string `json:"run_id"`
	AttemptID string `json:"attempt_id"`
	TurnID    string `json:"turn_id,omitempty"`
	Outcome   string `json:"outcome"`
	Text      string `json:"text,omitempty"`
	Error     string `json:"error,omitempty"`
}
