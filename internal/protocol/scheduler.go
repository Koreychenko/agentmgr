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
	// TurnID tags the admitted attempt ("<agent>-worker:<worker_session_id>").
	// Scheduled runs never execute inside the controller's own transcript.
	TurnID          string `json:"turn_id,omitempty"`
	WorkerSessionID string `json:"worker_session_id,omitempty"` // native session of the isolated worker
}

type ScheduledRuns struct {
	Runs []ScheduledRun `json:"runs"`
}

type ScheduledResult struct {
	RunID           string    `json:"run_id"`
	ScheduleID      string    `json:"schedule_id"`
	AttemptID       string    `json:"attempt_id"`
	Agent           AgentType `json:"agent"` // harness of the isolated worker, the controller's own
	TurnID          string    `json:"turn_id,omitempty"`
	WorkerSessionID string    `json:"worker_session_id,omitempty"`
	Prompt          string    `json:"prompt"` // the occurrence prompt this attempt's worker was given
	Outcome         string    `json:"outcome"`
	Text            string    `json:"text"`
	Error           string    `json:"error,omitempty"`
	RecordedAt      string    `json:"recorded_at"`
}

// ScheduleBinding names where an owner's scheduled attempts run: the
// controller's own harness, each in a fresh saved session in Cwd. The daemon
// launches them itself, so a closed controller does not delay execution.
// The owner is the authenticated capability, never a field.
type ScheduleBinding struct {
	Agent      AgentType `json:"agent"`
	Cwd        string    `json:"cwd"`
	SessionDir string    `json:"session_dir,omitempty"`
}

// SchedulableAgent reports whether controllers of this harness can schedule
// isolated same-harness work. Cline and Hermes controllers cannot.
func SchedulableAgent(a AgentType) bool {
	switch a {
	case AgentOMP, AgentClaude, AgentCodex, AgentOpenCode:
		return true
	}
	return false
}

// ValidateNativeSessionID accepts only one exact native session ID of a
// schedulable harness: never a path, prefix, picker or CLI option.
func ValidateNativeSessionID(a AgentType, id string) error {
	if !SchedulableAgent(a) {
		return Errorf(ErrCapabilityUnsupported, "%s controllers cannot schedule work", a)
	}
	if id == "" {
		return Errorf(ErrInvalidArgument, "native session id is required")
	}
	return ValidateResume(a, id)
}

// WorkerTurn tags an attempt run by the isolated worker session with this
// native ID. OMP keeps its original "omp-worker:<uuid>" form.
func WorkerTurn(a AgentType, workerSessionID string) string {
	return string(a) + "-worker:" + workerSessionID
}

// ScheduledReceipt is the daemon-internal outcome of one attempt. Workers
// supply Outcome, Text and Error; the daemon fills the identifiers from the
// claimed run and the admitted native session. Outcomes: replied, no_text,
// failed, interrupted, ambiguous. A claimed attempt is never replayed.
type ScheduledReceipt struct {
	RunID           string `json:"run_id"`
	AttemptID       string `json:"attempt_id"`
	TurnID          string `json:"turn_id,omitempty"`
	WorkerSessionID string `json:"worker_session_id,omitempty"`
	Outcome         string `json:"outcome"`
	Text            string `json:"text,omitempty"`
	Error           string `json:"error,omitempty"`
}
