// Package protocol defines the types shared by the manager, the supervisors,
// the MCP server and the OMP receiver: identifiers, state enums, the A2S event
// envelope, command DTOs and typed errors.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
)

// SchemaVersion is the A2S envelope version.
const SchemaVersion = 1

// AgentType selects the worker adapter.
type AgentType string

const (
	AgentOMP      AgentType = "omp"
	AgentClaude   AgentType = "claude"
	AgentCodex    AgentType = "codex"
	AgentCline    AgentType = "cline"
	AgentHermes   AgentType = "hermes"
	AgentOpenCode AgentType = "opencode"
)

// Health is the availability dimension of a worker session.
type Health string

const (
	HealthStarting     Health = "starting"
	HealthResponsive   Health = "responsive"
	HealthUnresponsive Health = "unresponsive"
	HealthUnreachable  Health = "unreachable"
	HealthExited       Health = "exited"
	HealthCrashed      Health = "crashed"
)

// RunState is the dimension of the current execution.
type RunState string

const (
	RunIdle              RunState = "idle"
	RunRunning           RunState = "running"
	RunWaitingInput      RunState = "waiting_input"
	RunWaitingPermission RunState = "waiting_permission"
	RunStalled           RunState = "stalled"
	RunCompleted         RunState = "completed"
	RunFailed            RunState = "failed"
	RunCancelled         RunState = "cancelled"
)

// Outcome is the dimension of the delegated task as a whole.
type Outcome string

const (
	OutcomeUnknown   Outcome = "unknown"
	OutcomeCompleted Outcome = "completed"
	OutcomeFailed    Outcome = "failed"
	OutcomeCancelled Outcome = "cancelled"
)

// EventType names an A2S event.
type EventType string

const (
	EvSessionStarting    EventType = "session.starting"
	EvSessionReady       EventType = "session.ready"
	EvSessionStartFailed EventType = "session.start_failed"
	EvSessionExited      EventType = "session.exited"
	EvRunStarted         EventType = "run.started"
	EvRunCompleted       EventType = "run.completed"
	EvRunFailed          EventType = "run.failed"
	EvRunCancelled       EventType = "run.cancelled"
	EvRunStalled         EventType = "run.stalled"
	EvInputRequired      EventType = "input.required"
	EvInputResolved      EventType = "input.resolved"
	EvPermissionRequired EventType = "permission.required"
	EvPermissionResolved EventType = "permission.resolved"
	EvAgentCrashed       EventType = "agent.crashed"
	EvAgentUnresponsive  EventType = "agent.unresponsive"
	EvAgentUnreachable   EventType = "agent.unreachable"
	EvAgentRecovered     EventType = "agent.recovered"
	EvTaskCompleted      EventType = "task.completed"
	EvStreamGap          EventType = "stream.gap"
	EvManagerRecovered   EventType = "manager.recovered"
	// EvUsageUpdated carries a Usage snapshot from a supervisor to the manager.
	// The manager stores it on the session and does not journal it.
	EvUsageUpdated EventType = "usage.updated"
	// EvBackgroundChanged carries a BackgroundPayload from a supervisor to
	// the manager whenever the worker's known background work changes. Like
	// usage it is session state, not a journal event.
	EvBackgroundChanged EventType = "background.changed"
)

// Event is the A2S envelope persisted by the manager and streamed to the receiver.
type Event struct {
	SchemaVersion int             `json:"schema_version"`
	EventID       string          `json:"event_id"`
	Sequence      int64           `json:"sequence"`
	SessionID     string          `json:"session_id,omitempty"`
	RunID         string          `json:"run_id,omitempty"`
	Generation    int64           `json:"generation,omitempty"`
	Type          EventType       `json:"type"`
	ObservedAt    time.Time       `json:"observed_at"`
	RecordedAt    time.Time       `json:"recorded_at"`
	Reason        string          `json:"reason,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
}

// Payloads.

type RunResultPayload struct {
	Result          string `json:"result,omitempty"`
	ResultTruncated bool   `json:"result_truncated,omitempty"`
	ResultRef       string `json:"result_ref,omitempty"`
	Error           string `json:"error,omitempty"`
}

type QuestionPayload struct {
	QuestionID string   `json:"question_id"`
	Text       string   `json:"text"`
	Options    []string `json:"options,omitempty"`
}

type PermissionPayload struct {
	PermissionID string          `json:"permission_id"`
	Action       string          `json:"action"`
	Input        json.RawMessage `json:"input,omitempty"`
	// Options are the agent's own suggestions for remembering an allow
	// (Claude Code's permission_suggestions), offered besides the default
	// one-time decision. Empty means only one-time decisions are possible.
	Options []PermissionOption `json:"options,omitempty"`
}

// PermissionOption is one native permission update the agent suggested for
// a request. Update is kept verbatim — including its type, scope and
// destination — so choosing it has exactly the agent's meaning.
type PermissionOption struct {
	ID     string          `json:"id"`
	Update json.RawMessage `json:"update"`
}

// CheckPermissionOption validates a decision against the request's offered
// options and returns the chosen option (nil for a one-time decision).
// Denials are always one-time.
func CheckPermissionOption(offered []PermissionOption, allow bool, option string) (*PermissionOption, error) {
	if option == "" {
		return nil, nil
	}
	if !allow {
		return nil, Errorf(ErrInvalidArgument, "a denial is always one-time; option %q needs allow=true", option)
	}
	for i := range offered {
		if offered[i].ID == option {
			return &offered[i], nil
		}
	}
	return nil, Errorf(ErrInvalidArgument, "option %q is not offered for this permission", option)
}

type ResolvedPayload struct {
	ID         string `json:"id"`
	Resolution string `json:"resolution"`       // answered | allowed | denied | cancelled | closed
	By         string `json:"by"`               // controller | worker | manager
	Option     string `json:"option,omitempty"` // chosen permission option, if any
}

type FailurePayload struct {
	Stage        string   `json:"stage,omitempty"`
	ExitCode     *int     `json:"exit_code,omitempty"`
	Signal       string   `json:"signal,omitempty"`
	LastState    RunState `json:"last_state,omitempty"`
	DiagnosticID string   `json:"diagnostic_id,omitempty"`
	Suspected    bool     `json:"suspected,omitempty"`
	Detail       string   `json:"detail,omitempty"`
}

type ReadyPayload struct {
	NativeSessionID string                `json:"native_session_id,omitempty"`
	PID             int                   `json:"pid,omitempty"`
	Capabilities    map[string]Capability `json:"capabilities,omitempty"`
}

// Tokens counts model tokens. Input excludes cached input; Total is the
// agent's own total and includes cached input.
type Tokens struct {
	Input      int64 `json:"input,omitempty"`
	Output     int64 `json:"output,omitempty"`
	CacheRead  int64 `json:"cache_read,omitempty"`
	CacheWrite int64 `json:"cache_write,omitempty"`
	Reasoning  int64 `json:"reasoning,omitempty"`
	Total      int64 `json:"total"`
}

// Add returns the sum of two counts.
func (t Tokens) Add(o Tokens) Tokens {
	return Tokens{Input: t.Input + o.Input, Output: t.Output + o.Output, CacheRead: t.CacheRead + o.CacheRead,
		CacheWrite: t.CacheWrite + o.CacheWrite, Reasoning: t.Reasoning + o.Reasoning, Total: t.Total + o.Total}
}

// ModelUsage is the token use of one model.
type ModelUsage struct {
	Model string `json:"model"`
	Tokens
}

// SubagentUsage describes one subagent started by a worker.
type SubagentUsage struct {
	ID     string `json:"id"`
	Type   string `json:"type,omitempty"`
	Model  string `json:"model,omitempty"`
	Status string `json:"status,omitempty"`
	Tokens int64  `json:"tokens"`
}

// Usage is a worker session's token use since it started. Models include the
// tokens of subagents (for OMP subagents only their totals are known).
type Usage struct {
	Model     string          `json:"model,omitempty" jsonschema:"the worker's current main model"`
	Total     Tokens          `json:"total"`
	Models    []ModelUsage    `json:"models,omitempty"`
	Subagents []SubagentUsage `json:"subagents,omitempty"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// Background says what is known about a worker's work that outlives its
// turns (e.g. Claude Code's background shells and subagents). It is reported
// only while the worker's own lifecycle signal for it is observed.
type Background string

const (
	// BackgroundNone: the worker reliably reports no background work (also
	// the state of every adapter that has no background work).
	BackgroundNone Background = "none"
	// BackgroundRunning: the worker reports live background tasks.
	BackgroundRunning Background = "running"
	// BackgroundUnknown: background work was started but cannot be followed
	// reliably (e.g. a CLI without a level signal, or a lost host link).
	BackgroundUnknown Background = "unknown"
)

// Active reports whether b may still be doing work.
func (b Background) Active() bool { return b == BackgroundRunning || b == BackgroundUnknown }

// BackgroundTask is one live background task of a worker, by its native task
// and run IDs. It never carries the task's description or command.
type BackgroundTask struct {
	ID    string `json:"id"`
	RunID string `json:"run_id,omitempty"`
	Kind  string `json:"kind,omitempty"` // shell, subagent, monitor, workflow or other
}

// BackgroundPayload is the complete current background state of one worker
// process; each one replaces the previous one.
type BackgroundPayload struct {
	State Background       `json:"state"`
	Tasks []BackgroundTask `json:"tasks,omitempty"`
	// Turn: the worker runs a turn that it started by itself, outside any
	// controller turn (Claude Code does so when a background task ends).
	Turn bool `json:"turn,omitempty"`
}

type TaskCompletedPayload struct {
	Summary string `json:"summary"`
}

// Capability is reported by adapters per feature.
type Capability string

const (
	CapSupported   Capability = "supported"
	CapUnsupported Capability = "unsupported"
	CapUnknown     Capability = "unknown"
)

// DeliveryPolicy controls how send_message treats a busy session.
type DeliveryPolicy string

const (
	DeliverQueue        DeliveryPolicy = "queue"
	DeliverSteer        DeliveryPolicy = "steer"
	DeliverRejectIfBusy DeliveryPolicy = "reject_if_busy"
)

// NewID returns a time-ordered identifier with a type prefix.
func NewID(prefix string) string {
	return prefix + "_" + uuid.Must(uuid.NewV7()).String()
}

// ErrorCode classifies domain errors returned to the controller.
type ErrorCode string

const (
	ErrInvalidArgument       ErrorCode = "invalid_argument"
	ErrHostUnknown           ErrorCode = "host_unknown"
	ErrHostUnreachable       ErrorCode = "host_unreachable"
	ErrSessionNotFound       ErrorCode = "session_not_found"
	ErrSessionClosed         ErrorCode = "session_closed"
	ErrRunNotFound           ErrorCode = "run_not_found"
	ErrQuestionClosed        ErrorCode = "question_closed"
	ErrPermissionClosed      ErrorCode = "permission_closed"
	ErrCommandConflict       ErrorCode = "command_conflict"
	ErrCapabilityUnsupported ErrorCode = "capability_unsupported"
	ErrBusy                  ErrorCode = "busy"
	ErrInternal              ErrorCode = "internal"
)

// Error is a typed domain error.
type Error struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

// Errorf builds a typed error.
func Errorf(code ErrorCode, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// CodeOf extracts the code of a typed error, or ErrInternal.
func CodeOf(err error) ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ErrInternal
}

// Command DTOs (MCP and HTTP API).

type StartSessionRequest struct {
	ResumeSessionID string    `json:"resume_session_id,omitempty" jsonschema:"Native ID of a stopped session on the same host and in the same cwd: the full UUID for Claude, OMP, Codex or Hermes; for OpenCode its own session ID (ses_ followed by 26 letters and digits, e.g. ses_d8be7f37fffequusAqKDCqizln); for Cline its session ID (e.g. 1797330136026_hbSyZ_cli). Never an agentmgr session_id (ses_<uuid>)."`
	CommandID       string    `json:"command_id" jsonschema:"unique idempotency key; reuse the same value when retrying"`
	AgentType       AgentType `json:"agent_type" jsonschema:"omp, claude, codex, cline, hermes or opencode"`
	Host            string    `json:"host" jsonschema:"host name as list_hosts shows it; local is this machine"`
	Cwd             string    `json:"cwd" jsonschema:"absolute working directory on that host"`
	Prompt          string    `json:"prompt" jsonschema:"initial task for the worker"`
	PublicTitle     string    `json:"public_title,omitempty" jsonschema:"Optional public overview label for this turn only. Up to 80 printable characters; no prompts, paths or sensitive details."`
}

// openCodeSessionID is OpenCode's own session ID: "ses_", 12 hex digits of
// (inverted) time and 14 base62 characters. It shares the "ses_" prefix with
// agentmgr's session IDs (ses_<uuid>), which never match it.
var openCodeSessionID = regexp.MustCompile(`^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$`)

// clineSessionID is Cline's session ID: milliseconds, a random part and "_cli".
var clineSessionID = regexp.MustCompile(`^[0-9]{10,16}_[0-9A-Za-z]{1,32}_cli$`)

// ValidateResume restricts the native selector to one exact ID, never a path,
// prefix, picker or a CLI option.
func ValidateResume(agent AgentType, id string) error {
	if id == "" {
		return nil
	}
	switch agent {
	case AgentClaude, AgentOMP, AgentCodex:
	case AgentCline:
		if !clineSessionID.MatchString(id) {
			return Errorf(ErrInvalidArgument, "resume_session_id must be a full Cline session ID (e.g. 1797330136026_hbSyZ_cli)")
		}
		return nil
	case AgentHermes:
	case AgentOpenCode:
		if !openCodeSessionID.MatchString(id) {
			return Errorf(ErrInvalidArgument, "resume_session_id must be a full OpenCode session ID (ses_ followed by 26 letters and digits), not an agentmgr session_id")
		}
		return nil
	default:
		return Errorf(ErrInvalidArgument, "resume_session_id is not supported for %s", agent)
	}
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil || u.String() != id {
		return Errorf(ErrInvalidArgument, "resume_session_id must be a full lowercase native UUID")
	}
	return nil
}

type StartSessionResponse struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	CommandID string `json:"command_id"`
}

type SendMessageRequest struct {
	CommandID   string         `json:"command_id" jsonschema:"unique idempotency key"`
	SessionID   string         `json:"session_id"`
	Text        string         `json:"text"`
	Delivery    DeliveryPolicy `json:"delivery,omitempty" jsonschema:"queue (default), steer or reject_if_busy"`
	PublicTitle string         `json:"public_title,omitempty" jsonschema:"Optional public overview label for this turn only. Up to 80 printable characters; no prompts, paths or sensitive details. Omit for an untitled turn."`
}

type SendMessageResponse struct {
	RunID string `json:"run_id"`
}

type AnswerQuestionRequest struct {
	CommandID  string `json:"command_id" jsonschema:"unique idempotency key"`
	QuestionID string `json:"question_id"`
	Answer     string `json:"answer"`
}

type ResolvePermissionRequest struct {
	CommandID    string `json:"command_id" jsonschema:"unique idempotency key"`
	PermissionID string `json:"permission_id"`
	Allow        bool   `json:"allow"`
	Message      string `json:"message,omitempty"`
	Option       string `json:"option,omitempty" jsonschema:"optional id of one of the permission's options (the agent's own suggested permission update, applied verbatim with its own scope and destination); omit for a one-time decision; never with allow=false"`
}

type InterruptRunRequest struct {
	CommandID string `json:"command_id" jsonschema:"unique idempotency key"`
	RunID     string `json:"run_id"`
}

type CloseSessionRequest struct {
	CommandID string `json:"command_id" jsonschema:"unique idempotency key"`
	SessionID string `json:"session_id"`
}

type OK struct {
	OK bool `json:"ok"`
}

// SessionView is the externally visible session state.
type SessionView struct {
	SessionID       string              `json:"session_id"`
	NativeSessionID string              `json:"native_session_id,omitempty"`
	AgentType       AgentType           `json:"agent_type"`
	Host            string              `json:"host"`
	Cwd             string              `json:"cwd"`
	Generation      int64               `json:"generation"`
	Health          Health              `json:"health"`
	Run             RunState            `json:"run"`
	Outcome         Outcome             `json:"outcome"`
	CurrentRunID    string              `json:"current_run_id,omitempty"`
	LastContactAt   time.Time           `json:"last_contact_at"`
	OpenQuestions   []QuestionPayload   `json:"open_questions,omitempty"`
	OpenPermissions []PermissionPayload `json:"open_permissions,omitempty"`
	Actions         []string            `json:"actions,omitempty"`
	Closed          bool                `json:"closed"`
	Usage           *Usage              `json:"usage,omitempty"`
	// Control is empty while the agentmgr worker owns the session; see Control.
	Control       Control `json:"control,omitempty"`
	ControlNote   string  `json:"control_note,omitempty"`
	ControlDetail string  `json:"control_detail,omitempty"`
}

// HostView is a configured worker host and the state of its link.
type HostView struct {
	Name          string     `json:"name"`
	Kind          string     `json:"kind" jsonschema:"local or ssh"`
	SSHTarget     string     `json:"ssh_target,omitempty"`
	Connected     bool       `json:"connected"`
	LastContactAt *time.Time `json:"last_contact_at,omitempty"`
}

type HostsView struct {
	Hosts []HostView `json:"hosts"`
}

// HostsReload reports what a reload of the hosts configuration changed.
type HostsReload struct {
	Added         []string `json:"added,omitempty"`
	RestartNeeded []string `json:"restart_needed,omitempty" jsonschema:"hosts removed or changed in the config: they take effect when the manager restarts"`
}

// QuotaLimit is one rate-limit window of a subscription.
type QuotaLimit struct {
	Window      string     `json:"window" jsonschema:"window length, e.g. 5h or 7d"`
	Label       string     `json:"label,omitempty" jsonschema:"what the limit covers, e.g. Claude 7 Day (Fable)"`
	UsedPercent float64    `json:"used_percent"`
	ResetsAt    *time.Time `json:"resets_at,omitempty"`
	Status      string     `json:"status,omitempty"`
}

// QuotaReport is the remaining subscription quota of one account as one tool
// on one host sees it. Account identifiers are never included.
type QuotaReport struct {
	Host         string       `json:"host"`
	Source       string       `json:"source" jsonschema:"omp (accounts OMP is logged in with) or codex (the Codex CLI login)"`
	Provider     string       `json:"provider,omitempty"`
	Plan         string       `json:"plan,omitempty"`
	LimitReached bool         `json:"limit_reached,omitempty"`
	Limits       []QuotaLimit `json:"limits,omitempty"`
	Error        string       `json:"error,omitempty"`
}

type QuotaRequest struct {
	Host string `json:"host,omitempty" jsonschema:"only this host; all hosts if empty"`
}

type QuotaView struct {
	Reports []QuotaReport `json:"reports"`
}

type ResultView struct {
	RunID     string   `json:"run_id"`
	SessionID string   `json:"session_id"`
	State     RunState `json:"state"`
	Result    string   `json:"result,omitempty"`
	Error     string   `json:"error,omitempty"`
}

type Snapshot struct {
	Sessions     []SessionView `json:"sessions"`
	LastSequence int64         `json:"last_sequence"`
	Acked        int64         `json:"acked"`
}

// Control says who may drive a session's native agent session. The empty
// value is the agentmgr worker; every other state blocks new dispatch (send,
// answers, permissions, interrupts) until the worker is ready again.
type Control string

const (
	ControlWorker Control = ""
	// ControlReleasing: the idle worker was asked to exit for a handoff.
	ControlReleasing Control = "releasing"
	// ControlParked: no worker and no terminal CLI use the session (confirmed).
	ControlParked Control = "parked"
	// ControlLaunching: a terminal launch is authorized; the CLI has not reported yet.
	ControlLaunching Control = "launching"
	// ControlManual: the official interactive CLI runs in a terminal.
	ControlManual Control = "manual"
	// ControlReturning: a worker is resuming the native session.
	ControlReturning Control = "returning"
	// ControlUncertain: ownership could not be confirmed (host lost, restart,
	// launch timeout); nothing proceeds until reconciliation confirms it.
	ControlUncertain Control = "uncertain"
)

// EvControlChanged records a handoff state change. It is bookkeeping for
// the controller; dispatch to the session is rejected while it is not
// worker-controlled.
const EvControlChanged EventType = "control.changed"

// Host events reported by the handoff launcher through a supervisor.
const (
	EvHandoffCLIStarted EventType = "handoff.cli_started"
	EvHandoffCLIExited  EventType = "handoff.cli_exited"
)

// ControlPayload is the payload of control.changed.
type ControlPayload struct {
	Control Control `json:"control"`
	Note    string  `json:"note,omitempty"`
}

// HandoffCLIPayload is the payload of the handoff.cli_* host events.
type HandoffCLIPayload struct {
	LaunchID string `json:"launch_id"`
	PID      int    `json:"pid,omitempty"`
	ExitCode *int   `json:"exit_code,omitempty"`
	Detail   string `json:"detail,omitempty"`
}

// HandoffRequest asks to take or return control of a session (privileged,
// local manager socket only).
type HandoffRequest struct {
	SessionID string `json:"session_id"`
}

// DismissRequest asks to remove a session's card from the session overview
// (local panel only). History, events and native transcripts are kept.
type DismissRequest struct {
	SessionID string `json:"session_id"`
}

// DismissResponse reports a dismissed session; refusals are errors.
type DismissResponse struct {
	SessionID string `json:"session_id"`
	Dismissed bool   `json:"dismissed"`
}

// HandoffResponse describes the session's control after a handoff request.
// Launch is set when a terminal should be opened to run the CLI; Title names
// that terminal so an existing one can be focused instead of opening another.
type HandoffResponse struct {
	SessionID string   `json:"session_id"`
	Control   Control  `json:"control"`
	Note      string   `json:"note,omitempty"`
	Detail    string   `json:"detail,omitempty"`
	Title     string   `json:"title,omitempty"`
	Launch    []string `json:"launch,omitempty"`
}
