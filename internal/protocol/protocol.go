// Package protocol defines the types shared by the manager, the supervisors,
// the MCP server and the OMP receiver: identifiers, state enums, the A2S event
// envelope, command DTOs and typed errors.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// SchemaVersion is the A2S envelope version.
const SchemaVersion = 1

// AgentType selects the worker adapter.
type AgentType string

const (
	AgentOMP    AgentType = "omp"
	AgentClaude AgentType = "claude"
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
	Scope        string          `json:"scope,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
}

type ResolvedPayload struct {
	ID         string `json:"id"`
	Resolution string `json:"resolution"` // answered | allowed | denied | cancelled | closed
	By         string `json:"by"`         // controller | worker | manager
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
	ErrCwdBusy               ErrorCode = "cwd_busy"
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
	CommandID string    `json:"command_id" jsonschema:"unique idempotency key; reuse the same value when retrying"`
	AgentType AgentType `json:"agent_type" jsonschema:"omp or claude"`
	Host      string    `json:"host" jsonschema:"configured host name, e.g. local or rainbow"`
	Cwd       string    `json:"cwd" jsonschema:"absolute working directory on that host"`
	Prompt    string    `json:"prompt" jsonschema:"initial task for the worker"`
}

type StartSessionResponse struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	CommandID string `json:"command_id"`
}

type SendMessageRequest struct {
	CommandID string         `json:"command_id" jsonschema:"unique idempotency key"`
	SessionID string         `json:"session_id"`
	Text      string         `json:"text"`
	Delivery  DeliveryPolicy `json:"delivery,omitempty" jsonschema:"queue (default), steer or reject_if_busy"`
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
