// Package adapter defines the contract between the host supervisor and a
// concrete agent CLI (OMP, Claude Code, Codex; Cline and Hermes through ACP),
// plus process helpers shared by them.
package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"sync"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Kind classifies adapter events.
type Kind int

const (
	Ready Kind = iota
	Progress
	ToolStart
	ToolEnd
	Question
	QuestionCancelled
	Permission
	PermissionCancelled
	RunCompleted
	RunFailed
	RunCancelled
	TaskCompleted
	UsageUpdated // Usage holds a fresh snapshot
	// Background holds the worker process's complete current background
	// state; it replaces the previous one. A process starts with none.
	Background
	// TurnStarted: the agent began a turn, whoever started it.
	TurnStarted
	// TurnExpected: something happened outside a turn that makes the agent
	// start a turn of its own soon (a background task's end notification).
	TurnExpected
)

// Reply answers a question or permission request raised by the worker.
type Reply struct {
	Text    string
	Allow   bool
	Message string
	Cancel  bool
	// Option is the chosen entry of the event's PermissionOptions for an
	// allow; nil for a one-time decision.
	Option *protocol.PermissionOption
}

// Event is a normalized observation from a worker.
type Event struct {
	Kind     Kind
	NativeID string // agent-side request id (questions/permissions)
	Text     string
	Options  []string
	Action   string
	Input    json.RawMessage
	// PermissionOptions are the agent's native suggestions for remembering
	// an allow, offered besides a one-time decision. Empty for adapters that
	// only take one-time decisions.
	PermissionOptions []protocol.PermissionOption
	NativeSessionID   string
	Usage             *protocol.Usage
	Background        *protocol.BackgroundPayload
	// Respond delivers the controller's decision for Question/Permission events.
	Respond func(Reply) error
}

// StartSpec describes a worker launch.
type StartSpec struct {
	ResumeSessionID string
	SessionID       string
	Cwd             string
	Prompt          string
	// SupervisorSocket is used by worker-tools inside Claude workers.
	SupervisorSocket string
	// SelfBinary is the path of the agentmgr binary (for worker-tools).
	SelfBinary string
}

// ErrUnsupported marks a capability the adapter does not implement.
var ErrUnsupported = errors.New("unsupported by adapter")

// Worker is a running agent process.
type Worker interface {
	PID() int
	// Events is closed after the process has exited.
	Events() <-chan Event
	Send(ctx context.Context, text string, d protocol.DeliveryPolicy) error
	Interrupt(ctx context.Context) error
	// Probe checks the agent's own responsiveness (not just process liveness).
	Probe(ctx context.Context) error
	// Close asks the agent to exit gracefully.
	Close() error
	// Kill terminates the whole process group with sig.
	Kill(sig syscall.Signal)
	// Exit is valid after Events is closed.
	Exit() ExitStatus
	Capabilities() map[string]protocol.Capability
}

// Starter launches workers of one agent type.
type Starter func(ctx context.Context, spec StartSpec) (Worker, error)

// ExitStatus describes how a worker process ended.
type ExitStatus struct {
	Code   *int
	Signal string
	Stderr string
	Err    error
}

// Proc wraps an agent subprocess with JSONL stdio.
type Proc struct {
	Cmd    *exec.Cmd
	Stdin  io.WriteCloser
	Stdout io.ReadCloser
	stderr *tailBuffer
	wmu    sync.Mutex
	exit   ExitStatus
	exited chan struct{}
}

// StartProc starts cmd in its own process group.
func StartProc(cmd *exec.Cmd) (*Proc, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	tb := &tailBuffer{max: 4096}
	cmd.Stderr = tb
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &Proc{Cmd: cmd, Stdin: stdin, Stdout: stdout, stderr: tb, exited: make(chan struct{})}, nil
}

// WriteJSON writes one JSONL record to stdin.
func (p *Proc) WriteJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	p.wmu.Lock()
	defer p.wmu.Unlock()
	_, err = p.Stdin.Write(b)
	return err
}

// Wait waits for the process and records its status. Call once, after stdout is drained.
func (p *Proc) Wait() ExitStatus {
	err := p.Cmd.Wait()
	st := ExitStatus{Stderr: p.stderr.String()}
	if ps := p.Cmd.ProcessState; ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			st.Signal = ws.Signal().String()
		} else {
			c := ps.ExitCode()
			st.Code = &c
		}
	} else if err != nil {
		st.Err = err
	}
	p.exit = st
	close(p.exited)
	return st
}

// Exit returns the recorded status (after Wait).
func (p *Proc) Exit() ExitStatus { <-p.exited; return p.exit }

// PID of the process.
func (p *Proc) PID() int { return p.Cmd.Process.Pid }

// Kill signals the process group.
func (p *Proc) Kill(sig syscall.Signal) { _ = syscall.Kill(-p.Cmd.Process.Pid, sig) }

// Exited is closed after Wait returns.
func (p *Proc) Exited() <-chan struct{} { return p.exited }

type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) Write(b []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, b...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(b), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

// Emitter delivers events to the supervisor. Emit is safe from any goroutine
// and becomes a no-op after Close.
type Emitter struct {
	mu     sync.RWMutex
	ch     chan Event
	closed chan struct{}
	once   sync.Once
}

func NewEmitter() *Emitter { return &Emitter{ch: make(chan Event, 256), closed: make(chan struct{})} }

func (e *Emitter) Emit(ev Event) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	select {
	case <-e.closed:
		return
	default:
	}
	select {
	case e.ch <- ev:
	case <-e.closed:
	}
}

func (e *Emitter) C() <-chan Event { return e.ch }

func (e *Emitter) Close() {
	e.once.Do(func() {
		close(e.closed)
		e.mu.Lock()
		close(e.ch)
		e.mu.Unlock()
	})
}
