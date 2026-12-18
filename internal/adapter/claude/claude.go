// Package claude drives `claude -p` in stream-json mode. Questions and
// explicit task completion arrive through the agentmgr worker-tools MCP
// server, and permission prompts through a PermissionRequest hook that runs
// `agentmgr worker-tools --permission-hook` (see internal/workertools); both
// talk to the supervisor directly. This adapter handles the process and its
// stdout.
package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/google/uuid"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// MCPServerName is the name under which worker-tools is registered in the worker.
const MCPServerName = "agentmgr"

// Starter returns an adapter.Starter using the given claude binary.
func Starter(binary, mode string) adapter.Starter {
	return func(ctx context.Context, spec adapter.StartSpec) (adapter.Worker, error) {
		return start(binary, mode, spec)
	}
}

type worker struct {
	resumeID string
	// expectID is the fresh session a scheduled worker was admitted under;
	// any frame naming another session kills it.
	expectID string
	proc     *adapter.Proc
	em       *adapter.Emitter
	cfgPath  string

	mu        sync.Mutex
	nextReq   int
	interrupt bool
	ready     bool // touched only by the reader goroutine
	usage     adapter.UsageTracker
	bg        background      // reader goroutine only
	inTurn    bool            // between a turn's init and its result; reader goroutine only
	notified  map[string]bool // task runs whose end notification was seen; reader goroutine only
	// lateNotice: a background task's end was notified during a turn after
	// its last model output, so Claude Code takes it in a turn of its own
	// after this one. Reader goroutine only.
	lateNotice bool

	// Prompt-less resume (returning after a manual takeover): readiness is
	// the answer to an initialize control request plus a frame confirming
	// the resumed session ID; no turn is started. Reader goroutine only.
	quiet       bool
	initOK      bool
	sawResumeID bool
}

// initRequestID is the control request that confirms a prompt-less resume.
const initRequestID = "am_init"

// scheduledDisallowed are tools that wait for a person; a scheduled worker
// has nobody to answer them.
const scheduledDisallowed = "AskUserQuestion"

// startScheduled runs an isolated scheduled worker: a fresh saved session
// whose ID is chosen here and admitted before the process starts. No
// worker-tools and no hooks: with nothing to decide a permission prompt,
// headless Claude Code denies it under the user's own rules and mode.
func startScheduled(binary, mode string, spec adapter.StartSpec) (*worker, error) {
	if err := spec.CheckScheduled(); err != nil {
		return nil, err
	}
	id := uuid.NewString()
	if err := spec.Admit(id); err != nil {
		return nil, fmt.Errorf("admit scheduled worker: %w", err)
	}
	cmd := exec.Command(binary, "-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--session-id", id,
		"--disallowedTools", scheduledDisallowed,
		"--append-system-prompt", adapter.ScheduledInstructions,
	)
	if mode != "" {
		cmd.Args = append(cmd.Args, "--permission-mode", mode)
	}
	cmd.Dir = spec.Cwd
	cmd.Env = adapter.ScheduledEnv(os.Environ(), spec.ScheduledRunID)
	cmd.SysProcAttr = adapter.ScheduledProcAttr()
	p, err := adapter.StartProc(cmd)
	if err != nil {
		return nil, fmt.Errorf("start claude: %w", err)
	}
	w := &worker{proc: p, em: adapter.NewEmitter(), expectID: id, usage: adapter.UsageTracker{SubagentsCounted: true}}
	go w.read()
	if err := w.Send(context.Background(), spec.Prompt, protocol.DeliverQueue); err != nil {
		w.Kill(syscall.SIGKILL)
		return nil, err
	}
	return w, nil
}

func start(binary, mode string, spec adapter.StartSpec) (*worker, error) {
	if spec.Scheduled {
		return startScheduled(binary, mode, spec)
	}
	cfg := map[string]any{"mcpServers": map[string]any{
		MCPServerName: map[string]any{
			"command": spec.SelfBinary,
			"args":    []string{"worker-tools", "--session", spec.SessionID, "--socket", spec.SupervisorSocket},
		},
	}}
	dir, err := os.MkdirTemp("", "agentmgr-claude-")
	if err != nil {
		return nil, err
	}
	cfgPath := filepath.Join(dir, "mcp.json")
	b, _ := json.Marshal(cfg)
	if err := os.WriteFile(cfgPath, b, 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	settingsPath := filepath.Join(dir, "settings.json")
	if spec.Prompt == "" && spec.ResumeSessionID == "" {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("a prompt is required to start a new session")
	}
	b, _ = json.Marshal(hookSettings(spec))
	if err := os.WriteFile(settingsPath, b, 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	flag, id := "--resume", spec.ResumeSessionID
	if id == "" {
		flag, id = "--session-id", uuid.NewString()
	}
	cmd := exec.Command(binary, "-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		flag, id,
		"--mcp-config", cfgPath,
		"--settings", settingsPath,
		"--allowedTools", "mcp__"+MCPServerName+"__ask_controller,mcp__"+MCPServerName+"__report_task_complete",
		"--append-system-prompt", "You run as a background worker supervised by a controlling agent. "+
			"When you need a decision or information from the user, call the mcp__agentmgr__ask_controller tool and wait for the answer; do not ask in plain text. "+
			"When the whole delegated task is finished, call mcp__agentmgr__report_task_complete with a short summary.",
	)
	if mode != "" {
		cmd.Args = append(cmd.Args, "--permission-mode", mode)
	}
	cmd.Dir = spec.Cwd
	cmd.Env = append(os.Environ(), "AGENTMGR_WORKER=1", "AGENTMGR_SESSION_ID="+spec.SessionID)
	p, err := adapter.StartProc(cmd)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("start claude: %w", err)
	}
	w := &worker{proc: p, em: adapter.NewEmitter(), cfgPath: dir, resumeID: spec.ResumeSessionID, usage: adapter.UsageTracker{SubagentsCounted: true},
		quiet: spec.Prompt == ""}
	go w.read()
	send := func() error { return w.Send(context.Background(), spec.Prompt, protocol.DeliverQueue) }
	if w.quiet {
		send = func() error {
			return w.proc.WriteJSON(map[string]any{"type": "control_request", "request_id": initRequestID,
				"request": map[string]any{"subtype": "initialize"}})
		}
	}
	if err := send(); err != nil {
		w.Kill(syscall.SIGKILL)
		return nil, err
	}
	return w, nil
}

// permissionHookTimeout bounds how long one permission request may wait for
// the controller; when it runs out Claude Code denies the request.
const permissionHookTimeout = 24 * 60 * 60 // seconds

// hookSettings is the extra settings layer (--settings) that routes every
// permission prompt of the worker to the controller through a
// PermissionRequest hook. Claude Code merges it with the user's and the
// project's settings, so their permission rules (deny and ask first) and
// their own hooks stay in force; it changes no permission mode or rule.
// Without a decision from a hook a headless worker denies the request.
//
// A prompt-less resume also gets a no-op SessionStart hook: its hook frames
// carry the session ID, which confirms the resumed session before any turn.
func hookSettings(spec adapter.StartSpec) map[string]any {
	command := strings.Join([]string{shellQuote(spec.SelfBinary), "worker-tools", "--permission-hook",
		"--session", shellQuote(spec.SessionID), "--socket", shellQuote(spec.SupervisorSocket)}, " ")
	hooks := map[string]any{
		"PermissionRequest": []any{map[string]any{
			"matcher": "*",
			"hooks":   []any{map[string]any{"type": "command", "command": command, "timeout": permissionHookTimeout}},
		}},
	}
	if spec.Prompt == "" {
		hooks["SessionStart"] = []any{map[string]any{
			"hooks": []any{map[string]any{"type": "command", "command": "true"}},
		}}
	}
	return map[string]any{"hooks": hooks}
}

// shellQuote quotes s as one POSIX shell word.
func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func (w *worker) PID() int                     { return w.proc.PID() }
func (w *worker) Events() <-chan adapter.Event { return w.em.C() }
func (w *worker) Exit() adapter.ExitStatus     { return w.proc.Exit() }
func (w *worker) Kill(sig syscall.Signal)      { w.proc.Kill(sig) }
func (w *worker) Close() error                 { return w.proc.Stdin.Close() }

func (w *worker) Capabilities() map[string]protocol.Capability {
	return map[string]protocol.Capability{
		"questions":       protocol.CapSupported,
		"permissions":     protocol.CapSupported,
		"interrupt":       protocol.CapSupported,
		"probe":           protocol.CapUnsupported,
		"steer":           protocol.CapUnsupported,
		"task_completion": protocol.CapSupported,
	}
}

func (w *worker) Send(_ context.Context, text string, d protocol.DeliveryPolicy) error {
	if d == protocol.DeliverSteer {
		return protocol.Errorf(protocol.ErrCapabilityUnsupported, "claude adapter cannot steer a running turn")
	}
	return w.proc.WriteJSON(map[string]any{
		"type":    "user",
		"message": map[string]any{"role": "user", "content": text},
	})
}

func (w *worker) Interrupt(_ context.Context) error {
	w.mu.Lock()
	w.nextReq++
	id := fmt.Sprintf("am_int_%d", w.nextReq)
	w.interrupt = true
	w.mu.Unlock()
	return w.proc.WriteJSON(map[string]any{
		"type": "control_request", "request_id": id,
		"request": map[string]any{"subtype": "interrupt"},
	})
}

func (w *worker) Probe(context.Context) error { return adapter.ErrUnsupported }

type streamFrame struct {
	Type      string          `json:"type"`
	Subtype   string          `json:"subtype"`
	SessionID string          `json:"session_id"`
	Result    string          `json:"result"`
	IsError   bool            `json:"is_error"`
	Message   json.RawMessage `json:"message"`
	Errors    []string        `json:"errors"`

	Model        string                       `json:"model"`
	ModelUsage   map[string]claudeModelTokens `json:"modelUsage"`
	TaskID       string                       `json:"task_id"`
	RunID        string                       `json:"run_id"`
	SubagentType string                       `json:"subagent_type"`
	Status       string                       `json:"status"`
	// Background task lifecycle (see background.go).
	Tasks          json.RawMessage `json:"tasks"`
	IsBackgrounded *bool           `json:"is_backgrounded"`
	Patch          json.RawMessage `json:"patch"`
	Usage          struct {
		TotalTokens int64 `json:"total_tokens"`
	} `json:"usage"`
	ToolUseResult json.RawMessage `json:"tool_use_result"`
}

type claudeModelTokens struct {
	Input      int64 `json:"inputTokens"`
	Output     int64 `json:"outputTokens"`
	CacheRead  int64 `json:"cacheReadInputTokens"`
	CacheWrite int64 `json:"cacheCreationInputTokens"`
	Thinking   int64 `json:"thinkingTokens"`
}

type claudeMessageUsage struct {
	Input      int64 `json:"input_tokens"`
	Output     int64 `json:"output_tokens"`
	CacheRead  int64 `json:"cache_read_input_tokens"`
	CacheWrite int64 `json:"cache_creation_input_tokens"`
}

func (u claudeMessageUsage) tokens() protocol.Tokens {
	return protocol.Tokens{Input: u.Input, Output: u.Output, CacheRead: u.CacheRead, CacheWrite: u.CacheWrite,
		Total: u.Input + u.Output + u.CacheRead + u.CacheWrite}
}

func (w *worker) read() {
	_ = link.ScanJSONL(w.proc.Stdout, link.MaxLine, func(line []byte) {
		var f streamFrame
		if json.Unmarshal(line, &f) != nil {
			return
		}
		if w.resumeID != "" && !w.ready && f.SessionID != "" && f.SessionID != w.resumeID {
			// Never adopt a different (forked or new) native session.
			w.Kill(syscall.SIGKILL)
			return
		}
		if w.expectID != "" && f.SessionID != "" && f.SessionID != w.expectID {
			w.Kill(syscall.SIGKILL)
			return
		}
		if w.quiet && !w.ready {
			w.quietStartup(f, line)
			return
		}
		w.handle(f)
	}, nil)
	w.proc.Wait()
	_ = os.RemoveAll(w.cfgPath)
	w.em.Close()
}

// quietStartup waits for a prompt-less resume to be confirmed: the
// initialize answer and a frame naming the resumed session.
func (w *worker) quietStartup(f streamFrame, line []byte) {
	if f.SessionID == w.resumeID {
		w.sawResumeID = true
	}
	if f.Type == "control_response" {
		var r struct {
			Response struct {
				Subtype   string `json:"subtype"`
				RequestID string `json:"request_id"`
			} `json:"response"`
		}
		if json.Unmarshal(line, &r) == nil && r.Response.RequestID == initRequestID {
			if r.Response.Subtype != "success" {
				w.Kill(syscall.SIGKILL)
				return
			}
			w.initOK = true
		}
	}
	if f.Type == "result" { // e.g. "No conversation found": the resume failed
		w.Kill(syscall.SIGKILL)
		return
	}
	if w.initOK && w.sawResumeID {
		w.ready = true
		w.em.Emit(adapter.Event{Kind: adapter.Ready, NativeSessionID: w.resumeID})
	}
}

func (w *worker) handle(f streamFrame) {
	switch f.Type {
	case "system":
		switch f.Subtype {
		case "init":
			w.usage.SetModel(f.Model)
			if !w.ready {
				w.ready = true // init repeats on every turn; report readiness once
				w.em.Emit(adapter.Event{Kind: adapter.Ready, NativeSessionID: f.SessionID})
			}
			// Every turn starts with init, also one that Claude Code starts by
			// itself (e.g. on a background task's notification); a message
			// queued during a turn joins that turn and has no init of its own.
			w.inTurn = true
			w.em.Emit(adapter.Event{Kind: adapter.TurnStarted})
			w.emitUsage()
		case "task_started":
			w.usage.Subagent(protocol.SubagentUsage{ID: f.TaskID, Type: f.SubagentType, Status: "running"})
			w.emitUsage()
			if f.IsBackgrounded != nil && *f.IsBackgrounded {
				w.bg.backgrounded(f.TaskID)
			}
		case "task_updated":
			var p taskPatch
			if json.Unmarshal(f.Patch, &p) == nil {
				if p.IsBackgrounded != nil && *p.IsBackgrounded {
					w.bg.backgrounded(f.TaskID)
				}
				if terminalTaskStatus(p.Status) {
					w.bg.ended(f.TaskID)
				}
			}
		case "task_notification":
			w.usage.Subagent(protocol.SubagentUsage{ID: f.TaskID, Status: f.Status, Tokens: f.Usage.TotalTokens})
			w.emitUsage()
			wasBackground := w.bg.has(f.TaskID)
			w.bg.ended(f.TaskID)
			key := f.TaskID + "/" + f.RunID
			if w.notified == nil {
				w.notified = map[string]bool{}
			}
			first := !w.notified[key]
			w.notified[key] = true
			if w.inTurn && first && wasBackground {
				w.lateNotice = true // unless a model call follows in this turn
			}
			if !w.inTurn && first { // a repeated notification starts nothing
				// Claude Code takes a turn of its own on it; announced before
				// the level drops, so the worker never looks idle in between.
				w.em.Emit(adapter.Event{Kind: adapter.TurnExpected})
			}
		case "background_tasks_changed":
			w.bg.setLevel(f.Tasks)
		}
		if p := w.bg.changed(); p != nil {
			w.em.Emit(adapter.Event{Kind: adapter.Background, Background: p})
		}
	case "assistant":
		w.lateNotice = false // the model has seen what was notified so far
		w.em.Emit(adapter.Event{Kind: adapter.Progress})
		var m struct {
			ID    string             `json:"id"`
			Model string             `json:"model"`
			Usage claudeMessageUsage `json:"usage"`
		}
		if json.Unmarshal(f.Message, &m) == nil && m.ID != "" {
			// A message streams as several frames with the same id and usage.
			w.usage.SetPending(m.ID, m.Model, m.Usage.tokens())
			w.emitUsage()
		}
		if hasBlock(f.Message, "tool_use") {
			w.em.Emit(adapter.Event{Kind: adapter.ToolStart})
		}
	case "user":
		if hasBlock(f.Message, "tool_result") {
			w.em.Emit(adapter.Event{Kind: adapter.ToolEnd})
		}
		var r struct {
			AgentID       string `json:"agentId"`
			AgentType     string `json:"agentType"`
			ResolvedModel string `json:"resolvedModel"`
			Status        string `json:"status"`
			TotalTokens   int64  `json:"totalTokens"`
		}
		if len(f.ToolUseResult) > 0 && json.Unmarshal(f.ToolUseResult, &r) == nil && r.AgentID != "" {
			w.usage.Subagent(protocol.SubagentUsage{ID: r.AgentID, Type: r.AgentType, Model: r.ResolvedModel, Status: r.Status, Tokens: r.TotalTokens})
			w.emitUsage()
		}
	case "result":
		w.inTurn = false
		if len(f.ModelUsage) > 0 {
			// Cumulative for the process, subagents included.
			by := map[string]protocol.Tokens{}
			for model, t := range f.ModelUsage {
				by[model] = protocol.Tokens{Input: t.Input, Output: t.Output, CacheRead: t.CacheRead, CacheWrite: t.CacheWrite,
					Reasoning: t.Thinking, Total: t.Input + t.Output + t.CacheRead + t.CacheWrite}
			}
			w.usage.ReplaceAll(by)
			w.emitUsage()
		}
		w.mu.Lock()
		interrupted := w.interrupt
		w.interrupt = false
		w.mu.Unlock()
		switch {
		case interrupted:
			w.em.Emit(adapter.Event{Kind: adapter.RunCancelled, Text: f.Result})
		case f.IsError || (f.Subtype != "" && f.Subtype != "success"):
			w.em.Emit(adapter.Event{Kind: adapter.RunFailed, Text: firstNonEmpty(f.Result, strings.Join(f.Errors, "; "), f.Subtype)})
		default:
			w.em.Emit(adapter.Event{Kind: adapter.RunCompleted, Text: f.Result})
		}
		if w.lateNotice {
			w.lateNotice = false
			w.em.Emit(adapter.Event{Kind: adapter.TurnExpected})
		}
	}
}

func (w *worker) emitUsage() {
	w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
}

func hasBlock(msg json.RawMessage, typ string) bool {
	var m struct {
		Content json.RawMessage `json:"content"`
	}
	if json.Unmarshal(msg, &m) != nil {
		return false
	}
	var blocks []struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(m.Content, &blocks) != nil {
		return false
	}
	for _, b := range blocks {
		if b.Type == typ {
			return true
		}
	}
	return false
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}
