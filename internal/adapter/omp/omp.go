// Package omp drives an `omp --mode rpc` worker over JSONL.
//
// Verified against omp 18.6/19.x: `ready` frame on start, `set_host_tools`
// registers controller tools (loadMode "essential" makes them directly
// callable), `host_tool_call` / `host_tool_result` round-trip, and a run ends
// with `prompt_result{status, sessionSettled:true}` once all continuations
// have settled.
package omp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const (
	toolAsk      = "ask_controller"
	toolComplete = "report_task_complete"
)

// Starter returns an adapter.Starter using the given omp binary.
func Starter(binary string) adapter.Starter {
	return func(ctx context.Context, spec adapter.StartSpec) (adapter.Worker, error) {
		return start(ctx, binary, spec)
	}
}

type worker struct {
	proc *adapter.Proc
	em   *adapter.Emitter

	mu       sync.Mutex
	nextID   int
	pending  map[string]chan json.RawMessage // rpc response by id
	busy     bool
	lastText string
	aborting bool
	usage    adapter.UsageTracker
}

func start(ctx context.Context, binary string, spec adapter.StartSpec) (*worker, error) {
	cmd := exec.Command(binary, "--mode", "rpc", "--cwd", spec.Cwd)
	if spec.ResumeSessionID != "" {
		cmd.Args = append(cmd.Args, "--resume", spec.ResumeSessionID)
	}
	cmd.Dir = spec.Cwd
	// Marks the process as a worker so an installed agentmgr receiver stays inactive in it.
	cmd.Env = append(os.Environ(), "AGENTMGR_WORKER=1", "AGENTMGR_SESSION_ID="+spec.SessionID)
	p, err := adapter.StartProc(cmd)
	if err != nil {
		return nil, fmt.Errorf("start omp: %w", err)
	}
	w := &worker{proc: p, em: adapter.NewEmitter(), pending: map[string]chan json.RawMessage{}}
	ready := make(chan struct{})
	go w.read(ready)

	select {
	case <-ready:
	case <-p.Exited():
		return w, nil // reader reports exit; supervisor emits start failure
	case <-ctx.Done():
		w.Kill(syscall.SIGKILL)
		return nil, ctx.Err()
	}
	tools := []map[string]any{
		{
			"name":        toolAsk,
			"description": "Ask the controlling agent (and through it the user) a question and wait for the answer. Use whenever you need a decision or information you cannot obtain yourself.",
			"parameters": map[string]any{"type": "object", "properties": map[string]any{
				"question": map[string]any{"type": "string"},
				"options":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, "required": []string{"question"}},
			"loadMode": "essential",
		},
		{
			"name":        toolComplete,
			"description": "Report that the whole delegated task is finished, with a short summary of the outcome. Call once, at the very end.",
			"parameters": map[string]any{"type": "object", "properties": map[string]any{
				"summary": map[string]any{"type": "string"},
			}, "required": []string{"summary"}},
			"loadMode": "essential",
		},
	}
	if _, err := w.call(ctx, map[string]any{"type": "set_host_tools", "tools": tools}); err != nil {
		w.Kill(syscall.SIGKILL)
		return nil, fmt.Errorf("set_host_tools: %w", err)
	}
	st, err := w.call(ctx, map[string]any{"type": "get_state"})
	if err != nil {
		w.Kill(syscall.SIGKILL)
		return nil, fmt.Errorf("get_state: %w", err)
	}
	var state struct {
		SessionID string `json:"sessionId"`
		Model     struct {
			ID string `json:"id"`
		} `json:"model"`
	}
	_ = json.Unmarshal(st, &state)
	if spec.ResumeSessionID != "" && state.SessionID != spec.ResumeSessionID {
		w.Kill(syscall.SIGKILL)
		return nil, fmt.Errorf("omp did not resume session %s", spec.ResumeSessionID)
	}
	w.usage.SetModel(state.Model.ID)
	w.em.Emit(adapter.Event{Kind: adapter.Ready, NativeSessionID: state.SessionID})
	if spec.Prompt == "" && spec.ResumeSessionID != "" {
		return w, nil // returning after a manual takeover: wait for the next message
	}
	if err := w.Send(ctx, spec.Prompt, protocol.DeliverQueue); err != nil {
		w.Kill(syscall.SIGKILL)
		return nil, err
	}
	return w, nil
}

func (w *worker) PID() int                     { return w.proc.PID() }
func (w *worker) Events() <-chan adapter.Event { return w.em.C() }
func (w *worker) Exit() adapter.ExitStatus     { return w.proc.Exit() }
func (w *worker) Kill(sig syscall.Signal)      { w.proc.Kill(sig) }
func (w *worker) Close() error {
	_, _ = w.call(context.Background(), map[string]any{"type": "abort"})
	return w.proc.Stdin.Close()
}

func (w *worker) Capabilities() map[string]protocol.Capability {
	return map[string]protocol.Capability{
		"questions":       protocol.CapSupported,
		"permissions":     protocol.CapSupported, // via extension UI confirm requests
		"interrupt":       protocol.CapSupported,
		"probe":           protocol.CapSupported,
		"steer":           protocol.CapSupported,
		"task_completion": protocol.CapSupported,
	}
}

func (w *worker) Send(ctx context.Context, text string, d protocol.DeliveryPolicy) error {
	w.mu.Lock()
	busy := w.busy
	w.busy = true
	w.mu.Unlock()
	cmd := map[string]any{"type": "prompt", "message": text}
	if busy {
		switch d {
		case protocol.DeliverSteer:
			cmd = map[string]any{"type": "steer", "message": text}
		default:
			cmd = map[string]any{"type": "follow_up", "message": text}
		}
	}
	_, err := w.call(ctx, cmd)
	return err
}

func (w *worker) Interrupt(ctx context.Context) error {
	w.mu.Lock()
	w.aborting = true
	w.mu.Unlock()
	_, err := w.call(ctx, map[string]any{"type": "abort"})
	return err
}

func (w *worker) Probe(ctx context.Context) error {
	_, err := w.call(ctx, map[string]any{"type": "get_state"})
	return err
}

func (w *worker) call(ctx context.Context, cmd map[string]any) (json.RawMessage, error) {
	w.mu.Lock()
	w.nextID++
	id := fmt.Sprintf("am%d", w.nextID)
	ch := make(chan json.RawMessage, 1)
	w.pending[id] = ch
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.pending, id); w.mu.Unlock() }()
	cmd["id"] = id
	if err := w.proc.WriteJSON(cmd); err != nil {
		return nil, err
	}
	select {
	case raw := <-ch:
		var r struct {
			Success bool            `json:"success"`
			Error   string          `json:"error"`
			Data    json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(raw, &r)
		if !r.Success {
			return nil, fmt.Errorf("omp %v: %s", cmd["type"], r.Error)
		}
		return r.Data, nil
	case <-w.proc.Exited():
		return nil, fmt.Errorf("omp exited")
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(60 * time.Second):
		return nil, fmt.Errorf("omp %v: timeout", cmd["type"])
	}
}

type rpcFrame struct {
	Type          string          `json:"type"`
	ID            string          `json:"id"`
	Command       string          `json:"command"`
	ToolName      string          `json:"toolName"`
	Arguments     json.RawMessage `json:"arguments"`
	TargetID      string          `json:"targetId"`
	Method        string          `json:"method"`
	Title         string          `json:"title"`
	Message       json.RawMessage `json:"message"`
	Options       json.RawMessage `json:"options"`
	Status        string          `json:"status"`
	Settled       bool            `json:"sessionSettled"`
	Error         string          `json:"error"`
	Placeholder   string          `json:"placeholder"`
	Result        json.RawMessage `json:"result"`
	PartialResult json.RawMessage `json:"partialResult"`
}

func (w *worker) read(ready chan struct{}) {
	readyOnce := sync.OnceFunc(func() { close(ready) })
	_ = link.ScanJSONL(w.proc.Stdout, link.MaxLine, func(line []byte) {
		var f rpcFrame
		if json.Unmarshal(line, &f) != nil {
			return
		}
		w.handle(f, line, readyOnce)
	}, nil)
	w.proc.Wait()
	w.em.Close()
}

func (w *worker) handle(f rpcFrame, raw []byte, readyOnce func()) {
	switch f.Type {
	case "ready":
		readyOnce()
	case "response":
		w.mu.Lock()
		ch := w.pending[f.ID]
		w.mu.Unlock()
		if ch != nil {
			ch <- json.RawMessage(raw)
		}
	case "agent_start", "turn_start", "message_end":
		w.em.Emit(adapter.Event{Kind: adapter.Progress})
		if f.Type == "message_end" {
			w.captureAssistantText(f.Message)
			w.countMessage(f.Message)
		}
	case "tool_execution_start":
		w.em.Emit(adapter.Event{Kind: adapter.ToolStart})
	case "tool_execution_update":
		if f.ToolName == "task" {
			w.countSubagents(f.PartialResult)
		}
	case "tool_execution_end":
		w.em.Emit(adapter.Event{Kind: adapter.ToolEnd})
		if f.ToolName == "task" {
			w.countSubagents(f.Result)
		}
	case "host_tool_call":
		w.hostToolCall(f)
	case "host_tool_cancel":
		w.em.Emit(adapter.Event{Kind: adapter.QuestionCancelled, NativeID: f.TargetID})
	case "extension_ui_request":
		w.uiRequest(f)
	case "prompt_result":
		if !f.Settled {
			return
		}
		w.mu.Lock()
		text, aborting := w.lastText, w.aborting
		w.busy, w.lastText, w.aborting = false, "", false
		w.mu.Unlock()
		switch {
		case aborting || f.Status == "aborted" || f.Status == "cancelled":
			w.em.Emit(adapter.Event{Kind: adapter.RunCancelled, Text: text})
		case f.Status == "completed":
			w.em.Emit(adapter.Event{Kind: adapter.RunCompleted, Text: text})
		default:
			w.em.Emit(adapter.Event{Kind: adapter.RunFailed, Text: firstNonEmpty(f.Error, f.Status, "run failed")})
		}
	}
}

// countMessage adds the tokens of one finished assistant message.
func (w *worker) countMessage(raw json.RawMessage) {
	var m struct {
		Role  string `json:"role"`
		Model string `json:"model"`
		Usage *struct {
			Input      int64 `json:"input"`
			Output     int64 `json:"output"`
			CacheRead  int64 `json:"cacheRead"`
			CacheWrite int64 `json:"cacheWrite"`
			Total      int64 `json:"totalTokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(raw, &m) != nil || m.Role != "assistant" || m.Usage == nil {
		return
	}
	u := m.Usage
	w.usage.SetModel(m.Model)
	w.usage.Add(m.Model, protocol.Tokens{Input: u.Input, Output: u.Output, CacheRead: u.CacheRead, CacheWrite: u.CacheWrite, Total: u.Total})
	w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
}

// countSubagents reads the progress of the subagents a task tool call runs.
func (w *worker) countSubagents(raw json.RawMessage) {
	var r struct {
		Details struct {
			Progress []struct {
				ID            string `json:"id"`
				Agent         string `json:"agent"`
				Status        string `json:"status"`
				Tokens        int64  `json:"tokens"`
				ResolvedModel string `json:"resolvedModelIdentity"`
			} `json:"progress"`
		} `json:"details"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &r) != nil || len(r.Details.Progress) == 0 {
		return
	}
	for _, p := range r.Details.Progress {
		// The identity is provider/model; messages name the model alone.
		_, model, ok := strings.Cut(p.ResolvedModel, "/")
		if !ok {
			model = p.ResolvedModel
		}
		w.usage.Subagent(protocol.SubagentUsage{ID: p.ID, Type: p.Agent, Model: model, Status: p.Status, Tokens: p.Tokens})
	}
	w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
}

func (w *worker) captureAssistantText(raw json.RawMessage) {
	var m struct {
		Role    string `json:"role"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(raw, &m) != nil || m.Role != "assistant" {
		return
	}
	var sb strings.Builder
	for _, c := range m.Content {
		if c.Type == "text" {
			sb.WriteString(c.Text)
		}
	}
	if sb.Len() > 0 {
		w.mu.Lock()
		w.lastText = sb.String()
		w.mu.Unlock()
	}
}

func (w *worker) hostToolCall(f rpcFrame) {
	respond := func(text string, isErr bool) error {
		return w.proc.WriteJSON(map[string]any{
			"type": "host_tool_result", "id": f.ID, "isError": isErr,
			"result": map[string]any{"content": []map[string]any{{"type": "text", "text": text}}},
		})
	}
	switch f.ToolName {
	case toolAsk:
		var a struct {
			Question string   `json:"question"`
			Options  []string `json:"options"`
		}
		_ = json.Unmarshal(f.Arguments, &a)
		w.em.Emit(adapter.Event{Kind: adapter.Question, NativeID: f.ID, Text: a.Question, Options: a.Options,
			Respond: func(r adapter.Reply) error {
				if r.Cancel {
					return respond("The question was closed without an answer.", true)
				}
				return respond(r.Text, false)
			}})
	case toolComplete:
		var a struct {
			Summary string `json:"summary"`
		}
		_ = json.Unmarshal(f.Arguments, &a)
		w.em.Emit(adapter.Event{Kind: adapter.TaskCompleted, Text: a.Summary})
		_ = respond("recorded", false)
	default:
		_ = respond("unknown host tool "+f.ToolName, true)
	}
}

// uiRequest maps interactive extension UI requests. Display-only methods
// (setStatus, setWidget, notify, ...) are ignored.
func (w *worker) uiRequest(f rpcFrame) {
	text := f.Title
	if m := rawString(f.Message); m != "" {
		text = strings.TrimSpace(text + "\n" + m)
	}
	switch f.Method {
	case "confirm":
		w.em.Emit(adapter.Event{Kind: adapter.Permission, NativeID: f.ID, Action: text,
			Respond: func(r adapter.Reply) error {
				if r.Cancel {
					return w.proc.WriteJSON(map[string]any{"type": "extension_ui_response", "id": f.ID, "cancelled": true})
				}
				return w.proc.WriteJSON(map[string]any{"type": "extension_ui_response", "id": f.ID, "confirmed": r.Allow})
			}})
	case "select", "input", "editor":
		var opts []string
		var raw []json.RawMessage
		if json.Unmarshal(f.Options, &raw) == nil {
			for _, o := range raw {
				if s := rawString(o); s != "" {
					opts = append(opts, s)
				} else {
					var lo struct{ Label, Value string }
					if json.Unmarshal(o, &lo) == nil {
						opts = append(opts, firstNonEmpty(lo.Value, lo.Label))
					}
				}
			}
		}
		w.em.Emit(adapter.Event{Kind: adapter.Question, NativeID: f.ID, Text: firstNonEmpty(text, f.Placeholder), Options: opts,
			Respond: func(r adapter.Reply) error {
				if r.Cancel {
					return w.proc.WriteJSON(map[string]any{"type": "extension_ui_response", "id": f.ID, "cancelled": true})
				}
				return w.proc.WriteJSON(map[string]any{"type": "extension_ui_response", "id": f.ID, "value": r.Text})
			}})
	case "cancel":
		w.em.Emit(adapter.Event{Kind: adapter.QuestionCancelled, NativeID: f.TargetID})
		w.em.Emit(adapter.Event{Kind: adapter.PermissionCancelled, NativeID: f.TargetID})
	}
}

func rawString(r json.RawMessage) string {
	var s string
	if json.Unmarshal(r, &s) == nil {
		return s
	}
	return ""
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}
