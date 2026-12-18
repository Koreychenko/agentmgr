// Package codex drives a `codex app-server` worker over JSON-RPC (JSONL on stdio).
//
// Verified against codex-cli 0.166/0.172:
//   - handshake: `initialize` (with experimentalApi, needed for dynamic tools), then `initialized`;
//   - `thread/start{cwd, dynamicTools}` creates the native thread; the controller tools
//     (ask_controller, report_task_complete) arrive as `item/tool/call` server requests;
//   - work runs in turns: `turn/start`, `turn/steer`, `turn/interrupt`, and ends with
//     `turn/completed{turn.status}`;
//   - approvals arrive as server requests (`item/commandExecution/requestApproval`,
//     `item/fileChange/requestApproval`, `item/permissions/requestApproval`,
//     `mcpServer/elicitation/request`); Codex's own questions as `item/tool/requestUserInput`;
//     a request Codex withdraws on its own is reported by `serverRequest/resolved`.
//
// Approval and sandbox policy are left to the user's Codex configuration
// (~/.codex/config.toml and the project's), like project settings for Claude.
package codex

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

	callTimeout   = 60 * time.Second
	progressEvery = time.Second
)

const workerInstructions = "You run as a background worker supervised by a controlling agent. " +
	"When you need a decision or information from the user, call the " + toolAsk + " tool and wait for the answer; do not ask in plain text. " +
	"When the whole delegated task is finished, call " + toolComplete + " with a short summary."

// Starter returns an adapter.Starter using the given codex binary and extra
// app-server arguments (such as `-c key=value` config overrides).
func Starter(binary string, args ...string) adapter.Starter {
	return func(ctx context.Context, spec adapter.StartSpec) (adapter.Worker, error) {
		return start(ctx, binary, args, spec)
	}
}

type worker struct {
	proc *adapter.Proc
	em   *adapter.Emitter

	mu           sync.Mutex
	nextID       int
	pending      map[string]chan rpcMessage // our requests awaiting a response, by id
	threadID     string
	model        string
	usage        adapter.UsageTracker
	turnID       string   // active turn ("" when idle)
	doneTurn     string   // last completed turn, to ignore a late turn/start response
	starting     bool     // turn/start sent, turn id not known yet
	queue        []string // follow-ups waiting for the active turn to end
	lastText     string   // last agent message of the current run
	interrupting bool
	lastProgress time.Time
}

type rpcMessage struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func start(ctx context.Context, binary string, args []string, spec adapter.StartSpec) (*worker, error) {
	if err := spec.CheckScheduled(); err != nil {
		return nil, err
	}
	cmd := exec.Command(binary, append([]string{"app-server"}, args...)...)
	if spec.ResumeSessionID != "" {
		// thread/resume cannot register dynamicTools on a terminal thread.
		// Use a process-local worker MCP, never the controller's manager socket.
		command, _ := json.Marshal(spec.SelfBinary)
		argv, _ := json.Marshal([]string{"worker-tools", "--session", spec.SessionID, "--socket", spec.SupervisorSocket})
		cmd.Args = append(cmd.Args,
			"-c", "mcp_servers.agentmgr_worker.command="+string(command),
			"-c", "mcp_servers.agentmgr_worker.args="+string(argv),
			"-c", "mcp_servers.agentmgr_worker.required=true",
			"-c", "mcp_servers.agentmgr_worker.tool_timeout_sec=86400",
			"-c", `mcp_servers.agentmgr_worker.tools.ask_controller.approval_mode="approve"`,
			"-c", `mcp_servers.agentmgr_worker.tools.report_task_complete.approval_mode="approve"`)
	}
	cmd.Dir = spec.Cwd
	cmd.Env = append(os.Environ(), "AGENTMGR_WORKER=1", "AGENTMGR_SESSION_ID="+spec.SessionID, "NO_COLOR=1") // plain stderr for crash details
	if spec.Scheduled {
		cmd.Env = adapter.ScheduledEnv(os.Environ(), spec.ScheduledRunID, "NO_COLOR=1")
		cmd.SysProcAttr = adapter.ScheduledProcAttr()
	}
	p, err := adapter.StartProc(cmd)
	if err != nil {
		return nil, fmt.Errorf("start codex: %w", err)
	}
	w := &worker{proc: p, em: adapter.NewEmitter(), pending: map[string]chan rpcMessage{}}
	go w.read()

	fail := func(step string, err error) (*worker, error) {
		w.Kill(syscall.SIGKILL)
		return nil, fmt.Errorf("codex %s: %w", step, err)
	}
	if _, err := w.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]any{"name": "agentmgr", "version": "1"},
		"capabilities": map[string]any{"experimentalApi": true},
	}); err != nil {
		return fail("initialize", err)
	}
	if err := w.notify("initialized", nil); err != nil {
		return fail("initialized", err)
	}
	method := "thread/start"
	params := map[string]any{"cwd": spec.Cwd, "developerInstructions": workerInstructions}
	switch {
	case spec.Scheduled:
		// A fresh saved thread without controller tools: nobody can answer.
		params["developerInstructions"] = adapter.ScheduledInstructions
	case spec.ResumeSessionID == "":
		params["dynamicTools"] = dynamicTools()
	default:
		method = "thread/resume"
		params["threadId"] = spec.ResumeSessionID
		params["excludeTurns"] = true
		params["developerInstructions"] = workerInstructions + " Use the agentmgr_worker MCP server for both tools."
	}
	res, err := w.call(ctx, method, params)
	if err != nil {
		return fail(method, err)
	}
	var ts struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
		Model string `json:"model"`
	}
	if err := json.Unmarshal(res, &ts); err != nil || ts.Thread.ID == "" {
		return fail(method, fmt.Errorf("missing thread id"))
	}
	if spec.ResumeSessionID != "" && ts.Thread.ID != spec.ResumeSessionID {
		return fail(method, fmt.Errorf("unexpected thread id %q", ts.Thread.ID))
	}
	w.mu.Lock()
	w.threadID, w.model = ts.Thread.ID, ts.Model
	w.mu.Unlock()
	w.usage.SetModel(ts.Model)
	if spec.Scheduled {
		// Admitted before any turn exists: no work runs without a stored ID.
		if err := spec.Admit(ts.Thread.ID); err != nil {
			return fail("admit", err)
		}
	}
	w.em.Emit(adapter.Event{Kind: adapter.Ready, NativeSessionID: ts.Thread.ID})
	if spec.Prompt == "" && spec.ResumeSessionID != "" {
		return w, nil // returning after a manual takeover: wait for the next message
	}
	if err := w.Send(ctx, spec.Prompt, protocol.DeliverQueue); err != nil {
		return fail("turn/start", err)
	}
	return w, nil
}

func dynamicTools() []map[string]any {
	return []map[string]any{
		{
			"type":        "function",
			"name":        toolAsk,
			"description": "Ask the controlling agent (and through it the user) a question and wait for the answer. Use whenever you need a decision or information you cannot obtain yourself.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{
				"question": map[string]any{"type": "string"},
				"options":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, "required": []string{"question"}},
		},
		{
			"type":        "function",
			"name":        toolComplete,
			"description": "Report that the whole delegated task is finished, with a short summary of the outcome. Call once, at the very end.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{
				"summary": map[string]any{"type": "string"},
			}, "required": []string{"summary"}},
		},
	}
}

func (w *worker) PID() int                     { return w.proc.PID() }
func (w *worker) Events() <-chan adapter.Event { return w.em.C() }
func (w *worker) Exit() adapter.ExitStatus     { return w.proc.Exit() }
func (w *worker) Kill(sig syscall.Signal)      { w.proc.Kill(sig) }

// Close interrupts the active turn and closes stdin; app-server exits on EOF.
func (w *worker) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = w.Interrupt(ctx)
	return w.proc.Stdin.Close()
}

func (w *worker) Capabilities() map[string]protocol.Capability {
	return map[string]protocol.Capability{
		"questions":       protocol.CapSupported,
		"permissions":     protocol.CapSupported,
		"interrupt":       protocol.CapSupported,
		"probe":           protocol.CapSupported,
		"steer":           protocol.CapSupported,
		"task_completion": protocol.CapSupported,
	}
}

// Send starts a turn when idle. While a turn is active, steer appends to it and
// queue holds the text until the turn ends; queued texts then start one turn, so
// the run completes once, like an OMP follow-up.
func (w *worker) Send(ctx context.Context, text string, d protocol.DeliveryPolicy) error {
	w.mu.Lock()
	busy := w.turnID != "" || w.starting
	turnID := w.turnID
	switch {
	case !busy:
		w.starting = true
		w.lastText = ""
	case d == protocol.DeliverSteer && turnID != "":
		// steer below
	default:
		w.queue = append(w.queue, text)
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()
	if busy {
		_, err := w.call(ctx, "turn/steer", map[string]any{
			"threadId": w.thread(), "expectedTurnId": turnID, "input": textInput(text),
		})
		return err
	}
	return w.startTurn(ctx, text)
}

func (w *worker) startTurn(ctx context.Context, text string) error {
	res, err := w.call(ctx, "turn/start", map[string]any{"threadId": w.thread(), "input": textInput(text)})
	w.mu.Lock()
	defer w.mu.Unlock()
	w.starting = false
	if err != nil {
		return err
	}
	var r struct {
		Turn struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"turn"`
	}
	if json.Unmarshal(res, &r) == nil && r.Turn.ID != "" && w.turnID == "" && r.Turn.ID != w.doneTurn && r.Turn.Status == "inProgress" {
		w.turnID = r.Turn.ID
	}
	return nil
}

func textInput(text string) []map[string]any {
	return []map[string]any{{"type": "text", "text": text}}
}

func (w *worker) thread() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.threadID
}

func (w *worker) Interrupt(ctx context.Context) error {
	w.mu.Lock()
	turnID, threadID := w.turnID, w.threadID
	w.queue = nil
	if turnID != "" {
		w.interrupting = true
	}
	w.mu.Unlock()
	if turnID == "" {
		return nil
	}
	_, err := w.call(ctx, "turn/interrupt", map[string]any{"threadId": threadID, "turnId": turnID})
	return err
}

func (w *worker) Probe(ctx context.Context) error {
	_, err := w.call(ctx, "thread/read", map[string]any{"threadId": w.thread()})
	return err
}

func (w *worker) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	w.mu.Lock()
	w.nextID++
	id := fmt.Sprintf(`"am%d"`, w.nextID)
	ch := make(chan rpcMessage, 1)
	w.pending[id] = ch
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.pending, id); w.mu.Unlock() }()
	if err := w.proc.WriteJSON(map[string]any{"id": json.RawMessage(id), "method": method, "params": params}); err != nil {
		return nil, err
	}
	t := time.NewTimer(callTimeout)
	defer t.Stop()
	select {
	case m := <-ch:
		if m.Error != nil {
			return nil, fmt.Errorf("%s: %s (code %d)", method, m.Error.Message, m.Error.Code)
		}
		return m.Result, nil
	case <-w.proc.Exited():
		return nil, fmt.Errorf("%s: codex exited", method)
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.C:
		return nil, fmt.Errorf("%s: timeout", method)
	}
}

func (w *worker) notify(method string, params any) error {
	m := map[string]any{"method": method}
	if params != nil {
		m["params"] = params
	}
	return w.proc.WriteJSON(m)
}

func (w *worker) reply(id json.RawMessage, result any) error {
	return w.proc.WriteJSON(map[string]any{"id": id, "result": result})
}

func (w *worker) replyError(id json.RawMessage, code int, msg string) error {
	return w.proc.WriteJSON(map[string]any{"id": id, "error": map[string]any{"code": code, "message": msg}})
}

func (w *worker) read() {
	_ = link.ScanJSONL(w.proc.Stdout, link.MaxLine, func(line []byte) {
		var m rpcMessage
		if json.Unmarshal(line, &m) != nil {
			return
		}
		switch {
		case m.Method != "" && len(m.ID) > 0:
			w.serverRequest(m)
		case m.Method != "":
			w.notification(m)
		case len(m.ID) > 0:
			w.mu.Lock()
			ch := w.pending[string(m.ID)]
			w.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		}
	}, nil)
	w.proc.Wait()
	w.em.Close()
}

// progress reports liveness, at most once per progressEvery for streaming deltas.
func (w *worker) progress(force bool) {
	w.mu.Lock()
	now := time.Now()
	if !force && now.Sub(w.lastProgress) < progressEvery {
		w.mu.Unlock()
		return
	}
	w.lastProgress = now
	w.mu.Unlock()
	w.em.Emit(adapter.Event{Kind: adapter.Progress})
}

type threadItem struct {
	Type    string `json:"type"`
	Text    string `json:"text"`
	Command string `json:"command"`
	// subAgentActivity
	Kind          string `json:"kind"`
	AgentThreadID string `json:"agentThreadId"`
	AgentPath     string `json:"agentPath"`
	Model         string `json:"model"`
}

// toolItems are thread items that represent tool work (tracked for the tool deadline).
var toolItems = map[string]bool{
	"commandExecution": true, "fileChange": true, "mcpToolCall": true,
	"dynamicToolCall": true, "webSearch": true, "collabAgentToolCall": true,
}

func (w *worker) notification(m rpcMessage) {
	var scope struct {
		ThreadID string `json:"threadId"`
	}
	_ = json.Unmarshal(m.Params, &scope)
	if m.Method == "thread/tokenUsage/updated" {
		w.tokenUsage(scope.ThreadID, m.Params)
		return
	}
	if scope.ThreadID != "" && scope.ThreadID != w.thread() {
		// A subagent's own thread: its turns and messages are not the worker's.
		w.progress(false)
		return
	}
	switch m.Method {
	case "turn/started":
		var p struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(m.Params, &p)
		w.mu.Lock()
		w.turnID = p.Turn.ID
		w.mu.Unlock()
		w.progress(true)
	case "item/started", "item/completed":
		var p struct {
			Item threadItem `json:"item"`
		}
		_ = json.Unmarshal(m.Params, &p)
		w.progress(true)
		if toolItems[p.Item.Type] {
			kind := adapter.ToolStart
			if m.Method == "item/completed" {
				kind = adapter.ToolEnd
			}
			w.em.Emit(adapter.Event{Kind: kind})
		}
		if p.Item.Type == "subAgentActivity" && p.Item.AgentThreadID != "" {
			status := p.Item.Kind
			if status == "started" {
				status = "running"
			}
			w.usage.Subagent(protocol.SubagentUsage{ID: p.Item.AgentThreadID, Type: p.Item.AgentPath, Model: p.Item.Model, Status: status})
			w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
		}
		if m.Method == "item/completed" && p.Item.Type == "agentMessage" && strings.TrimSpace(p.Item.Text) != "" {
			w.mu.Lock()
			w.lastText = p.Item.Text
			w.mu.Unlock()
		}
	case "turn/completed":
		w.turnCompleted(m.Params)
	case "serverRequest/resolved":
		var p struct {
			RequestID json.RawMessage `json:"requestId"`
		}
		_ = json.Unmarshal(m.Params, &p)
		id := nativeID(p.RequestID)
		w.em.Emit(adapter.Event{Kind: adapter.QuestionCancelled, NativeID: id})
		w.em.Emit(adapter.Event{Kind: adapter.PermissionCancelled, NativeID: id})
	default:
		if strings.HasSuffix(m.Method, "Delta") || strings.HasSuffix(m.Method, "/delta") || strings.HasPrefix(m.Method, "turn/") {
			w.progress(false)
		}
	}
}

// tokenUsage records a thread's cumulative token use: the worker's own thread
// counts for its model, any other thread is a subagent's.
func (w *worker) tokenUsage(threadID string, params json.RawMessage) {
	var p struct {
		TokenUsage struct {
			Total struct {
				Total     int64 `json:"totalTokens"`
				Input     int64 `json:"inputTokens"`
				Cached    int64 `json:"cachedInputTokens"`
				CacheW    int64 `json:"cacheWriteInputTokens"`
				Output    int64 `json:"outputTokens"`
				Reasoning int64 `json:"reasoningOutputTokens"`
			} `json:"total"`
		} `json:"tokenUsage"`
	}
	if json.Unmarshal(params, &p) != nil || threadID == "" {
		return
	}
	t := p.TokenUsage.Total
	if threadID == w.thread() {
		w.mu.Lock()
		model := w.model
		w.mu.Unlock()
		w.usage.Set(model, protocol.Tokens{Input: max(t.Input-t.Cached, 0), Output: t.Output, CacheRead: t.Cached,
			CacheWrite: t.CacheW, Reasoning: t.Reasoning, Total: t.Total})
	} else {
		w.usage.Subagent(protocol.SubagentUsage{ID: threadID, Tokens: t.Total})
	}
	w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
}

func (w *worker) turnCompleted(params json.RawMessage) {
	var p struct {
		Turn struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		} `json:"turn"`
	}
	_ = json.Unmarshal(params, &p)
	w.mu.Lock()
	if w.turnID != "" && p.Turn.ID != "" && p.Turn.ID != w.turnID {
		w.mu.Unlock()
		return // a stale turn
	}
	w.turnID, w.doneTurn = "", p.Turn.ID
	interrupted := w.interrupting
	w.interrupting = false
	queued := w.queue
	w.queue = nil
	text := w.lastText
	if len(queued) > 0 && p.Turn.Status == "completed" && !interrupted {
		w.starting = true
		w.mu.Unlock()
		// The controller's follow-ups continue the same run: no completion yet.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
			defer cancel()
			if err := w.startTurn(ctx, strings.Join(queued, "\n\n")); err != nil {
				w.em.Emit(adapter.Event{Kind: adapter.RunFailed, Text: "starting queued follow-up: " + err.Error()})
			}
		}()
		return
	}
	w.lastText = ""
	w.mu.Unlock()
	switch {
	case interrupted || p.Turn.Status == "interrupted":
		w.em.Emit(adapter.Event{Kind: adapter.RunCancelled, Text: text})
	case p.Turn.Status == "completed":
		w.em.Emit(adapter.Event{Kind: adapter.RunCompleted, Text: text})
	default:
		msg := p.Turn.Status
		if p.Turn.Error != nil && p.Turn.Error.Message != "" {
			msg = p.Turn.Error.Message
		}
		w.em.Emit(adapter.Event{Kind: adapter.RunFailed, Text: firstNonEmpty(msg, "turn failed")})
	}
}

// serverRequest handles a request from Codex; every request gets an answer so
// Codex never hangs on us.
func (w *worker) serverRequest(m rpcMessage) {
	id := nativeID(m.ID)
	switch m.Method {
	case "item/tool/call":
		w.toolCall(m)
	case "item/commandExecution/requestApproval":
		var p struct {
			Command string `json:"command"`
			Cwd     string `json:"cwd"`
			Reason  string `json:"reason"`
		}
		_ = json.Unmarshal(m.Params, &p)
		action := "Run command: " + p.Command
		if p.Cwd != "" {
			action += "\n(in " + p.Cwd + ")"
		}
		w.permission(m, id, withReason(action, p.Reason), func(r adapter.Reply) any {
			return map[string]any{"decision": decision(r)}
		})
	case "item/fileChange/requestApproval":
		var p struct {
			GrantRoot string `json:"grantRoot"`
			Reason    string `json:"reason"`
		}
		_ = json.Unmarshal(m.Params, &p)
		action := "Apply file changes"
		if p.GrantRoot != "" {
			action += " (write access to " + p.GrantRoot + ")"
		}
		w.permission(m, id, withReason(action, p.Reason), func(r adapter.Reply) any {
			return map[string]any{"decision": decision(r)}
		})
	case "item/permissions/requestApproval":
		var p struct {
			Permissions json.RawMessage `json:"permissions"`
			Reason      string          `json:"reason"`
		}
		_ = json.Unmarshal(m.Params, &p)
		action := "Grant additional permissions: " + string(p.Permissions)
		w.permission(m, id, withReason(action, p.Reason), func(r adapter.Reply) any {
			if r.Allow && !r.Cancel {
				return map[string]any{"permissions": p.Permissions, "scope": "turn"}
			}
			return map[string]any{"permissions": map[string]any{}}
		})
	case "mcpServer/elicitation/request":
		var p struct {
			ServerName string `json:"serverName"`
			Message    string `json:"message"`
		}
		_ = json.Unmarshal(m.Params, &p)
		action := "MCP server " + p.ServerName + " asks: " + p.Message
		w.permission(m, id, action, func(r adapter.Reply) any {
			switch {
			case r.Cancel:
				return map[string]any{"action": "cancel"}
			case r.Allow:
				return map[string]any{"action": "accept", "content": map[string]any{}}
			default:
				return map[string]any{"action": "decline"}
			}
		})
	case "item/tool/requestUserInput":
		w.userInput(m, id)
	default:
		_ = w.replyError(m.ID, -32601, "agentmgr worker does not handle "+m.Method)
	}
}

func (w *worker) permission(m rpcMessage, id, action string, answer func(adapter.Reply) any) {
	w.em.Emit(adapter.Event{Kind: adapter.Permission, NativeID: id, Action: action, Input: m.Params,
		Respond: func(r adapter.Reply) error { return w.reply(m.ID, answer(r)) }})
}

func decision(r adapter.Reply) string {
	switch {
	case r.Cancel:
		return "cancel"
	case r.Allow:
		return "accept"
	default:
		return "decline"
	}
}

func withReason(action, reason string) string {
	if reason == "" {
		return action
	}
	return action + "\nReason: " + reason
}

func (w *worker) toolCall(m rpcMessage) {
	var p struct {
		Tool      string          `json:"tool"`
		Arguments json.RawMessage `json:"arguments"`
	}
	_ = json.Unmarshal(m.Params, &p)
	respond := func(text string, ok bool) error {
		return w.reply(m.ID, map[string]any{
			"success":      ok,
			"contentItems": []map[string]any{{"type": "inputText", "text": text}},
		})
	}
	switch p.Tool {
	case toolAsk:
		var a struct {
			Question string   `json:"question"`
			Options  []string `json:"options"`
		}
		_ = json.Unmarshal(p.Arguments, &a)
		w.em.Emit(adapter.Event{Kind: adapter.Question, NativeID: nativeID(m.ID), Text: a.Question, Options: a.Options,
			Respond: func(r adapter.Reply) error {
				if r.Cancel {
					return respond("The question was closed without an answer.", false)
				}
				return respond(r.Text, true)
			}})
	case toolComplete:
		var a struct {
			Summary string `json:"summary"`
		}
		_ = json.Unmarshal(p.Arguments, &a)
		w.em.Emit(adapter.Event{Kind: adapter.TaskCompleted, Text: a.Summary})
		_ = respond("recorded", true)
	default:
		_ = respond("unknown tool "+p.Tool, false)
	}
}

// userInput maps Codex's own request_user_input. Several questions are shown
// together; the controller's single answer is given to each of them.
func (w *worker) userInput(m rpcMessage, id string) {
	var p struct {
		Questions []struct {
			ID       string `json:"id"`
			Header   string `json:"header"`
			Question string `json:"question"`
			Options  []struct {
				Label string `json:"label"`
			} `json:"options"`
		} `json:"questions"`
	}
	_ = json.Unmarshal(m.Params, &p)
	var text []string
	var opts []string
	for _, q := range p.Questions {
		text = append(text, strings.TrimSpace(q.Header+"\n"+q.Question))
		for _, o := range q.Options {
			opts = append(opts, o.Label)
		}
	}
	w.em.Emit(adapter.Event{Kind: adapter.Question, NativeID: id, Text: strings.Join(text, "\n\n"), Options: opts,
		Respond: func(r adapter.Reply) error {
			answers := map[string]any{}
			if !r.Cancel {
				for _, q := range p.Questions {
					answers[q.ID] = map[string]any{"answers": []string{r.Text}}
				}
			}
			return w.reply(m.ID, map[string]any{"answers": answers})
		}})
}

// nativeID turns a JSON-RPC id (string or number) into a stable string.
func nativeID(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}
