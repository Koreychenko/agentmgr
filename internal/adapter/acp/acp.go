package acp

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
	protocolVersion = 1
	callTimeout     = 60 * time.Second
	progressEvery   = time.Second

	codeAuthRequired   = -32000
	codeMethodNotFound = -32601

	// MCPServerName is the name under which worker-tools is passed to the agent.
	MCPServerName = "agentmgr"
)

const instructionsWithTools = "You run as a background worker supervised by a controlling agent. " +
	"When you need a decision or information from the user, call the ask_controller tool of the " + MCPServerName +
	" MCP server and wait for the answer; do not ask in plain text. " +
	"When the whole delegated task is finished, call its report_task_complete tool with a short summary."

const instructionsWithoutTools = "You run as a background worker supervised by a controlling agent. " +
	"You cannot ask questions while you work: if you need a decision or information from the user, stop and end your turn " +
	"with the question as your final message; the answer arrives as the next message. " +
	"When the whole delegated task is finished, end with a short summary of the outcome."

type rpcMessage struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string {
	msg := e.Message
	var d struct {
		Details string `json:"details"`
	}
	if json.Unmarshal(e.Data, &d) == nil && d.Details != "" {
		msg += ": " + d.Details
	}
	return fmt.Sprintf("%s (code %d)", msg, e.Code)
}

// usage is ACP's (unstable) PromptResponse.usage.
type usage struct {
	Input       int64 `json:"inputTokens"`
	Output      int64 `json:"outputTokens"`
	Total       int64 `json:"totalTokens"`
	Thought     int64 `json:"thoughtTokens"`
	CachedRead  int64 `json:"cachedReadTokens"`
	CachedWrite int64 `json:"cachedWriteTokens"`
}

type permReq struct {
	timer *time.Timer
}

type worker struct {
	prof  Profile
	proc  *adapter.Proc
	em    *adapter.Emitter
	usage adapter.UsageTracker
	tools bool // worker-tools are attached

	// sendMu orders writing a session/prompt against Interrupt, so a cancel
	// never reaches the agent between two turns of one run and gets lost.
	sendMu sync.Mutex

	mu           sync.Mutex
	nextID       int
	pending      map[string]func(rpcMessage) // our requests awaiting a response, by id
	sessionID    string
	model        string
	busy         bool            // a run is active: a session/prompt is outstanding or about to be sent
	interrupting bool            // Interrupt was called for the active run
	queue        []string        // follow-ups waiting for the active turn to end
	instructed   bool            // worker instructions were sent with the first prompt
	cur          strings.Builder // agent message text since the last tool call
	lastMsg      string          // the last non-empty message before a tool call
	afterTool    bool            // a tool call ended the current message
	output       bool            // the current turn produced text or tool calls
	active       map[string]bool // tool calls in progress
	perms        map[string]*permReq
	lastProgress time.Time
}

func start(binary string, prof Profile) adapter.Starter {
	return func(ctx context.Context, spec adapter.StartSpec) (adapter.Worker, error) {
		return startWorker(ctx, binary, prof, spec)
	}
}

func startWorker(ctx context.Context, binary string, prof Profile, spec adapter.StartSpec) (*worker, error) {
	name := prof.Name
	if name == "" {
		name = "acp agent"
	}
	cmd := exec.Command(binary, prof.Args...)
	cmd.Dir = spec.Cwd
	env := append(os.Environ(), "AGENTMGR_WORKER=1", "AGENTMGR_SESSION_ID="+spec.SessionID, "NO_COLOR=1")
	if prof.Env != nil {
		env = prof.Env(env)
	}
	cmd.Env = env
	p, err := adapter.StartProc(cmd)
	if err != nil {
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	w := &worker{prof: prof, proc: p, em: adapter.NewEmitter(), pending: map[string]func(rpcMessage){},
		active: map[string]bool{}, perms: map[string]*permReq{}}
	w.tools = prof.WorkerTools && spec.SelfBinary != "" && spec.SupervisorSocket != ""
	go w.read()

	fail := func(step string, err error) (*worker, error) {
		w.Kill(syscall.SIGKILL)
		return nil, fmt.Errorf("%s %s: %w", name, step, err)
	}
	res, err := w.call(ctx, "initialize", map[string]any{
		"protocolVersion": protocolVersion,
		"clientCapabilities": map[string]any{
			"fs":       map[string]any{"readTextFile": false, "writeTextFile": false},
			"terminal": false,
		},
		"clientInfo": map[string]any{"name": "agentmgr", "version": "1"},
	})
	if err != nil {
		return fail("initialize", err)
	}
	var ini struct {
		ProtocolVersion int `json:"protocolVersion"`
	}
	if err := json.Unmarshal(res, &ini); err != nil || ini.ProtocolVersion != protocolVersion {
		return fail("initialize", fmt.Errorf("unsupported ACP protocol version in %s", res))
	}

	res, err = w.call(ctx, "session/new", map[string]any{"cwd": spec.Cwd, "mcpServers": w.mcpServers(spec)})
	if err != nil {
		if re, ok := err.(*callError); ok && re.rpc != nil && re.rpc.Code == codeAuthRequired && prof.AuthHint != "" {
			err = fmt.Errorf("%w; %s", err, prof.AuthHint)
		}
		return fail("session/new", err)
	}
	var sn struct {
		SessionID string `json:"sessionId"`
		Models    struct {
			Current string `json:"currentModelId"`
		} `json:"models"`
		ConfigOptions []struct {
			ID           string          `json:"id"`
			Type         string          `json:"type"`
			CurrentValue json.RawMessage `json:"currentValue"`
		} `json:"configOptions"`
	}
	if err := json.Unmarshal(res, &sn); err != nil || sn.SessionID == "" {
		return fail("session/new", fmt.Errorf("no sessionId in %s", res))
	}
	w.mu.Lock()
	w.sessionID, w.model = sn.SessionID, sn.Models.Current
	w.mu.Unlock()
	w.usage.SetModel(sn.Models.Current)
	// Never run with the agent's own blanket auto-approval: permissions belong
	// to the controller. (Cline exposes it as the boolean option auto_approve.)
	for _, o := range sn.ConfigOptions {
		if o.ID == "auto_approve" && o.Type == "boolean" && string(o.CurrentValue) == "true" {
			if _, err := w.call(ctx, "session/set_config_option", map[string]any{
				"sessionId": sn.SessionID, "configId": o.ID, "type": "boolean", "value": false,
			}); err != nil {
				return fail("disabling auto_approve", err)
			}
		}
	}
	w.em.Emit(adapter.Event{Kind: adapter.Ready, NativeSessionID: sn.SessionID})
	if err := w.Send(ctx, spec.Prompt, protocol.DeliverQueue); err != nil {
		return fail("session/prompt", err)
	}
	return w, nil
}

func (w *worker) mcpServers(spec adapter.StartSpec) []map[string]any {
	if !w.tools {
		return []map[string]any{}
	}
	return []map[string]any{{
		"name":    MCPServerName,
		"command": spec.SelfBinary,
		"args":    []string{"worker-tools", "--session", spec.SessionID, "--socket", spec.SupervisorSocket, "--no-permission-prompt"},
		"env":     []any{},
	}}
}

func (w *worker) PID() int                     { return w.proc.PID() }
func (w *worker) Events() <-chan adapter.Event { return w.em.C() }
func (w *worker) Exit() adapter.ExitStatus     { return w.proc.Exit() }
func (w *worker) Kill(sig syscall.Signal)      { w.proc.Kill(sig) }

// Close cancels the active turn and closes stdin; ACP agents exit on EOF.
func (w *worker) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = w.Interrupt(ctx)
	return w.proc.Stdin.Close()
}

func (w *worker) Capabilities() map[string]protocol.Capability {
	c := func(ok bool) protocol.Capability {
		if ok {
			return protocol.CapSupported
		}
		return protocol.CapUnsupported
	}
	return map[string]protocol.Capability{
		"questions":       c(w.tools),
		"permissions":     protocol.CapSupported,
		"interrupt":       protocol.CapSupported,
		"probe":           protocol.CapUnsupported,
		"steer":           protocol.CapUnsupported, // ACP has no way to add input to a running turn
		"task_completion": c(w.tools),
		"usage":           c(w.prof.UsageCumulative),
	}
}

// Send starts a turn when idle. While a turn runs, follow-ups wait in a queue
// and start one turn together after it ends, so the run completes once; a
// follow-up sent after Interrupt starts that turn instead of being dropped.
// ACP cannot add input to a running turn, so steer is refused.
func (w *worker) Send(_ context.Context, text string, d protocol.DeliveryPolicy) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.mu.Lock()
	if w.busy {
		if d == protocol.DeliverSteer {
			w.mu.Unlock()
			return protocol.Errorf(protocol.ErrCapabilityUnsupported, "%s cannot steer a running turn over ACP", w.prof.Name)
		}
		w.queue = append(w.queue, text)
		w.mu.Unlock()
		return nil
	}
	w.busy = true
	w.resetTurnLocked()
	if !w.instructed {
		w.instructed = true
		ins := instructionsWithoutTools
		if w.tools {
			ins = instructionsWithTools
		}
		text = ins + "\n\n" + text
	}
	w.mu.Unlock()
	return w.writePrompt(text)
}

func (w *worker) resetTurnLocked() {
	w.cur.Reset()
	w.lastMsg = ""
	w.afterTool = false
	w.output = false
	w.active = map[string]bool{}
}

// resultLocked is the turn's final agent message: the text after the last
// tool call, or the last message before it if nothing followed.
func (w *worker) resultLocked() string {
	if s := strings.TrimSpace(w.cur.String()); s != "" {
		return s
	}
	return w.lastMsg
}

// writePrompt sends session/prompt (sendMu held); the response, at the end of
// the turn, is handled on the reader goroutine in order with its updates.
func (w *worker) writePrompt(text string) error {
	w.mu.Lock()
	sid := w.sessionID
	w.mu.Unlock()
	_, err := w.request("session/prompt", map[string]any{"sessionId": sid, "prompt": textBlocks(text)}, w.turnDone)
	if err != nil {
		w.mu.Lock()
		w.busy = false
		w.mu.Unlock()
	}
	return err
}

// continueRun starts the next turn of a run with queued follow-ups.
func (w *worker) continueRun(text string) {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.mu.Lock()
	if w.interrupting {
		// Interrupted between turns: the queued follow-ups are dropped, but
		// messages sent after the interrupt still run.
		w.interrupting = false
		if len(w.queue) == 0 {
			w.busy = false
			w.mu.Unlock()
			w.em.Emit(adapter.Event{Kind: adapter.RunCancelled})
			return
		}
		text = strings.Join(w.queue, "\n\n")
		w.queue = nil
	}
	w.mu.Unlock()
	if err := w.writePrompt(text); err != nil {
		w.em.Emit(adapter.Event{Kind: adapter.RunFailed, Text: "starting queued follow-up: " + err.Error()})
	}
}

func textBlocks(text string) []map[string]any {
	return []map[string]any{{"type": "text", "text": text}}
}

// Interrupt cancels the active turn and drops queued follow-ups.
func (w *worker) Interrupt(context.Context) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.mu.Lock()
	if !w.busy {
		w.mu.Unlock()
		return nil
	}
	w.interrupting = true
	w.queue = nil
	sid := w.sessionID
	perms := w.perms
	w.perms = map[string]*permReq{}
	w.mu.Unlock()
	// The controller learns first that the requests are gone; then the agent
	// gets session/cancel and, as the protocol requires, the cancelled
	// outcome for every pending permission request.
	for id, pr := range perms {
		if pr.timer != nil {
			pr.timer.Stop()
		}
		w.em.Emit(adapter.Event{Kind: adapter.PermissionCancelled, NativeID: nativeID(json.RawMessage(id))})
	}
	err := w.notify("session/cancel", map[string]any{"sessionId": sid})
	for id := range perms {
		_ = w.replyCancelled(json.RawMessage(id))
	}
	return err
}

func (w *worker) replyCancelled(id json.RawMessage) error {
	return w.reply(id, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}})
}

func (w *worker) Probe(context.Context) error { return adapter.ErrUnsupported }

// callError keeps the JSON-RPC error of a failed call.
type callError struct {
	method string
	rpc    *rpcError
	err    error
}

func (e *callError) Error() string {
	if e.rpc != nil {
		return e.method + ": " + e.rpc.Error()
	}
	return e.method + ": " + e.err.Error()
}

func (e *callError) Unwrap() error { return e.err }

// request sends a request whose response is passed to onResponse on the
// reader goroutine; it returns the request id.
func (w *worker) request(method string, params any, onResponse func(rpcMessage)) (string, error) {
	w.mu.Lock()
	w.nextID++
	id := fmt.Sprintf(`"am%d"`, w.nextID)
	w.pending[id] = onResponse
	w.mu.Unlock()
	if err := w.proc.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": method, "params": params}); err != nil {
		w.forget(id)
		return id, &callError{method: method, err: err}
	}
	return id, nil
}

func (w *worker) forget(id string) {
	w.mu.Lock()
	delete(w.pending, id)
	w.mu.Unlock()
}

// call sends a request and waits for its response.
func (w *worker) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	ch := make(chan rpcMessage, 1)
	id, err := w.request(method, params, func(m rpcMessage) { ch <- m })
	if err != nil {
		return nil, err
	}
	defer w.forget(id) // a response that never came must not stay registered
	t := time.NewTimer(callTimeout)
	defer t.Stop()
	select {
	case m := <-ch:
		if m.Error != nil {
			return nil, &callError{method: method, rpc: m.Error}
		}
		return m.Result, nil
	case <-w.proc.Exited():
		return nil, &callError{method: method, err: fmt.Errorf("%s exited", w.prof.Name)}
	case <-ctx.Done():
		return nil, &callError{method: method, err: ctx.Err()}
	case <-t.C:
		return nil, &callError{method: method, err: fmt.Errorf("timeout")}
	}
}

func (w *worker) notify(method string, params any) error {
	return w.proc.WriteJSON(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (w *worker) reply(id json.RawMessage, result any) error {
	return w.proc.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (w *worker) replyError(id json.RawMessage, code int, msg string) error {
	return w.proc.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

func (w *worker) read() {
	_ = link.ScanJSONL(w.proc.Stdout, link.MaxLine, func(line []byte) {
		var m rpcMessage
		if json.Unmarshal(line, &m) != nil {
			return
		}
		switch {
		case m.Method != "" && len(m.ID) > 0:
			w.agentRequest(m)
		case m.Method != "":
			w.notification(m)
		case len(m.ID) > 0:
			w.mu.Lock()
			fn := w.pending[string(m.ID)]
			delete(w.pending, string(m.ID))
			w.mu.Unlock()
			if fn != nil {
				fn(m)
			}
		}
	}, nil)
	w.mu.Lock()
	for _, pr := range w.perms {
		if pr.timer != nil {
			pr.timer.Stop()
		}
	}
	w.mu.Unlock()
	w.proc.Wait()
	w.em.Close()
}

// progress reports liveness, at most once per progressEvery for streaming updates.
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

type toolCall struct {
	ToolCallID string          `json:"toolCallId"`
	Title      string          `json:"title"`
	Kind       string          `json:"kind"`
	Status     string          `json:"status"`
	RawInput   json.RawMessage `json:"rawInput"`
}

func (w *worker) notification(m rpcMessage) {
	if m.Method != "session/update" {
		w.progress(false)
		return
	}
	var p struct {
		SessionID string `json:"sessionId"`
		Update    struct {
			SessionUpdate string `json:"sessionUpdate"`
			Content       struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			toolCall
		} `json:"update"`
	}
	if json.Unmarshal(m.Params, &p) != nil {
		return
	}
	w.mu.Lock()
	if p.SessionID != w.sessionID {
		w.mu.Unlock()
		return
	}
	u := p.Update
	var ev *adapter.Event
	switch u.SessionUpdate {
	case "agent_message_chunk":
		if u.Content.Type == "text" && w.busy {
			if w.afterTool && strings.TrimSpace(u.Content.Text) != "" {
				// A new message after tool calls: keep only the latest one.
				if s := strings.TrimSpace(w.cur.String()); s != "" {
					w.lastMsg = s
				}
				w.cur.Reset()
				w.afterTool = false
			}
			w.cur.WriteString(u.Content.Text)
			if strings.TrimSpace(u.Content.Text) != "" {
				w.output = true
			}
		}
	case "tool_call", "tool_call_update":
		if w.busy {
			w.output = true
			w.afterTool = true
		}
		terminal := u.Status == "completed" || u.Status == "failed"
		switch {
		case !terminal && u.ToolCallID != "" && !w.active[u.ToolCallID] && w.busy:
			w.active[u.ToolCallID] = true
			ev = &adapter.Event{Kind: adapter.ToolStart}
		case terminal && w.active[u.ToolCallID]:
			delete(w.active, u.ToolCallID)
			ev = &adapter.Event{Kind: adapter.ToolEnd}
		}
	}
	w.mu.Unlock()
	if ev != nil {
		w.progress(true)
		w.em.Emit(*ev)
		return
	}
	w.progress(u.SessionUpdate == "tool_call")
}

// turnDone handles the session/prompt response that ends a turn.
func (w *worker) turnDone(m rpcMessage) {
	var r struct {
		StopReason string `json:"stopReason"`
		Usage      *usage `json:"usage"`
	}
	if m.Error == nil {
		_ = json.Unmarshal(m.Result, &r)
	}
	if r.Usage != nil {
		w.recordUsage(*r.Usage)
	}
	w.mu.Lock()
	interrupted := w.interrupting
	w.interrupting = false
	text := w.resultLocked()
	output := w.output
	queued := w.queue
	w.queue = nil
	w.resetTurnLocked()
	stale := w.perms // the turn is over: the agent no longer waits for these
	w.perms = map[string]*permReq{}

	kind, msg := adapter.RunCompleted, text
	switch {
	case m.Error != nil:
		kind, msg = adapter.RunFailed, (&callError{method: "session/prompt", rpc: m.Error}).Error()
	case interrupted || r.StopReason == "cancelled":
		kind = adapter.RunCancelled
	case r.StopReason == "end_turn" && w.prof.SilentFailures && !output:
		kind, msg = adapter.RunFailed, w.prof.Name+
			" ended the turn without any output; its model provider most likely failed (the error is not reported over ACP; see the agent's own logs)"
	case r.StopReason == "end_turn" && w.prof.FailureText != nil && w.prof.FailureText(text):
		kind = adapter.RunFailed
	case r.StopReason != "end_turn": // max_tokens, max_turn_requests, refusal
		kind, msg = adapter.RunFailed, "turn stopped: "+firstNonEmpty(r.StopReason, "unknown stop reason")
		if text != "" {
			msg += "\n" + text
		}
	}
	if len(queued) > 0 && kind != adapter.RunFailed {
		// Follow-ups continue the same run (after an interrupt they replace
		// the cancelled turn): no completion yet.
		w.mu.Unlock()
		w.closePerms(stale)
		go w.continueRun(strings.Join(queued, "\n\n"))
		return
	}
	w.busy = false
	w.mu.Unlock()
	w.closePerms(stale)
	if len(queued) > 0 {
		msg += fmt.Sprintf("\n(%d queued message(s) were not delivered)", len(queued))
	}
	w.em.Emit(adapter.Event{Kind: kind, Text: msg})
}

// closePerms withdraws permission requests the agent can no longer use.
func (w *worker) closePerms(perms map[string]*permReq) {
	for id, pr := range perms {
		if pr.timer != nil {
			pr.timer.Stop()
		}
		w.em.Emit(adapter.Event{Kind: adapter.PermissionCancelled, NativeID: nativeID(json.RawMessage(id))})
		_ = w.replyCancelled(json.RawMessage(id))
	}
}

func (w *worker) recordUsage(u usage) {
	if !w.prof.UsageCumulative {
		return // per-turn semantics are not verified against a real agent
	}
	total := u.Total
	if total == 0 {
		total = u.Input + u.Output + u.Thought
	}
	w.mu.Lock()
	model := w.model
	w.mu.Unlock()
	w.usage.Set(model, protocol.Tokens{Input: max(u.Input-u.CachedRead, 0), Output: u.Output, CacheRead: u.CachedRead,
		CacheWrite: u.CachedWrite, Reasoning: u.Thought, Total: total})
	w.em.Emit(adapter.Event{Kind: adapter.UsageUpdated, Usage: w.usage.Snapshot()})
}

// agentRequest answers every request from the agent so it never hangs on us.
func (w *worker) agentRequest(m rpcMessage) {
	switch m.Method {
	case "session/request_permission":
		w.permission(m)
	default:
		// fs/* and terminal/* are not advertised in clientCapabilities.
		_ = w.replyError(m.ID, codeMethodNotFound, "agentmgr does not handle "+m.Method)
	}
}

type permOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

func (w *worker) permission(m rpcMessage) {
	var p struct {
		SessionID string       `json:"sessionId"`
		ToolCall  toolCall     `json:"toolCall"`
		Options   []permOption `json:"options"`
	}
	_ = json.Unmarshal(m.Params, &p)
	key := string(m.ID)
	id := nativeID(m.ID)
	action := firstNonEmpty(p.ToolCall.Title, p.ToolCall.ToolCallID, "tool call")
	if p.ToolCall.Kind != "" {
		action = p.ToolCall.Kind + ": " + action
	}
	input := p.ToolCall.RawInput
	if len(input) == 0 {
		input = m.Params
	}
	names := make([]string, 0, len(p.Options))
	for _, o := range p.Options {
		names = append(names, o.Name)
	}
	pr := &permReq{}
	w.mu.Lock()
	if w.interrupting || !w.busy || p.SessionID != w.sessionID {
		// After an interrupt (or outside a turn) nothing may be approved.
		w.mu.Unlock()
		_ = w.replyCancelled(m.ID)
		return
	}
	w.perms[key] = pr
	if t := w.prof.PermissionTimeout; t > 0 {
		pr.timer = time.AfterFunc(t, func() {
			if w.takePerm(key) {
				// The agent has denied on its own by now.
				w.em.Emit(adapter.Event{Kind: adapter.PermissionCancelled, NativeID: id})
				_ = w.replyCancelled(m.ID)
			}
		})
	}
	w.mu.Unlock()
	w.em.Emit(adapter.Event{Kind: adapter.Permission, NativeID: id, Action: action, Input: input, Options: names,
		Respond: func(r adapter.Reply) error {
			if !w.takePerm(key) {
				return protocol.Errorf(protocol.ErrQuestionClosed, "the agent no longer waits for this permission")
			}
			outcome, err := decide(r, p.Options)
			if werr := w.reply(m.ID, map[string]any{"outcome": outcome}); werr != nil {
				return werr
			}
			return err
		}})
}

func (w *worker) takePerm(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	pr, ok := w.perms[key]
	if ok {
		if pr.timer != nil {
			pr.timer.Stop()
		}
		delete(w.perms, key)
	}
	return ok
}

// decide maps the controller's reply to an ACP outcome. It selects only a
// one-time option of the exact kind; anything else is the cancelled outcome,
// which agents must not treat as approval. "Always" options are never chosen.
func decide(r adapter.Reply, opts []permOption) (map[string]any, error) {
	cancelled := map[string]any{"outcome": "cancelled"}
	if r.Cancel {
		return cancelled, nil
	}
	want := "reject_once"
	if r.Allow {
		want = "allow_once"
	}
	for _, o := range opts {
		if o.Kind == want && o.OptionID != "" {
			return map[string]any{"outcome": "selected", "optionId": o.OptionID}, nil
		}
	}
	if r.Allow {
		return cancelled, protocol.Errorf(protocol.ErrInvalidArgument, "the agent offered no one-time allow option; the request was cancelled instead")
	}
	return cancelled, nil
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
