// Package supervisor runs on each worker host. It owns worker processes,
// observes them independently of their own event loop (watchdog), numbers its
// observations into a replayable host journal and serves the link protocol to
// the manager and to worker-tools.
package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/quota"
)

// Supervisor manages the workers of one host.
type Supervisor struct {
	cfg      config.Config
	starters map[protocol.AgentType]adapter.Starter
	self     string // path of the agentmgr binary, for worker-tools
	log      *slog.Logger
	instance string

	mu      sync.Mutex
	workers map[string]*wstate
	// Handoff: authorized terminal launches and tracked interactive CLIs,
	// by agentmgr session id (see handoff.go).
	expect map[string]expectation
	manual map[string]*manualCLI
	// procs lists other processes using a native session (tests replace it).
	procs func(nativeID string) []int
	// interactive builds each agent's official interactive CLI command
	// continuing a native session; agents without one cannot be taken over.
	interactive map[protocol.AgentType]Interactive
	journal     []link.HostEvent
	seq         int64
	notify      chan struct{} // closed and replaced on every append
}

// New creates a supervisor. self is the agentmgr executable path.
func New(cfg config.Config, starters map[protocol.AgentType]adapter.Starter, self string, log *slog.Logger) *Supervisor {
	return &Supervisor{
		interactive: map[protocol.AgentType]Interactive{},
		cfg:         cfg, starters: starters, self: self, log: log,
		instance: uuid.NewString(),
		workers:  map[string]*wstate{},
		expect:   map[string]expectation{},
		manual:   map[string]*manualCLI{},
		procs:    scanProcs,
		notify:   make(chan struct{}),
	}
}

type pendingReq struct {
	kind     string // question | permission
	nativeID string
	options  []protocol.PermissionOption // native permission options offered
	respond  func(adapter.Reply) error
}

type wstate struct {
	agentType  protocol.AgentType
	nativeID   string // protected by Supervisor.mu; reserved before a resume starts
	sessionID  string
	generation int64
	w          adapter.Worker
	startedAt  time.Time

	mu           sync.Mutex
	ready        bool
	runID        string
	run          protocol.RunState
	closing      bool
	handoff      bool                   // closing to hand the session to the interactive CLI
	pending      map[string]*pendingReq // question_id/permission_id -> request
	lastProgress time.Time
	toolsActive  int
	unresponsive bool
	stalled      bool
	usage        *protocol.Usage // latest snapshot not yet sent, or nil
	usageSentAt  time.Time
	// background is the process's background work as its adapter last
	// reported it (none until then); it outlives turns, not the process.
	background protocol.BackgroundPayload
	// selfTurn: the agent runs a turn that began while no controller turn
	// was active; it ends with the agent's next turn result.
	selfTurn bool
	// turnDue: when the agent announced a turn of its own that has not
	// started yet (zero: none). It counts as that turn for followUpWait.
	turnDue time.Time
	bgSent  protocol.BackgroundPayload // last background.changed sent
	// bgMu orders background.changed events of the pump and the watchdog.
	bgMu sync.Mutex
}

// followUpWait bounds how long an announced turn of the agent's own counts
// as running before it starts, so a turn that never comes cannot wedge it.
const followUpWait = 10 * time.Second

// backgroundLocked is the worker's current background state: the adapter's
// report plus a turn the agent started by itself. ws.mu must be held.
func (ws *wstate) backgroundLocked() protocol.BackgroundPayload {
	due := !ws.turnDue.IsZero() && time.Since(ws.turnDue) < followUpWait
	p := protocol.BackgroundPayload{State: ws.background.State, Tasks: slices.Clone(ws.background.Tasks), Turn: ws.selfTurn || due}
	if p.State == "" {
		p.State = protocol.BackgroundNone
	}
	if p.Turn && p.State == protocol.BackgroundNone {
		p.State = protocol.BackgroundRunning
	}
	return p
}

// turnActive reports whether a run state is a controller turn in progress.
func turnActive(r protocol.RunState) bool {
	return r == protocol.RunRunning || r == protocol.RunStalled || r == protocol.RunWaitingInput || r == protocol.RunWaitingPermission
}

// usageEvery limits how often a worker's usage snapshot is sent to the manager.
const usageEvery = 5 * time.Second

// flushUsage sends the latest usage snapshot if there is one and force is set
// or the last one went out at least usageEvery ago.
func (s *Supervisor) flushUsage(ws *wstate, force bool) {
	ws.mu.Lock()
	u := ws.usage
	if u == nil || (!force && time.Since(ws.usageSentAt) < usageEvery) {
		ws.mu.Unlock()
		return
	}
	ws.usage, ws.usageSentAt = nil, time.Now()
	runID := ws.runID
	ws.mu.Unlock()
	s.emit(ws.sessionID, runID, ws.generation, protocol.EvUsageUpdated, "", u)
}

func (ws *wstate) waiting() bool {
	return len(ws.pending) > 0
}

// emit appends an observation to the host journal.
func (s *Supervisor) emit(sessionID, runID string, gen int64, typ protocol.EventType, reason string, payload any) {
	var raw json.RawMessage
	if payload != nil {
		raw, _ = json.Marshal(payload)
	}
	s.mu.Lock()
	s.seq++
	ev := link.HostEvent{HostSeq: s.seq, SessionID: sessionID, RunID: runID, Generation: gen, Type: typ,
		ObservedAt: time.Now().UTC(), Reason: reason, Payload: raw}
	s.journal = append(s.journal, ev)
	close(s.notify)
	s.notify = make(chan struct{})
	s.mu.Unlock()
	level := slog.LevelInfo
	if typ == protocol.EvUsageUpdated {
		level = slog.LevelDebug
	}
	s.log.Log(context.Background(), level, "event", "type", typ, "session", sessionID, "run", runID, "seq", ev.HostSeq, "reason", reason)
}

// eventsAfter returns journal entries after seq and a channel closed on the next append.
func (s *Supervisor) eventsAfter(seq int64) ([]link.HostEvent, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []link.HostEvent
	for _, ev := range s.journal {
		if ev.HostSeq > seq {
			out = append(out, ev)
		}
	}
	return out, s.notify
}

func (s *Supervisor) ack(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := 0
	for i < len(s.journal) && s.journal[i].HostSeq <= seq {
		i++
	}
	s.journal = append([]link.HostEvent(nil), s.journal[i:]...)
}

func (s *Supervisor) worker(sessionID string) (*wstate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.workers[sessionID]
	if ws == nil {
		return nil, protocol.Errorf(protocol.ErrSessionNotFound, "no worker for session %s on this host", sessionID)
	}
	return ws, nil
}

// Handle implements link.Handler for manager and worker-tools requests.
func (s *Supervisor) Handle(ctx context.Context, op string, body json.RawMessage) (any, error) {
	switch op {
	case link.OpStart, link.OpResumeWorker:
		var in link.StartWorker
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		if (op == link.OpResumeWorker) != (in.ResumeSessionID != "") {
			return nil, protocol.Errorf(protocol.ErrInvalidArgument, "inconsistent resume request")
		}
		return nil, s.start(in)
	case link.OpSend:
		var in link.SendInput
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.send(ctx, in)
	case link.OpAnswer:
		var in link.AnswerInput
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.resolve(in.SessionID, in.QuestionID, adapter.Reply{Text: in.Answer}, "")
	case link.OpPermission:
		var in link.PermissionInput
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.resolvePermission(in)
	case link.OpInterrupt:
		var in link.SessionRef
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		ws, err := s.worker(in.SessionID)
		if err != nil {
			return nil, err
		}
		if ws.w.Capabilities()["interrupt"] != protocol.CapSupported {
			return nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "interrupt not supported")
		}
		return nil, ws.w.Interrupt(ctx)
	case link.OpClose:
		var in link.SessionRef
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.close(in.SessionID)
	case link.OpRelease:
		var in link.SessionRef
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.release(in.SessionID)
	case link.OpCloseIdle:
		var in link.SessionRef
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.closeIdle(in.SessionID)
	case link.OpHandoffExpect:
		var in link.HandoffExpect
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.handoffExpect(in)
	case link.OpHandoffStatus:
		var in link.HandoffQuery
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return s.handoffStatus(in), nil
	case link.OpHandoffRevoke:
		var in link.HandoffRevoke
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.handoffRevoke(in)
	case link.OpHandoffRegister:
		var in link.HandoffRegister
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return s.handoffRegister(in)
	case link.OpHandoffUpdate:
		var in link.HandoffUpdate
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return nil, s.handoffUpdate(in)
	case link.OpSnapshot:
		return s.snapshot(), nil
	case link.OpPing:
		return nil, nil
	case link.OpQuota:
		return quota.Collect(ctx, s.cfg.OMPBinary, s.cfg.CodexBinary), nil
	case link.OpAck:
		var in link.Ack
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		s.ack(in.Seq)
		return nil, nil
	case link.OpWorkerRequest:
		var in link.WorkerRequest
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return s.workerRequest(ctx, in)
	}
	return nil, protocol.Errorf(protocol.ErrInvalidArgument, "unknown op %q", op)
}

func (s *Supervisor) snapshot() link.Snapshot {
	s.mu.Lock()
	snap := link.Snapshot{Instance: s.instance, LastSeq: s.seq}
	list := make([]*wstate, 0, len(s.workers))
	for _, ws := range s.workers {
		list = append(list, ws)
	}
	s.mu.Unlock()
	for _, ws := range list {
		ws.mu.Lock()
		pid := 0
		if ws.w != nil {
			pid = ws.w.PID()
		}
		snap.Workers = append(snap.Workers, link.WorkerSnapshot{SessionID: ws.sessionID, Generation: ws.generation,
			PID: pid, Alive: true, Run: ws.run, RunID: ws.runID})
		ws.mu.Unlock()
	}
	return snap
}

func (s *Supervisor) start(in link.StartWorker) error {
	if err := protocol.ValidateResume(in.AgentType, in.ResumeSessionID); err != nil {
		return err
	}
	starter := s.starters[in.AgentType]
	if starter == nil {
		return protocol.Errorf(protocol.ErrInvalidArgument, "unknown agent_type %q", in.AgentType)
	}
	if in.Prompt == "" && (s.interactive[in.AgentType] == nil || in.ResumeSessionID == "" || in.Generation == 0) {
		return protocol.Errorf(protocol.ErrInvalidArgument, "a prompt is required")
	}
	// Scan before taking the lock; the scan reads /proc.
	var procs []int
	if s.interactive[in.AgentType] != nil && in.ResumeSessionID != "" {
		procs = s.procs(in.ResumeSessionID)
	}
	s.mu.Lock()
	if _, ok := s.workers[in.SessionID]; ok {
		s.mu.Unlock()
		return nil // idempotent: already started
	}
	if in.ResumeSessionID != "" {
		for _, other := range s.workers {
			if other.agentType == in.AgentType && other.nativeID == in.ResumeSessionID {
				s.mu.Unlock()
				return protocol.Errorf(protocol.ErrBusy, "native session already managed by %s", other.sessionID)
			}
		}
		if err := s.handoffConflictLocked(in.ResumeSessionID, procs); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	gen, run := in.Generation, protocol.RunRunning
	if gen == 0 {
		gen = time.Now().UnixNano()
	}
	if in.Prompt == "" {
		run = protocol.RunIdle
	}
	ws := &wstate{agentType: in.AgentType, nativeID: in.ResumeSessionID,
		sessionID: in.SessionID, generation: gen, startedAt: time.Now(),
		runID: in.RunID, run: run, pending: map[string]*pendingReq{}, lastProgress: time.Now()}
	s.workers[in.SessionID] = ws
	s.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeouts.Startup.D())
		defer cancel()
		w, err := starter(ctx, adapter.StartSpec{SessionID: in.SessionID, Cwd: in.Cwd, Prompt: in.Prompt,
			ResumeSessionID:  in.ResumeSessionID,
			SupervisorSocket: s.cfg.SupervisorSocket, SelfBinary: s.self})
		if err != nil {
			s.mu.Lock()
			delete(s.workers, in.SessionID)
			s.mu.Unlock()
			s.emit(in.SessionID, in.RunID, ws.generation, protocol.EvSessionStartFailed, "start_error",
				protocol.FailurePayload{Stage: "start", Detail: err.Error()})
			return
		}
		ws.mu.Lock()
		ws.w = w
		ws.mu.Unlock()
		if in.Prompt != "" {
			s.emit(in.SessionID, in.RunID, ws.generation, protocol.EvRunStarted, "initial_prompt", nil)
		}
		go s.watch(ws)
		s.pump(ws)
	}()
	return nil
}

func (s *Supervisor) send(ctx context.Context, in link.SendInput) error {
	ws, err := s.worker(in.SessionID)
	if err != nil {
		return err
	}
	ws.mu.Lock()
	if ws.w == nil {
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "worker is still starting")
	}
	if ws.closing {
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrSessionClosed, "session is closing")
	}
	// A turn the agent started by itself (or announced) is busy too.
	busy := turnActive(ws.run) || ws.backgroundLocked().Turn
	if busy && in.Delivery == protocol.DeliverRejectIfBusy {
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "session has an active run")
	}
	w := ws.w
	// The run is marked before the message is written: the turn's init can
	// reach the pump before Send returns, and must not look like a turn the
	// agent started by itself.
	prevID, prevRun, prevStalled := ws.runID, ws.run, ws.stalled
	ws.runID, ws.run, ws.stalled, ws.lastProgress = in.RunID, protocol.RunRunning, false, time.Now()
	ws.mu.Unlock()
	if err := w.Send(ctx, in.Text, in.Delivery); err != nil {
		ws.mu.Lock()
		if ws.runID == in.RunID && ws.run == protocol.RunRunning {
			ws.runID, ws.run, ws.stalled = prevID, prevRun, prevStalled
		}
		ws.mu.Unlock()
		return err
	}
	s.emit(ws.sessionID, in.RunID, ws.generation, protocol.EvRunStarted, "message", nil)
	return nil
}

// resolvePermission forwards a permission decision; a chosen option must be
// one the worker offered for this request.
func (s *Supervisor) resolvePermission(in link.PermissionInput) error {
	return s.resolve(in.SessionID, in.PermissionID, adapter.Reply{Allow: in.Allow, Message: in.Message}, in.Option)
}

func (s *Supervisor) resolve(sessionID, id string, r adapter.Reply, option string) error {
	ws, err := s.worker(sessionID)
	if err != nil {
		return err
	}
	ws.mu.Lock()
	p := ws.pending[id]
	if p == nil {
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrQuestionClosed, "request %s is not open on the worker", id)
	}
	if p.kind == "permission" {
		opt, err := protocol.CheckPermissionOption(p.options, r.Allow, option)
		if err != nil {
			ws.mu.Unlock()
			return err
		}
		r.Option = opt
	}
	delete(ws.pending, id)
	if !ws.waiting() && (ws.run == protocol.RunWaitingInput || ws.run == protocol.RunWaitingPermission) {
		ws.run = protocol.RunRunning
	}
	ws.lastProgress = time.Now()
	ws.mu.Unlock()
	return p.respond(r)
}

func (s *Supervisor) close(sessionID string) error {
	ws, err := s.worker(sessionID)
	if err != nil {
		return err
	}
	ws.mu.Lock()
	if ws.closing {
		ws.mu.Unlock()
		return nil
	}
	ws.closing = true
	w := ws.w
	ws.mu.Unlock()
	if w == nil {
		return nil
	}
	s.stop(w)
	return nil
}

// release stops an idle worker so that its native session can be handed to
// the interactive CLI. It refuses, changing nothing, while a turn runs or a
// question or permission is open; it never interrupts.
func (s *Supervisor) release(sessionID string) error {
	return s.stopIdle(sessionID, true)
}

// closeIdle stops an idle worker to close its session (dismissing it from the
// panel). Like release it refuses, changing nothing, while the worker works.
func (s *Supervisor) closeIdle(sessionID string) error {
	return s.stopIdle(sessionID, false)
}

// stopIdle checks that the worker is idle and starts stopping it in one step
// under its lock, so that no turn, request or background work can begin in
// between; the exit is confirmed by session.exited.
func (s *Supervisor) stopIdle(sessionID string, handoff bool) error {
	ws, err := s.worker(sessionID)
	if err != nil {
		return err
	}
	ws.mu.Lock()
	switch {
	case handoff && s.interactive[ws.agentType] == nil:
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrCapabilityUnsupported, "manual takeover is not available for %s workers", ws.agentType)
	case ws.closing && ws.handoff == handoff:
		ws.mu.Unlock()
		return nil // already stopping for this reason
	case ws.closing:
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrSessionClosed, "session is closing")
	case ws.w == nil || !ws.ready:
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "worker is still starting")
	case ws.waiting():
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "a question or permission request is open")
	case turnActive(ws.run):
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "a turn is running; wait until it ends")
	case ws.backgroundLocked().State.Active():
		ws.mu.Unlock()
		return protocol.Errorf(protocol.ErrBusy, "background work may still be running; wait until it ends")
	}
	ws.closing, ws.handoff = true, handoff
	w := ws.w
	ws.mu.Unlock()
	s.stop(w)
	return nil
}

// stop closes the worker's input and escalates to signals after the grace period.
func (s *Supervisor) stop(w adapter.Worker) {
	_ = w.Close()
	grace := s.cfg.Timeouts.CloseGrace.D()
	go func() {
		t := time.NewTimer(grace)
		defer t.Stop()
		select {
		case <-exited(w):
			return
		case <-t.C:
		}
		w.Kill(syscall.SIGTERM)
		t.Reset(grace)
		select {
		case <-exited(w):
		case <-t.C:
			w.Kill(syscall.SIGKILL)
		}
	}()
}

// exited returns a channel closed when the worker process has exited.
func exited(w adapter.Worker) <-chan struct{} {
	ch := make(chan struct{})
	go func() { w.Exit(); close(ch) }()
	return ch
}

// addPending registers a worker request and emits the corresponding event.
func (s *Supervisor) addPending(ws *wstate, kind string, ev adapter.Event) string {
	prefix, state, typ := "q", protocol.RunWaitingInput, protocol.EvInputRequired
	if kind == "permission" {
		prefix, state, typ = "perm", protocol.RunWaitingPermission, protocol.EvPermissionRequired
	}
	id := protocol.NewID(prefix)
	ws.mu.Lock()
	pr := &pendingReq{kind: kind, nativeID: ev.NativeID, respond: ev.Respond}
	if kind == "permission" {
		pr.options = ev.PermissionOptions
	}
	ws.pending[id] = pr
	ws.run = state
	runID := ws.runID
	ws.mu.Unlock()
	var payload any = protocol.QuestionPayload{QuestionID: id, Text: ev.Text, Options: ev.Options}
	if kind == "permission" {
		payload = protocol.PermissionPayload{PermissionID: id, Action: ev.Action, Input: ev.Input, Options: ev.PermissionOptions}
	}
	s.emit(ws.sessionID, runID, ws.generation, typ, "worker_request", payload)
	return id
}

// cancelPending closes an open request that the worker withdrew.
func (s *Supervisor) cancelPending(ws *wstate, nativeID string) {
	ws.mu.Lock()
	var id string
	var p *pendingReq
	for k, v := range ws.pending {
		if v.nativeID == nativeID {
			id, p = k, v
			break
		}
	}
	if p == nil {
		ws.mu.Unlock()
		return
	}
	delete(ws.pending, id)
	if !ws.waiting() {
		ws.run = protocol.RunRunning
	}
	runID := ws.runID
	ws.mu.Unlock()
	typ := protocol.EvInputResolved
	if p.kind == "permission" {
		typ = protocol.EvPermissionResolved
	}
	s.emit(ws.sessionID, runID, ws.generation, typ, "worker_cancelled",
		protocol.ResolvedPayload{ID: id, Resolution: "cancelled", By: "worker"})
}

// pump consumes adapter events until the worker exits.
func (s *Supervisor) pump(ws *wstate) {
	for ev := range ws.w.Events() {
		ws.mu.Lock()
		ws.lastProgress = time.Now()
		if ws.unresponsive {
			ws.unresponsive = false
			ws.mu.Unlock()
			s.emit(ws.sessionID, ws.runID, ws.generation, protocol.EvAgentRecovered, "activity", nil)
			ws.mu.Lock()
		}
		runID := ws.runID
		ws.mu.Unlock()
		switch ev.Kind {
		case adapter.Ready:
			s.mu.Lock()
			ws.nativeID = ev.NativeSessionID
			s.mu.Unlock()
			ws.mu.Lock()
			ws.ready = true
			ws.mu.Unlock()
			s.emit(ws.sessionID, runID, ws.generation, protocol.EvSessionReady, "",
				protocol.ReadyPayload{NativeSessionID: ev.NativeSessionID, PID: ws.w.PID(), Capabilities: ws.w.Capabilities()})
		case adapter.Progress:
			s.clearStall(ws)
		case adapter.ToolStart:
			ws.mu.Lock()
			ws.toolsActive++
			ws.mu.Unlock()
			s.clearStall(ws)
		case adapter.ToolEnd:
			ws.mu.Lock()
			if ws.toolsActive > 0 {
				ws.toolsActive--
			}
			ws.mu.Unlock()
			s.clearStall(ws)
		case adapter.Question:
			s.addPending(ws, "question", ev)
		case adapter.Permission:
			s.addPending(ws, "permission", ev)
		case adapter.QuestionCancelled, adapter.PermissionCancelled:
			s.cancelPending(ws, ev.NativeID)
		case adapter.UsageUpdated:
			if ev.Usage != nil {
				ws.mu.Lock()
				ws.usage = ev.Usage
				ws.mu.Unlock()
				s.flushUsage(ws, false)
			}
		case adapter.Background:
			if ev.Background == nil {
				continue
			}
			ws.mu.Lock()
			ws.background = *ev.Background
			ws.mu.Unlock()
			s.syncBackground(ws)
		case adapter.TurnStarted:
			ws.mu.Lock()
			if !turnActive(ws.run) {
				ws.selfTurn = true
			}
			ws.turnDue = time.Time{}
			ws.mu.Unlock()
			s.syncBackground(ws)
		case adapter.TurnExpected:
			ws.mu.Lock()
			if !turnActive(ws.run) && !ws.selfTurn {
				ws.turnDue = time.Now()
			}
			ws.mu.Unlock()
			s.syncBackground(ws)
		case adapter.TaskCompleted:
			s.emit(ws.sessionID, runID, ws.generation, protocol.EvTaskCompleted, "worker_reported",
				protocol.TaskCompletedPayload{Summary: ev.Text})
		case adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled:
			typ, state := protocol.EvRunCompleted, protocol.RunCompleted
			payload := protocol.RunResultPayload{Result: ev.Text}
			if ev.Kind == adapter.RunFailed {
				typ, state = protocol.EvRunFailed, protocol.RunFailed
				payload = protocol.RunResultPayload{Error: ev.Text}
			} else if ev.Kind == adapter.RunCancelled {
				typ, state = protocol.EvRunCancelled, protocol.RunCancelled
			}
			s.flushUsage(ws, true)
			ws.mu.Lock()
			ws.run, ws.toolsActive, ws.stalled, ws.selfTurn, ws.turnDue = state, 0, false, false, time.Time{}
			ws.mu.Unlock()
			s.emit(ws.sessionID, runID, ws.generation, typ, "", payload)
			s.syncBackground(ws)
		}
	}
	s.exited(ws)
}

// syncBackground sends the worker's background state when it changed.
func (s *Supervisor) syncBackground(ws *wstate) {
	ws.bgMu.Lock()
	defer ws.bgMu.Unlock()
	ws.mu.Lock()
	p, sent := ws.backgroundLocked(), ws.bgSent
	if sent.State == "" {
		sent.State = protocol.BackgroundNone // a process starts with none
	}
	if p.State == sent.State && p.Turn == sent.Turn && slices.Equal(p.Tasks, sent.Tasks) {
		ws.mu.Unlock()
		return
	}
	ws.bgSent = p
	runID := ws.runID
	ws.mu.Unlock()
	s.emit(ws.sessionID, runID, ws.generation, protocol.EvBackgroundChanged, "", p)
}

func (s *Supervisor) clearStall(ws *wstate) {
	ws.mu.Lock()
	if !ws.stalled {
		ws.mu.Unlock()
		return
	}
	ws.stalled = false
	if ws.run == protocol.RunStalled {
		ws.run = protocol.RunRunning
	}
	runID := ws.runID
	ws.mu.Unlock()
	s.emit(ws.sessionID, runID, ws.generation, protocol.EvAgentRecovered, "progress_resumed", nil)
}

// exited records the end of a worker process.
func (s *Supervisor) exited(ws *wstate) {
	st := ws.w.Exit()
	s.flushUsage(ws, true)
	ws.mu.Lock()
	closing, handoff, run, runID := ws.closing, ws.handoff, ws.run, ws.runID
	pending := ws.pending
	ws.pending = map[string]*pendingReq{}
	ws.mu.Unlock()
	s.mu.Lock()
	delete(s.workers, ws.sessionID)
	s.mu.Unlock()

	for id, p := range pending {
		typ := protocol.EvInputResolved
		if p.kind == "permission" {
			typ = protocol.EvPermissionResolved
		}
		s.emit(ws.sessionID, runID, ws.generation, typ, "worker_exited", protocol.ResolvedPayload{ID: id, Resolution: "closed", By: "worker"})
	}
	active := run == protocol.RunRunning || run == protocol.RunWaitingInput || run == protocol.RunWaitingPermission || run == protocol.RunStalled
	fp := protocol.FailurePayload{Stage: "run", ExitCode: st.Code, Signal: st.Signal, LastState: run,
		DiagnosticID: protocol.NewID("diag"), Detail: tail(st.Stderr, 1024)}
	if !ws.ready {
		fp.Stage = "startup"
	}
	if closing {
		if active {
			s.emit(ws.sessionID, runID, ws.generation, protocol.EvRunCancelled, "session_closed", nil)
		}
		reason := "closed_by_controller"
		if handoff {
			reason = "released_for_handoff"
		}
		s.emit(ws.sessionID, "", ws.generation, protocol.EvSessionExited, reason, fp)
		return
	}
	if active {
		s.emit(ws.sessionID, runID, ws.generation, protocol.EvRunFailed, "process_exited",
			protocol.RunResultPayload{Error: exitText(st)})
	}
	s.emit(ws.sessionID, "", ws.generation, protocol.EvAgentCrashed, "unexpected_exit", fp)
}

// watch is the per-worker watchdog. It only reads timestamps and flags, so it
// never blocks on the adapter's event loop.
func (s *Supervisor) watch(ws *wstate) {
	t := s.cfg.Timeouts
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastProbe := time.Now()
	done := exited(ws.w)
	for {
		select {
		case <-done:
			return
		case <-tick.C:
		}
		s.flushUsage(ws, false)
		s.syncBackground(ws) // an announced turn that did not start expires
		now := time.Now()
		ws.mu.Lock()
		w, ready, run, runID := ws.w, ws.ready, ws.run, ws.runID
		waiting, tools, idle := ws.waiting(), ws.toolsActive, now.Sub(ws.lastProgress)
		stalled := ws.stalled
		ws.mu.Unlock()

		if !ready && now.Sub(ws.startedAt) > t.Startup.D() {
			s.emit(ws.sessionID, runID, ws.generation, protocol.EvSessionStartFailed, "startup_deadline",
				protocol.FailurePayload{Stage: "startup", Suspected: true, Detail: "no ready signal within " + t.Startup.D().String()})
			w.Kill(syscall.SIGKILL)
			return
		}
		if run == protocol.RunRunning && !waiting && !stalled {
			limit, reason := t.PhaseNoProgress.D(), "no_progress"
			if tools > 0 {
				limit, reason = t.ToolDeadline.D(), "tool_deadline"
			}
			if idle > limit {
				ws.mu.Lock()
				ws.stalled, ws.run = true, protocol.RunStalled
				ws.mu.Unlock()
				s.emit(ws.sessionID, runID, ws.generation, protocol.EvRunStalled, reason,
					protocol.FailurePayload{Stage: "run", Suspected: true, LastState: run,
						Detail: fmt.Sprintf("no progress for %s (tools active: %d)", idle.Round(time.Second), tools)})
			}
		}
		if ready && w.Capabilities()["probe"] == protocol.CapSupported && now.Sub(lastProbe) > t.ProbeInterval.D() {
			lastProbe = now
			go s.probe(ws, w, runID)
		}
	}
}

func (s *Supervisor) probe(ws *wstate, w adapter.Worker, runID string) {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeouts.ProbeDeadline.D())
	defer cancel()
	err := w.Probe(ctx)
	ws.mu.Lock()
	was := ws.unresponsive
	ws.unresponsive = err != nil
	ws.mu.Unlock()
	switch {
	case err != nil && !was:
		s.emit(ws.sessionID, runID, ws.generation, protocol.EvAgentUnresponsive, "probe_failed",
			protocol.FailurePayload{Suspected: true, Detail: err.Error()})
	case err == nil && was:
		s.emit(ws.sessionID, runID, ws.generation, protocol.EvAgentRecovered, "probe_ok", nil)
	}
}

// workerRequest serves blocking requests from worker-tools (Claude and resumed Codex).
func (s *Supervisor) workerRequest(ctx context.Context, in link.WorkerRequest) (any, error) {
	ws, err := s.worker(in.SessionID)
	if err != nil {
		return nil, err
	}
	switch in.Kind {
	case "task_complete":
		s.emit(ws.sessionID, ws.runID, ws.generation, protocol.EvTaskCompleted, "worker_reported",
			protocol.TaskCompletedPayload{Summary: in.Text})
		return link.WorkerReply{Text: "recorded"}, nil
	case "question", "permission":
	default:
		return nil, protocol.Errorf(protocol.ErrInvalidArgument, "unknown kind %q", in.Kind)
	}
	var opts []protocol.PermissionOption
	if in.Kind == "permission" {
		opts = numberOptions(in.PermissionOptions)
	}
	replyCh := make(chan adapter.Reply, 1)
	nativeID := protocol.NewID("wt")
	s.addPending(ws, in.Kind, adapter.Event{NativeID: nativeID, Text: in.Text, Options: in.Options,
		Action: in.Action, Input: in.Input, PermissionOptions: opts,
		Respond: func(r adapter.Reply) error { replyCh <- r; return nil }})
	select {
	case r := <-replyCh:
		if r.Cancel {
			return nil, protocol.Errorf(protocol.ErrQuestionClosed, "request closed without an answer")
		}
		out := link.WorkerReply{Text: r.Text, Allow: r.Allow, Message: r.Message}
		if r.Allow && r.Option != nil {
			out.UpdatedPermissions = json.RawMessage("[" + string(r.Option.Update) + "]")
		}
		return out, nil
	case <-ctx.Done():
		s.cancelPending(ws, nativeID)
		return nil, ctx.Err()
	}
}

// numberOptions keeps the native permission options whose update is a JSON
// object, unchanged, and gives them stable ids s1, s2, … in their order.
func numberOptions(in []protocol.PermissionOption) []protocol.PermissionOption {
	var out []protocol.PermissionOption
	for _, o := range in {
		var obj map[string]json.RawMessage
		if json.Unmarshal(o.Update, &obj) != nil || obj == nil {
			continue
		}
		out = append(out, protocol.PermissionOption{ID: fmt.Sprintf("s%d", len(out)+1), Update: o.Update})
	}
	return out
}

func exitText(st adapter.ExitStatus) string {
	switch {
	case st.Signal != "":
		return "worker process was killed by signal " + st.Signal
	case st.Code != nil:
		return fmt.Sprintf("worker process exited with code %d", *st.Code)
	}
	return "worker process exited"
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
