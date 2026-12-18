// Package manager implements the controller-facing service: idempotent
// commands, the persisted state model, application of supervisor
// observations, and the A2S event journal.
package manager

import (
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// HostLink is the manager's handle on one host supervisor.
type HostLink interface {
	Call(ctx context.Context, op string, body, out any) error
}

// hostStatus is implemented by host links that know their connection state.
type hostStatus interface {
	Status() protocol.HostView
}

// Service is the manager core.
type Service struct {
	st  *store.Store
	cfg config.Config
	log *slog.Logger

	hmu      sync.RWMutex
	hosts    map[string]HostLink
	reloader func() (protocol.HostsReload, error)

	mu     sync.Mutex
	notify chan struct{}
	// state is closed on any change that may alter the overview projection,
	// including changes that append no journal event.
	state          chan struct{}
	overviewTiming overviewTiming

	// sessionLocks serialize dispatch (send, interrupt, close) with
	// handoff transitions per session; see handoff.go.
	sessionLocks  sync.Map
	handoffTiming handoffTiming
	// dismissTimeout overrides dismissWait (tests).
	dismissTimeout time.Duration
	cfgPath        string // passed to local handoff launchers
	// sched holds the scheduled-attempt runners (replaced in tests).
	sched schedHooks
}

// SetConfigPath records the manager's config file for local launchers.
func (s *Service) SetConfigPath(p string) { s.cfgPath = p }

// New creates the service. Hosts are attached later with SetHosts.
func New(st *store.Store, cfg config.Config, log *slog.Logger) *Service {
	return &Service{st: st, cfg: cfg, log: log, hosts: map[string]HostLink{}, notify: make(chan struct{}), state: make(chan struct{}),
		overviewTiming: defaultOverviewTiming, handoffTiming: defaultHandoffTiming}
}

// SetHosts installs host links (called once at startup).
func (s *Service) SetHosts(h map[string]HostLink) {
	s.hmu.Lock()
	s.hosts = h
	s.hmu.Unlock()
	s.stateChanged()
}

// AddHost attaches one more host link; false if the name is taken.
func (s *Service) AddHost(name string, h HostLink) bool {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	if _, ok := s.hosts[name]; ok {
		return false
	}
	s.hosts[name] = h
	defer s.stateChanged()
	return true
}

// SetHostsReloader installs the function that re-reads the hosts configuration.
func (s *Service) SetHostsReloader(fn func() (protocol.HostsReload, error)) {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	s.reloader = fn
}

// ReloadHosts connects hosts added to the configuration since startup.
func (s *Service) ReloadHosts(context.Context) (protocol.HostsReload, error) {
	s.hmu.RLock()
	fn := s.reloader
	s.hmu.RUnlock()
	if fn == nil {
		return protocol.HostsReload{}, protocol.Errorf(protocol.ErrInternal, "hosts reload is not available")
	}
	return fn()
}

// Hosts lists the configured hosts with their link state, by name.
func (s *Service) Hosts(context.Context) (protocol.HostsView, error) {
	s.hmu.RLock()
	defer s.hmu.RUnlock()
	out := protocol.HostsView{Hosts: []protocol.HostView{}}
	for name, h := range s.hosts {
		v := protocol.HostView{Name: name}
		if st, ok := h.(hostStatus); ok {
			v = st.Status()
		}
		out.Hosts = append(out.Hosts, v)
	}
	sort.Slice(out.Hosts, func(i, j int) bool { return out.Hosts[i].Name < out.Hosts[j].Name })
	return out, nil
}

// Changed returns a channel closed on the next appended event.
func (s *Service) Changed() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notify
}

func (s *Service) signal() {
	s.mu.Lock()
	close(s.notify)
	s.notify = make(chan struct{})
	close(s.state)
	s.state = make(chan struct{})
	s.mu.Unlock()
}

// OverviewChanged returns a channel closed on the next change that may alter
// Overview: an appended event, a new turn, or a host link state change.
func (s *Service) OverviewChanged() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// stateChanged wakes overview watchers without waking journal readers.
func (s *Service) stateChanged() {
	s.mu.Lock()
	close(s.state)
	s.state = make(chan struct{})
	s.mu.Unlock()
}

// append writes an event inside tx; callers must call s.signal() after commit.
func appendEvent(tx *store.Tx, ses *store.Session, runID string, typ protocol.EventType, reason string, payload any, observed time.Time) error {
	var raw json.RawMessage
	if payload != nil {
		raw, _ = json.Marshal(payload)
	}
	e := protocol.Event{Type: typ, RunID: runID, Reason: reason, Payload: raw, ObservedAt: observed}
	if ses != nil {
		e.SessionID, e.Generation = ses.SessionID, ses.Generation
	}
	_, err := tx.AppendEvent(e)
	return err
}

// command runs an idempotent command: replays a stored outcome, rejects
// conflicting reuse, and otherwise executes fn and records its outcome.
func command[T any](ctx context.Context, s *Service, commandID, kind string, payload any, fn func() (T, error)) (T, error) {
	var zero T
	var prior *store.CommandRecord
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		var err error
		prior, err = tx.BeginCommand(commandID, kind, payload)
		return err
	})
	if err != nil {
		return zero, err
	}
	if prior != nil {
		if prior.Err != nil {
			return zero, prior.Err
		}
		if prior.Response == nil {
			return zero, protocol.Errorf(protocol.ErrBusy, "command %s is still in progress or its outcome is unknown; inspect state before retrying with a new command_id", commandID)
		}
		var out T
		if err := json.Unmarshal(prior.Response, &out); err != nil {
			return zero, err
		}
		return out, nil
	}
	out, err := fn()
	if ferr := s.st.FinishCommand(context.WithoutCancel(ctx), commandID, out, err); ferr != nil {
		s.log.Error("store command outcome", "command_id", commandID, "err", ferr)
	}
	return out, err
}

func (s *Service) host(name string) (HostLink, error) {
	s.hmu.RLock()
	h, ok := s.hosts[name]
	s.hmu.RUnlock()
	if !ok {
		return nil, protocol.Errorf(protocol.ErrHostUnknown, "unknown host %q", name)
	}
	return h, nil
}

// StartSession accepts a new worker session and asks the host to launch it.
func (s *Service) StartSession(ctx context.Context, req protocol.StartSessionRequest) (protocol.StartSessionResponse, error) {
	switch req.AgentType {
	case protocol.AgentOMP, protocol.AgentClaude, protocol.AgentCodex, protocol.AgentCline, protocol.AgentHermes, protocol.AgentOpenCode:
	default:
		return protocol.StartSessionResponse{}, protocol.Errorf(protocol.ErrInvalidArgument, "agent_type must be omp, claude, codex, cline, hermes or opencode")
	}
	if err := protocol.ValidateResume(req.AgentType, req.ResumeSessionID); err != nil {
		return protocol.StartSessionResponse{}, err
	}
	if !filepath.IsAbs(req.Cwd) {
		return protocol.StartSessionResponse{}, protocol.Errorf(protocol.ErrInvalidArgument, "cwd must be an absolute path")
	}
	if req.Prompt == "" {
		return protocol.StartSessionResponse{}, protocol.Errorf(protocol.ErrInvalidArgument, "prompt is required")
	}
	if err := validatePublicTitle(req.PublicTitle); err != nil {
		return protocol.StartSessionResponse{}, err
	}
	h, err := s.host(req.Host)
	if err != nil {
		return protocol.StartSessionResponse{}, err
	}
	if req.ResumeSessionID != "" {
		list, err := s.st.ListSessions(ctx, false)
		if err != nil {
			return protocol.StartSessionResponse{}, err
		}
		for _, o := range list {
			if o.AgentType == req.AgentType && o.NativeSessionID == req.ResumeSessionID && o.Control != protocol.ControlWorker {
				return protocol.StartSessionResponse{}, protocol.Errorf(protocol.ErrBusy,
					"native session is handed off from %s (%s); return control to that session instead", o.SessionID, o.Control)
			}
		}
	}
	return command(ctx, s, req.CommandID, "start_session", req, func() (protocol.StartSessionResponse, error) {
		resp := protocol.StartSessionResponse{SessionID: protocol.NewID("ses"), RunID: protocol.NewID("run"), CommandID: req.CommandID}
		ses := store.Session{SessionID: resp.SessionID, AgentType: req.AgentType, Host: req.Host, Cwd: filepath.Clean(req.Cwd),
			Health: protocol.HealthStarting, Run: protocol.RunRunning, Outcome: protocol.OutcomeUnknown,
			CurrentRunID: resp.RunID, LastContactAt: time.Now()}
		err := s.st.InTx(ctx, func(tx *store.Tx) error {
			if err := tx.InsertSession(ses); err != nil {
				return err
			}
			if err := tx.InsertRun(store.Run{RunID: resp.RunID, SessionID: resp.SessionID, State: protocol.RunRunning}, req.PublicTitle); err != nil {
				return err
			}
			return appendEvent(tx, &ses, resp.RunID, protocol.EvSessionStarting, "start_session", map[string]any{
				"agent_type": req.AgentType, "host": req.Host, "cwd": ses.Cwd}, time.Time{})
		})
		if err != nil {
			return protocol.StartSessionResponse{}, err
		}
		s.signal()
		op := link.OpStart
		if req.ResumeSessionID != "" {
			op = link.OpResumeWorker // old supervisors must reject, not ignore, resume
		}
		callErr := h.Call(ctx, op, link.StartWorker{SessionID: resp.SessionID, RunID: resp.RunID,
			AgentType: req.AgentType, Cwd: ses.Cwd, Prompt: req.Prompt, ResumeSessionID: req.ResumeSessionID}, nil)
		if callErr != nil {
			s.failStart(context.WithoutCancel(ctx), resp.SessionID, resp.RunID, callErr)
		}
		// The command was accepted; a launch failure is reported as session.start_failed.
		return resp, nil
	})
}

func (s *Service) failStart(ctx context.Context, sessionID, runID string, cause error) {
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		ses, err := tx.GetSession(sessionID)
		if err != nil {
			return err
		}
		ses.Health, ses.Run, ses.Closed = protocol.HealthExited, protocol.RunFailed, true
		if err := tx.SaveSession(ses); err != nil {
			return err
		}
		if err := tx.FinishRun(runID, protocol.RunFailed, "", cause.Error()); err != nil {
			return err
		}
		return appendEvent(tx, &ses, runID, protocol.EvSessionStartFailed, "host_rejected",
			protocol.FailurePayload{Stage: "dispatch", Detail: cause.Error(), DiagnosticID: protocol.NewID("diag")}, time.Time{})
	})
	if err != nil {
		s.log.Error("record start failure", "session", sessionID, "err", err)
		return
	}
	s.signal()
}

func (s *Service) openSession(ctx context.Context, id string) (store.Session, HostLink, error) {
	ses, err := s.st.GetSession(ctx, id)
	if err != nil {
		return ses, nil, err
	}
	if ses.Closed || ses.Closing {
		return ses, nil, protocol.Errorf(protocol.ErrSessionClosed, "session %s is closed", id)
	}
	if ses.Control != protocol.ControlWorker {
		return ses, nil, manualErr(ses.Control)
	}
	h, err := s.host(ses.Host)
	return ses, h, err
}

// SendMessage sends a follow-up message, starting a new run.
func (s *Service) SendMessage(ctx context.Context, req protocol.SendMessageRequest) (protocol.SendMessageResponse, error) {
	if req.Text == "" {
		return protocol.SendMessageResponse{}, protocol.Errorf(protocol.ErrInvalidArgument, "text is required")
	}
	if err := validatePublicTitle(req.PublicTitle); err != nil {
		return protocol.SendMessageResponse{}, err
	}
	if req.Delivery == "" {
		req.Delivery = protocol.DeliverQueue
	}
	// Held until the run is recorded, so a takeover sees it as running.
	unlock, err := s.lockSession(ctx, req.SessionID)
	if err != nil {
		return protocol.SendMessageResponse{}, err
	}
	defer unlock()
	ses, h, err := s.openSession(ctx, req.SessionID)
	if err != nil {
		return protocol.SendMessageResponse{}, err
	}
	return command(ctx, s, req.CommandID, "send_message", req, func() (protocol.SendMessageResponse, error) {
		runID := protocol.NewID("run")
		if err := h.Call(ctx, link.OpSend, link.SendInput{SessionID: ses.SessionID, RunID: runID, Text: req.Text, Delivery: req.Delivery}, nil); err != nil {
			return protocol.SendMessageResponse{}, err
		}
		err := s.st.InTx(ctx, func(tx *store.Tx) error {
			cur, err := tx.GetSession(ses.SessionID)
			if err != nil {
				return err
			}
			cur.CurrentRunID, cur.Run = runID, protocol.RunRunning
			if err := tx.SaveSession(cur); err != nil {
				return err
			}
			return tx.InsertRun(store.Run{RunID: runID, SessionID: ses.SessionID, State: protocol.RunRunning}, req.PublicTitle)
		})
		if err == nil {
			s.stateChanged() // a new turn and title, before the worker reports run.started
		}
		return protocol.SendMessageResponse{RunID: runID}, err
	})
}

// AnswerQuestion resolves an open question and forwards the answer to the original worker.
func (s *Service) AnswerQuestion(ctx context.Context, req protocol.AnswerQuestionRequest) (protocol.OK, error) {
	return command(ctx, s, req.CommandID, "answer_question", req, func() (protocol.OK, error) {
		return protocol.OK{OK: true}, s.resolveRequest(ctx, req.QuestionID, "question", "answered", nil, func(ses store.Session, h HostLink) error {
			return h.Call(ctx, link.OpAnswer, link.AnswerInput{SessionID: ses.SessionID, QuestionID: req.QuestionID, Answer: req.Answer}, nil)
		})
	})
}

// ResolvePermission allows or denies one exact permission request.
func (s *Service) ResolvePermission(ctx context.Context, req protocol.ResolvePermissionRequest) (protocol.OK, error) {
	resolution := "denied"
	if req.Allow {
		resolution = "allowed"
	}
	// A chosen option must be one the worker offered for this request. It is
	// checked inside the resolving transaction, so an invalid choice leaves
	// the request open for a corrected answer.
	check := func(r store.Request) (string, error) {
		var p protocol.PermissionPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return "", err
		}
		_, err := protocol.CheckPermissionOption(p.Options, req.Allow, req.Option)
		return req.Option, err
	}
	return command(ctx, s, req.CommandID, "resolve_permission", req, func() (protocol.OK, error) {
		return protocol.OK{OK: true}, s.resolveRequest(ctx, req.PermissionID, "permission", resolution, check, func(ses store.Session, h HostLink) error {
			return h.Call(ctx, link.OpPermission, link.PermissionInput{SessionID: ses.SessionID, PermissionID: req.PermissionID, Allow: req.Allow, Message: req.Message, Option: req.Option}, nil)
		})
	})
}

// resolveRequest wins the request atomically in the store first, so a
// concurrent close/withdrawal and this answer cannot both take effect; only
// then is the decision forwarded. check, if set, validates the decision
// against the stored request inside the same transaction and returns the
// chosen option to record; an error rolls the resolution back.
func (s *Service) resolveRequest(ctx context.Context, id, kind, resolution string, check func(store.Request) (string, error), forward func(store.Session, HostLink) error) error {
	var ses store.Session
	var req store.Request
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		var err error
		req, err = tx.ResolveRequest(id, kind, resolution)
		if err != nil {
			return err
		}
		var option string
		if check != nil {
			if option, err = check(req); err != nil {
				return err
			}
		}
		ses, err = tx.GetSession(req.SessionID)
		if err != nil {
			return err
		}
		if ses.Control != protocol.ControlWorker {
			return manualErr(ses.Control)
		}
		if ses.Run == protocol.RunWaitingInput || ses.Run == protocol.RunWaitingPermission {
			ses.Run = protocol.RunRunning
			if err := tx.SaveSession(ses); err != nil {
				return err
			}
		}
		typ := protocol.EvInputResolved
		if kind == "permission" {
			typ = protocol.EvPermissionResolved
		}
		return appendEvent(tx, &ses, req.RunID, typ, "controller", protocol.ResolvedPayload{ID: id, Resolution: resolution, By: "controller", Option: option}, time.Time{})
	})
	if err != nil {
		return err
	}
	s.signal()
	h, err := s.host(ses.Host)
	if err != nil {
		return err
	}
	if err := forward(ses, h); err != nil {
		// The decision is recorded but the worker did not take it; say so explicitly.
		return protocol.Errorf(protocol.CodeOf(err), "decision recorded but not delivered to the worker: %v", err)
	}
	return nil
}

// InterruptRun asks the worker to abort the given run.
func (s *Service) InterruptRun(ctx context.Context, req protocol.InterruptRunRequest) (protocol.OK, error) {
	run, err := s.st.GetRun(ctx, req.RunID)
	if err != nil {
		return protocol.OK{}, err
	}
	unlock, err := s.lockSession(ctx, run.SessionID)
	if err != nil {
		return protocol.OK{}, err
	}
	defer unlock()
	ses, h, err := s.openSession(ctx, run.SessionID)
	if err != nil {
		return protocol.OK{}, err
	}
	if ses.CurrentRunID != req.RunID {
		return protocol.OK{}, protocol.Errorf(protocol.ErrRunNotFound, "run %s is not the session's current run", req.RunID)
	}
	return command(ctx, s, req.CommandID, "interrupt_run", req, func() (protocol.OK, error) {
		return protocol.OK{OK: true}, h.Call(ctx, link.OpInterrupt, link.SessionRef{SessionID: ses.SessionID}, nil)
	})
}

// CloseSession asks the worker to exit; the session is closed on session.exited.
func (s *Service) CloseSession(ctx context.Context, req protocol.CloseSessionRequest) (protocol.OK, error) {
	return command(ctx, s, req.CommandID, "close_session", req, func() (protocol.OK, error) {
		unlock, err := s.lockSession(ctx, req.SessionID)
		if err != nil {
			return protocol.OK{}, err
		}
		defer unlock()
		ses, err := s.st.GetSession(ctx, req.SessionID)
		if err != nil {
			return protocol.OK{}, err
		}
		if ses.Closed {
			return protocol.OK{OK: true}, nil
		}
		switch ses.Control {
		case protocol.ControlWorker:
		case protocol.ControlParked:
			// Confirmed: neither a worker nor the CLI uses the session.
			return protocol.OK{OK: true}, s.markClosed(ctx, ses.SessionID, "closed_while_parked")
		case protocol.ControlUncertain:
			if _, herr := s.host(ses.Host); herr != nil {
				// The host left the configuration: nothing here can reach it.
				return protocol.OK{OK: true}, s.markClosed(ctx, ses.SessionID, "closed_host_unknown")
			}
			return protocol.OK{}, manualErr(ses.Control)
		default:
			return protocol.OK{}, manualErr(ses.Control)
		}
		h, err := s.host(ses.Host)
		if err != nil {
			return protocol.OK{}, err
		}
		if err := h.Call(ctx, link.OpClose, link.SessionRef{SessionID: ses.SessionID}, nil); err != nil {
			if protocol.CodeOf(err) != protocol.ErrSessionNotFound {
				return protocol.OK{}, err
			}
			// The host has no such worker (already gone): close it here.
			return protocol.OK{OK: true}, s.markClosed(ctx, ses.SessionID, "worker_absent")
		}
		return protocol.OK{OK: true}, s.st.InTx(ctx, func(tx *store.Tx) error {
			cur, err := tx.GetSession(ses.SessionID)
			if err != nil {
				return err
			}
			cur.Closing = true
			return tx.SaveSession(cur)
		})
	})
}

func (s *Service) markClosed(ctx context.Context, sessionID, reason string) error {
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		ses, err := tx.GetSession(sessionID)
		if err != nil || ses.Closed {
			return err
		}
		if err := s.closeSessionTx(tx, &ses, reason); err != nil {
			return err
		}
		return appendEvent(tx, &ses, "", protocol.EvSessionExited, reason, nil, time.Time{})
	})
	if err == nil {
		s.signal()
	}
	return err
}

func (s *Service) closeSessionTx(tx *store.Tx, ses *store.Session, reason string) error {
	reqs, err := tx.CloseSessionRequests(ses.SessionID, reason)
	if err != nil {
		return err
	}
	for _, r := range reqs {
		typ := protocol.EvInputResolved
		if r.Kind == "permission" {
			typ = protocol.EvPermissionResolved
		}
		if err := appendEvent(tx, ses, "", typ, reason, protocol.ResolvedPayload{ID: r.ID, Resolution: "closed", By: "manager"}, time.Time{}); err != nil {
			return err
		}
	}
	ses.Closed, ses.Closing = true, false
	if ses.Health != protocol.HealthCrashed {
		ses.Health = protocol.HealthExited
	}
	return tx.SaveSession(*ses)
}

// ---- reads ----

func (s *Service) view(ctx context.Context, ses store.Session) (protocol.SessionView, error) {
	v := protocol.SessionView{SessionID: ses.SessionID, NativeSessionID: ses.NativeSessionID, AgentType: ses.AgentType,
		Host: ses.Host, Cwd: ses.Cwd, Generation: ses.Generation, Health: ses.Health, Run: ses.Run, Outcome: ses.Outcome,
		CurrentRunID: ses.CurrentRunID, LastContactAt: ses.LastContactAt, Closed: ses.Closed,
		Control: ses.Control, ControlNote: ses.ControlNote, ControlDetail: ses.ControlDetail}
	reqs, err := s.st.OpenRequests(ctx, ses.SessionID)
	if err != nil {
		return v, err
	}
	if raw, err := s.st.Usage(ctx, ses.SessionID); err != nil {
		return v, err
	} else if len(raw) > 0 {
		var u protocol.Usage
		if json.Unmarshal(raw, &u) == nil {
			v.Usage = &u
		}
	}
	for _, r := range reqs {
		if r.Kind == "question" {
			var q protocol.QuestionPayload
			_ = json.Unmarshal(r.Payload, &q)
			v.OpenQuestions = append(v.OpenQuestions, q)
		} else {
			var p protocol.PermissionPayload
			_ = json.Unmarshal(r.Payload, &p)
			v.OpenPermissions = append(v.OpenPermissions, p)
		}
	}
	switch {
	case ses.Closed:
	case ses.Control == protocol.ControlParked:
		v.Actions = append(v.Actions, "close_session")
	case ses.Control != protocol.ControlWorker:
	default:
		v.Actions = append(v.Actions, "send_message", "close_session")
		if len(v.OpenQuestions) > 0 {
			v.Actions = append(v.Actions, "answer_question")
		}
		if len(v.OpenPermissions) > 0 {
			v.Actions = append(v.Actions, "resolve_permission")
		}
		if ses.Capabilities["interrupt"] == protocol.CapSupported && ses.CurrentRunID != "" {
			v.Actions = append(v.Actions, "interrupt_run")
		}
	}
	return v, nil
}

// ListSessions returns open sessions (and closed ones if all).
func (s *Service) ListSessions(ctx context.Context, all bool) ([]protocol.SessionView, error) {
	list, err := s.st.ListSessions(ctx, all)
	if err != nil {
		return nil, err
	}
	out := make([]protocol.SessionView, 0, len(list))
	for _, ses := range list {
		v, err := s.view(ctx, ses)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// GetSession returns one session view.
func (s *Service) GetSession(ctx context.Context, id string) (protocol.SessionView, error) {
	ses, err := s.st.GetSession(ctx, id)
	if err != nil {
		return protocol.SessionView{}, err
	}
	return s.view(ctx, ses)
}

// Quota asks every host (or only host) for its subscription quota. A host that
// cannot answer gets a report with the error.
func (s *Service) Quota(ctx context.Context, host string) (protocol.QuotaView, error) {
	s.hmu.RLock()
	links := map[string]HostLink{}
	for name, h := range s.hosts {
		if host == "" || name == host {
			links[name] = h
		}
	}
	s.hmu.RUnlock()
	names := make([]string, 0, len(links))
	for name := range links {
		names = append(names, name)
	}
	if len(names) == 0 {
		return protocol.QuotaView{}, protocol.Errorf(protocol.ErrHostUnknown, "unknown host %q", host)
	}
	sort.Strings(names)
	results := make([][]protocol.QuotaReport, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var reps []protocol.QuotaReport
			if err := links[name].Call(ctx, link.OpQuota, nil, &reps); err != nil {
				reps = []protocol.QuotaReport{{Error: "host did not answer: " + err.Error()}}
			}
			for j := range reps {
				reps[j].Host = name
			}
			results[i] = reps
		}()
	}
	wg.Wait()
	view := protocol.QuotaView{Reports: []protocol.QuotaReport{}}
	for _, r := range results {
		view.Reports = append(view.Reports, r...)
	}
	return view, nil
}

// GetResult returns the stored result of a run.
func (s *Service) GetResult(ctx context.Context, runID string) (protocol.ResultView, error) {
	r, err := s.st.GetRun(ctx, runID)
	if err != nil {
		return protocol.ResultView{}, err
	}
	return protocol.ResultView{RunID: r.RunID, SessionID: r.SessionID, State: r.State, Result: r.Result, Error: r.Error}, nil
}

// Events lists journal events after a sequence.
func (s *Service) Events(ctx context.Context, after int64, limit int) ([]protocol.Event, error) {
	return s.st.EventsAfter(ctx, after, limit)
}

// Snapshot returns the current state and cursors.
func (s *Service) Snapshot(ctx context.Context) (protocol.Snapshot, error) {
	sessions, err := s.ListSessions(ctx, false)
	if err != nil {
		return protocol.Snapshot{}, err
	}
	_, last, err := s.st.SequenceBounds(ctx)
	if err != nil {
		return protocol.Snapshot{}, err
	}
	acked, err := s.st.Acked(ctx)
	return protocol.Snapshot{Sessions: sessions, LastSequence: last, Acked: acked}, err
}

// Ack records receiver acknowledgement.
func (s *Service) Ack(ctx context.Context, seq int64) error { return s.st.Ack(ctx, seq) }

// RecordStartup notes that observation may have been interrupted while the manager was down.
func (s *Service) RecordStartup(ctx context.Context) error {
	last, err := s.st.LastEventTime(ctx)
	if err != nil || last.IsZero() {
		return err
	}
	err = s.st.InTx(ctx, func(tx *store.Tx) error {
		return appendEvent(tx, nil, "", protocol.EvManagerRecovered, "manager_restarted",
			map[string]any{"observation_gap_from": last, "observation_gap_to": time.Now().UTC(),
				"note": "the manager was not running in this interval; states are re-synchronized from supervisors"}, time.Time{})
	})
	if err == nil {
		s.signal()
	}
	return err
}
