package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// Manual takeover ("handoff") moves a native agent session between the
// agentmgr worker and the agent's official interactive CLI in a terminal on
// the worker's host, keeping the agentmgr session (card) ID.
//
// Ownership is persisted before every effect (see protocol.Control). While a
// session is not worker-controlled nothing is dispatched to it, and worker
// events of older generations are dropped. Every transition that depends on
// a process ending waits for the host supervisor to confirm it; when that is
// impossible the session becomes uncertain and stays blocked until
// reconciliation against the host confirms who owns it.

// Fixed control notes; they are shown on the public overview, so never free text.
const (
	noteCLIRunning     = "cli_running"
	noteCLIExited      = "cli_exited"
	noteHostLost       = "host_lost"
	noteManagerRestart = "manager_restarted"
	noteReleaseUnknown = "release_unconfirmed"
	noteReturnFailed   = "return_failed"
	noteReturnUnknown  = "return_unconfirmed"
	noteLaunchRejected = "launch_rejected"
	noteLaunchTimeout  = "launch_timeout"
	noteProcRunning    = "process_running"
	noteOtherLaunch    = "other_launch"
	noteOutdated       = "supervisor_outdated"
	noteUnexpected     = "unexpected_worker"
	noteHostUnknown    = "host_unreachable"
)

// Handoff timing; tests shorten it per Service.
type handoffTiming struct {
	releaseWait time.Duration // how long Take waits for the worker to exit
	returnWait  time.Duration // how long Return waits for the worker to be ready
	launchLimit time.Duration // launching without a CLI report becomes uncertain
	watch       time.Duration // reconciliation tick
}

var defaultHandoffTiming = handoffTiming{releaseWait: 30 * time.Second, returnWait: 90 * time.Second,
	launchLimit: 3 * time.Minute, watch: 5 * time.Second}

// launchHost is implemented by host links that can start the handoff
// launcher on their host from a local terminal.
type launchHost interface {
	LaunchCommand(args []string) ([]string, error)
}

// sessionLock is the lock of one session: a one-slot channel, so that
// waiting for it can end with the caller's context.
func (s *Service) sessionLock(id string) chan struct{} {
	v, _ := s.sessionLocks.LoadOrStore(id, make(chan struct{}, 1))
	return v.(chan struct{})
}

// lockSession serializes dispatch and handoff transitions of one session.
func (s *Service) lockSession(ctx context.Context, id string) (func(), error) {
	l := s.sessionLock(id)
	select {
	case l <- struct{}{}:
		return func() { <-l }, nil
	case <-ctx.Done():
		return nil, protocol.Errorf(protocol.ErrBusy, "session is busy with a control transition: %v", ctx.Err())
	}
}

func manualErr(c protocol.Control) error {
	return protocol.Errorf(protocol.ErrBusy, "session is under manual control (%s); nothing can be sent to it until control is returned", c)
}

// transition persists fn's change to a session and journals control.changed
// when its control state changed. fn returns false to change nothing.
func (s *Service) transition(ctx context.Context, id string, fn func(*store.Session) bool) (store.Session, error) {
	var ses store.Session
	changed := false
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		var err error
		if ses, err = tx.GetSession(id); err != nil {
			return err
		}
		before := ses.Control
		if !fn(&ses) {
			return nil
		}
		if err := tx.SaveSession(ses); err != nil {
			return err
		}
		changed = true
		if ses.Control == before {
			return nil
		}
		return appendEvent(tx, &ses, "", protocol.EvControlChanged, string(before),
			protocol.ControlPayload{Control: ses.Control, Note: ses.ControlNote}, time.Time{})
	})
	if changed {
		s.signal()
	}
	return ses, err
}

func (s *Service) setControl(ctx context.Context, id string, c protocol.Control, note, detail string) (store.Session, error) {
	return s.transition(ctx, id, func(ses *store.Session) bool {
		if ses.Control == c && ses.ControlNote == note && ses.ControlDetail == detail {
			return false
		}
		ses.SetControl(c, note, detail)
		if c != protocol.ControlManual {
			ses.CLIPID = 0
		}
		return true
	})
}

func handoffTitle(ses store.Session) string {
	id := ses.SessionID
	return "agentmgr " + string(ses.AgentType) + " …" + id[max(0, len(id)-8):]
}

func (s *Service) response(ses store.Session) protocol.HandoffResponse {
	return protocol.HandoffResponse{SessionID: ses.SessionID, Control: ses.Control, Note: ses.ControlNote,
		Detail: ses.ControlDetail, Title: handoffTitle(ses)}
}

// launchArgv is the local command that runs the launcher on the session's host.
func (s *Service) launchArgv(h HostLink, ses store.Session) ([]string, error) {
	lh, ok := h.(launchHost)
	if !ok {
		return nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "host %s cannot open a terminal session", ses.Host)
	}
	return lh.LaunchCommand([]string{"handoff-run", "-session", ses.SessionID, "-launch", ses.LaunchID,
		"-native", ses.NativeSessionID, "-cwd", ses.Cwd, "-title", handoffTitle(ses)})
}

func (s *Service) handoffStatus(ctx context.Context, h HostLink, ses store.Session) (link.HandoffStatus, error) {
	var st link.HandoffStatus
	err := h.Call(ctx, link.OpHandoffStatus, link.HandoffQuery{SessionID: ses.SessionID, NativeID: ses.NativeSessionID}, &st)
	return st, err
}

// takeable reports why a worker-controlled session cannot be taken now.
func (s *Service) takeable(ctx context.Context, ses store.Session) error {
	switch {
	case ses.NativeSessionID == "":
		return protocol.Errorf(protocol.ErrBusy, "the worker has not reported its native session yet")
	case ses.Health != protocol.HealthResponsive:
		return protocol.Errorf(protocol.ErrBusy, "the worker is %s; take control when it is responsive", ses.Health)
	case ses.Run == protocol.RunRunning || ses.Run == protocol.RunStalled:
		return protocol.Errorf(protocol.ErrBusy, "a turn is running; take control when it ends (it is never interrupted)")
	case ses.Run == protocol.RunWaitingInput || ses.Run == protocol.RunWaitingPermission:
		return protocol.Errorf(protocol.ErrBusy, "a question or permission request is open; resolve it first")
	}
	reqs, err := s.st.OpenRequests(ctx, ses.SessionID)
	if err != nil {
		return err
	}
	if len(reqs) > 0 {
		return protocol.Errorf(protocol.ErrBusy, "a question or permission request is open; resolve it first")
	}
	// The host supervisor refuses too; this answers without asking it.
	bg, err := s.st.Background(ctx, ses.SessionID, ses.Generation)
	if err != nil {
		return err
	}
	if bg.Active() {
		return protocol.Errorf(protocol.ErrBusy, "background work may still be running; take control when it ends (it is never interrupted)")
	}
	return nil
}

// TakeControl moves a confirmed-idle session to the interactive CLI. It
// returns the command to run in a terminal when one should be opened; when
// the CLI already runs it returns no command, and the caller focuses the
// terminal titled Title instead of opening a second one.
func (s *Service) TakeControl(ctx context.Context, req protocol.HandoffRequest) (protocol.HandoffResponse, error) {
	unlock, err := s.lockSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	defer unlock()
	ses, err := s.st.GetSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	if ses.Closed || ses.Closing {
		return protocol.HandoffResponse{}, protocol.Errorf(protocol.ErrSessionClosed, "session is closed")
	}
	h, err := s.host(ses.Host)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	if ses.Control == protocol.ControlUncertain {
		if ses, err = s.reconcileLocked(ctx, ses); err != nil {
			return protocol.HandoffResponse{}, err
		}
	}
	switch ses.Control {
	case protocol.ControlWorker:
		if err := s.takeable(ctx, ses); err != nil {
			return protocol.HandoffResponse{}, err
		}
		if _, err := s.launchArgv(h, ses); err != nil {
			return protocol.HandoffResponse{}, err
		}
		st, err := s.handoffStatus(ctx, h, ses) // also proves the host supports handoff
		if err != nil {
			return protocol.HandoffResponse{}, err
		}
		if len(st.Procs) > 0 {
			return protocol.HandoffResponse{}, protocol.Errorf(protocol.ErrBusy, "other processes already use this native session on %s (pids %v)", ses.Host, st.Procs)
		}
		if !st.Worker || st.WorkerGen != ses.Generation {
			return protocol.HandoffResponse{}, protocol.Errorf(protocol.ErrBusy, "the worker's state on the host has not been confirmed yet; try again")
		}
		if ses, err = s.setControl(ctx, ses.SessionID, protocol.ControlReleasing, "", ""); err != nil {
			return protocol.HandoffResponse{}, err
		}
		if err := h.Call(ctx, link.OpRelease, link.SessionRef{SessionID: ses.SessionID}, nil); err != nil {
			switch protocol.CodeOf(err) {
			case protocol.ErrBusy, protocol.ErrCapabilityUnsupported, protocol.ErrSessionClosed, protocol.ErrInvalidArgument:
				// Refused before anything changed on the host: the worker keeps control.
				_, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlWorker, "", "")
				return protocol.HandoffResponse{}, err
			case protocol.ErrSessionNotFound:
				ses, err = s.reconcileLocked(ctx, ses)
				return s.response(ses), err
			}
			ses, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlUncertain, noteReleaseUnknown, err.Error())
			return s.response(ses), err
		}
		fallthrough
	case protocol.ControlReleasing:
		if ses, err = s.waitControl(ctx, ses.SessionID, protocol.ControlReleasing, s.handoffTiming.releaseWait); err != nil {
			return protocol.HandoffResponse{}, err
		}
		if ses.Control != protocol.ControlParked {
			return s.response(ses), nil
		}
		return s.launch(ctx, h, ses)
	case protocol.ControlParked:
		return s.launch(ctx, h, ses)
	case protocol.ControlLaunching:
		// The terminal may not have opened. Offering the same launch again is
		// safe: the host admits one launcher per launch ID.
		resp := s.response(ses)
		resp.Launch, err = s.launchArgv(h, ses)
		return resp, err
	case protocol.ControlManual:
		return s.response(ses), nil
	}
	return s.response(ses), protocol.Errorf(protocol.ErrBusy, "session is %s", ses.Control)
}

// launch authorizes one launcher on the host and returns its command.
func (s *Service) launch(ctx context.Context, h HostLink, ses store.Session) (protocol.HandoffResponse, error) {
	ses, err := s.transition(ctx, ses.SessionID, func(x *store.Session) bool {
		x.LaunchID = protocol.NewID("launch")
		x.SetControl(protocol.ControlLaunching, "", "")
		return true
	})
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	argv, err := s.launchArgv(h, ses)
	if err == nil {
		err = h.Call(ctx, link.OpHandoffExpect, link.HandoffExpect{SessionID: ses.SessionID, LaunchID: ses.LaunchID,
			AgentType: ses.AgentType, NativeID: ses.NativeSessionID, Cwd: ses.Cwd,
			TTLMillis: s.handoffTiming.launchLimit.Milliseconds()}, nil)
		if err != nil {
			// The authorization may have reached the host: withdraw it, or
			// leave the session uncertain until the host confirms it expired.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			rerr := h.Call(rctx, link.OpHandoffRevoke, link.HandoffRevoke{SessionID: ses.SessionID, LaunchID: ses.LaunchID}, nil)
			cancel()
			if rerr != nil {
				ses, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlUncertain, noteLaunchRejected, err.Error())
				return s.response(ses), err
			}
		}
	}
	if err != nil {
		ses, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlParked, noteLaunchRejected, err.Error())
		return s.response(ses), err
	}
	resp := s.response(ses)
	resp.Launch = argv
	return resp, nil
}

// ReturnControl resumes the native session in a worker under the same
// agentmgr session ID, after the host confirmed the CLI exited. No prompt
// is sent: the worker waits for the controller's next message.
func (s *Service) ReturnControl(ctx context.Context, req protocol.HandoffRequest) (protocol.HandoffResponse, error) {
	unlock, err := s.lockSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	defer unlock()
	ses, err := s.st.GetSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	if ses.Closed || ses.Closing {
		return protocol.HandoffResponse{}, protocol.Errorf(protocol.ErrSessionClosed, "session is closed")
	}
	h, err := s.host(ses.Host)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	if ses.Control == protocol.ControlUncertain {
		if ses, err = s.reconcileLocked(ctx, ses); err != nil {
			return protocol.HandoffResponse{}, err
		}
	}
	switch ses.Control {
	case protocol.ControlWorker:
		return s.response(ses), nil
	case protocol.ControlReturning:
		ses, err = s.waitControl(ctx, ses.SessionID, protocol.ControlReturning, s.handoffTiming.returnWait)
		return s.response(ses), err
	case protocol.ControlParked:
	default:
		return s.response(ses), protocol.Errorf(protocol.ErrBusy, "the interactive CLI has not been confirmed to have exited (%s); exit it first", ses.Control)
	}
	gen := max(time.Now().UnixNano(), ses.Generation+1)
	ses, err = s.transition(ctx, ses.SessionID, func(x *store.Session) bool {
		x.Generation, x.Health = gen, protocol.HealthStarting
		x.SetControl(protocol.ControlReturning, "", "")
		return true
	})
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	err = h.Call(ctx, link.OpResumeWorker, link.StartWorker{SessionID: ses.SessionID, AgentType: ses.AgentType, Cwd: ses.Cwd,
		ResumeSessionID: ses.NativeSessionID, Generation: gen}, nil)
	if err != nil {
		switch protocol.CodeOf(err) {
		case protocol.ErrBusy, protocol.ErrInvalidArgument, protocol.ErrCapabilityUnsupported:
			ses, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlParked, noteReturnFailed, err.Error())
		default:
			ses, _ = s.setControl(context.WithoutCancel(ctx), ses.SessionID, protocol.ControlUncertain, noteReturnUnknown, err.Error())
		}
		return s.response(ses), err
	}
	ses, err = s.waitControl(ctx, ses.SessionID, protocol.ControlReturning, s.handoffTiming.returnWait)
	if err == nil && ses.Control == protocol.ControlParked {
		err = protocol.Errorf(protocol.ErrInternal, "the worker could not resume the session: %s", ses.ControlDetail)
	}
	return s.response(ses), err
}

// CheckControl reconciles a session's control with its host now.
func (s *Service) CheckControl(ctx context.Context, req protocol.HandoffRequest) (protocol.HandoffResponse, error) {
	unlock, err := s.lockSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	defer unlock()
	ses, err := s.st.GetSession(ctx, req.SessionID)
	if err != nil {
		return protocol.HandoffResponse{}, err
	}
	if ses.Control == protocol.ControlWorker || ses.Closed {
		return s.response(ses), nil
	}
	ses, err = s.reconcileLocked(ctx, ses)
	return s.response(ses), err
}

// waitControl waits until the session leaves state from, or d passes.
func (s *Service) waitControl(ctx context.Context, id string, from protocol.Control, d time.Duration) (store.Session, error) {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	for {
		changed := s.OverviewChanged()
		ses, err := s.st.GetSession(ctx, id)
		if err != nil || ses.Control != from {
			return ses, err
		}
		select {
		case <-ctx.Done():
			return ses, ctx.Err()
		case <-deadline.C:
			return ses, nil
		case <-changed:
		case <-time.After(time.Second):
		}
	}
}

// reconcileLocked decides a session's control from facts on its host:
// the tracked launcher and CLI, an authorized launch, other processes
// naming the native session, and the worker. Anything it cannot confirm
// leaves the session uncertain. Host events are applied without the
// session lock, so a decision is stored only if the session did not change
// while the host was asked; otherwise it asks again. The session lock must
// be held.
func (s *Service) reconcileLocked(ctx context.Context, ses store.Session) (store.Session, error) {
	for attempt := 0; ; attempt++ {
		cur, err := s.st.GetSession(ctx, ses.SessionID)
		if err != nil || cur.Control == protocol.ControlWorker || cur.Closed {
			return cur, err
		}
		h, err := s.host(cur.Host)
		if err != nil {
			return s.setControl(ctx, cur.SessionID, protocol.ControlUncertain, noteHostUnknown, err.Error())
		}
		st, err := s.handoffStatus(ctx, h, cur)
		if err != nil {
			note := noteHostUnknown
			if protocol.CodeOf(err) == protocol.ErrInvalidArgument {
				note = noteOutdated
			}
			if cur.Control == protocol.ControlParked {
				return cur, err // nothing runs; stay parked
			}
			return s.setControl(ctx, cur.SessionID, protocol.ControlUncertain, note, err.Error())
		}
		stale := false
		out, err := s.transition(ctx, cur.SessionID, func(x *store.Session) bool {
			if x.Control != cur.Control || x.ControlNote != cur.ControlNote || x.LaunchID != cur.LaunchID ||
				x.CLIPID != cur.CLIPID || x.Generation != cur.Generation || !x.ControlSince.Equal(cur.ControlSince) {
				stale = true
				return false
			}
			if x.Control == protocol.ControlWorker || x.Closed {
				return false
			}
			return s.decideControl(x, st)
		})
		if err != nil || !stale || attempt >= 4 {
			return out, err
		}
	}
}

// decideControl applies a host's handoff status to a session that is not
// worker-controlled. It reports whether anything changed.
func (s *Service) decideControl(x *store.Session, st link.HandoffStatus) bool {
	before := *x
	switch {
	case st.LaunchID != "" && st.LaunchID == x.LaunchID && st.CLIPID > 0:
		x.SetControl(protocol.ControlManual, noteCLIRunning, "")
		x.CLIPID = st.CLIPID
	case st.LaunchID != "" && st.LaunchID == x.LaunchID:
		x.SetControl(protocol.ControlLaunching, "", "") // registered, CLI starting
	case st.LaunchID != "":
		x.SetControl(protocol.ControlUncertain, noteOtherLaunch, "the host tracks another launch ("+st.LaunchID+")")
	case st.Expected != "" && st.Expected == x.LaunchID:
		// Authorized and not yet used: a terminal may still start it. The
		// authorization expires on the host, after which this parks.
		if x.Control == protocol.ControlLaunching {
			return false
		}
		x.SetControl(protocol.ControlLaunching, "", "")
	case st.Expected != "":
		x.SetControl(protocol.ControlUncertain, noteOtherLaunch, "the host holds another launch authorization ("+st.Expected+")")
	case len(st.Procs) > 0:
		x.SetControl(protocol.ControlUncertain, noteProcRunning, fmt.Sprintf("processes still use this native session on %s: pids %v", x.Host, st.Procs))
	case st.Worker && st.WorkerGen == x.Generation && st.WorkerClosing:
		x.SetControl(protocol.ControlReleasing, "", "")
	case st.Worker && st.WorkerGen == x.Generation && st.WorkerReady && st.WorkerNative == x.NativeSessionID:
		x.SetControl(protocol.ControlWorker, "", "")
		x.Health, x.Run = protocol.HealthResponsive, protocol.RunIdle
	case st.Worker && st.WorkerGen == x.Generation && st.WorkerReady:
		x.SetControl(protocol.ControlUncertain, noteUnexpected, "the worker reported native session "+st.WorkerNative)
	case st.Worker && st.WorkerGen == x.Generation:
		// Resuming: its ready or failure event settles the return.
		if x.Control == protocol.ControlReturning {
			return false
		}
		x.SetControl(protocol.ControlReturning, "", "")
	case st.Worker:
		x.SetControl(protocol.ControlUncertain, noteUnexpected, "a worker of another generation runs for this session")
	default:
		if x.Control == protocol.ControlParked {
			return false
		}
		note := x.ControlNote
		switch x.Control {
		case protocol.ControlLaunching:
			note = noteLaunchTimeout
		case protocol.ControlReturning:
			note = noteReturnFailed
		}
		x.SetControl(protocol.ControlParked, note, "")
		x.Health = protocol.HealthExited
	}
	if x.Control != protocol.ControlManual {
		x.CLIPID = 0
	}
	return before.Control != x.Control || before.ControlNote != x.ControlNote || before.ControlDetail != x.ControlDetail ||
		before.CLIPID != x.CLIPID || before.Health != x.Health
}

// RunControlWatch reconciles sessions whose handoff did not progress in
// time, and manual and uncertain ones, until ctx ends.
func (s *Service) RunControlWatch(ctx context.Context) {
	t := time.NewTicker(s.handoffTiming.watch)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		list, err := s.st.ListSessions(ctx, false)
		if err != nil {
			continue
		}
		for _, ses := range list {
			age := time.Since(ses.ControlSince)
			due := false
			switch ses.Control {
			case protocol.ControlReleasing:
				due = age > s.handoffTiming.releaseWait
			case protocol.ControlLaunching:
				due = age > s.handoffTiming.launchLimit
			case protocol.ControlReturning:
				due = age > s.handoffTiming.returnWait
			case protocol.ControlUncertain, protocol.ControlManual:
				due = true // manual: confirms the CLI still runs (an exit report may be lost)
			}
			if due {
				s.reconcile(ctx, ses.SessionID)
			}
		}
	}
}

// reconcile runs reconcileLocked unless a transition holds the session.
func (s *Service) reconcile(ctx context.Context, id string) {
	l := s.sessionLock(id)
	select {
	case l <- struct{}{}:
	default:
		return // a transition holds the session
	}
	defer func() { <-l }()
	ses, err := s.st.GetSession(ctx, id)
	if err != nil || ses.Control == protocol.ControlWorker || ses.Closed {
		return
	}
	if _, err := s.reconcileLocked(ctx, ses); err != nil {
		s.log.Debug("reconcile control", "session", id, "err", err)
	}
}

// applyControlEvent folds a host event into a session that is not plainly
// worker-controlled. It returns handled=true when the event was consumed
// (journal=false: dropped without a journal entry).
func (s *Service) applyControlEvent(tx *store.Tx, ses *store.Session, ev link.HostEvent) (handled bool, err error) {
	switch ev.Type {
	case protocol.EvHandoffCLIStarted, protocol.EvHandoffCLIExited:
		var p protocol.HandoffCLIPayload
		_ = json.Unmarshal(ev.Payload, &p)
		if ses.Closed || p.LaunchID == "" || p.LaunchID != ses.LaunchID {
			s.log.Info("dropping event of another launch", "session", ses.SessionID, "type", ev.Type)
			return true, nil
		}
		before := ses.Control
		switch {
		case ev.Type == protocol.EvHandoffCLIStarted && before != protocol.ControlWorker && before != protocol.ControlReturning:
			ses.SetControl(protocol.ControlManual, noteCLIRunning, "")
			ses.CLIPID = p.PID
		case ev.Type == protocol.EvHandoffCLIExited && (before == protocol.ControlLaunching || before == protocol.ControlManual || before == protocol.ControlUncertain):
			detail := p.Detail
			if p.ExitCode != nil {
				detail = strings.TrimSpace(fmt.Sprintf("exit code %d. %s", *p.ExitCode, detail))
			}
			ses.SetControl(protocol.ControlParked, noteCLIExited, detail)
			ses.CLIPID = 0
		default:
			return true, nil
		}
		return true, s.saveControl(tx, ses, before, ev)
	}
	if ses.Control == protocol.ControlWorker {
		return false, nil
	}
	if ev.Type == protocol.EvUsageUpdated {
		return false, nil
	}
	before := ses.Control
	switch ses.Control {
	case protocol.ControlReleasing:
		if ev.Generation != ses.Generation || (ev.Type != protocol.EvSessionExited && ev.Type != protocol.EvAgentCrashed && ev.Type != protocol.EvSessionStartFailed) {
			return false, nil
		}
		// The worker's exit is confirmed: the session is free, not closed.
		if _, err := tx.CloseSessionRequests(ses.SessionID, "handoff"); err != nil {
			return true, err
		}
		ses.Health = protocol.HealthExited
		ses.SetControl(protocol.ControlParked, "", "")
		return true, s.saveControl(tx, ses, before, ev)
	case protocol.ControlReturning:
		if ev.Generation != ses.Generation {
			s.log.Info("dropping event of an older worker", "session", ses.SessionID, "type", ev.Type)
			return true, nil
		}
		switch ev.Type {
		case protocol.EvSessionReady:
			var p protocol.ReadyPayload
			_ = json.Unmarshal(ev.Payload, &p)
			if p.NativeSessionID != ses.NativeSessionID {
				ses.SetControl(protocol.ControlUncertain, noteUnexpected, "the worker reported native session "+p.NativeSessionID)
				return true, s.saveControl(tx, ses, before, ev)
			}
			ses.Run = protocol.RunIdle
			ses.SetControl(protocol.ControlWorker, "", "")
			if err := s.saveControl(tx, ses, before, ev); err != nil {
				return true, err
			}
			return false, nil // and journal session.ready as usual
		case protocol.EvSessionStartFailed, protocol.EvAgentCrashed, protocol.EvSessionExited:
			var p protocol.FailurePayload
			_ = json.Unmarshal(ev.Payload, &p)
			ses.Health = protocol.HealthExited
			ses.SetControl(protocol.ControlParked, noteReturnFailed, strings.TrimSpace(ev.Reason+": "+p.Detail))
			return true, s.saveControl(tx, ses, before, ev)
		}
		return false, nil
	}
	// parked, launching, manual, uncertain: no worker may speak for the session.
	s.log.Info("dropping worker event while under manual control", "session", ses.SessionID, "type", ev.Type, "control", ses.Control)
	return true, nil
}

// saveControl saves ses and journals the control change caused by ev.
func (s *Service) saveControl(tx *store.Tx, ses *store.Session, before protocol.Control, ev link.HostEvent) error {
	ses.LastContactAt = time.Now()
	if err := tx.SaveSession(*ses); err != nil {
		return err
	}
	if ses.Control == before {
		return nil
	}
	return appendEvent(tx, ses, "", protocol.EvControlChanged, string(before),
		protocol.ControlPayload{Control: ses.Control, Note: ses.ControlNote}, ev.ObservedAt)
}

// controlLost makes sessions of a lost host whose handoff depends on it uncertain.
func (s *Service) controlLost(ctx context.Context, host string) {
	list, err := s.st.ListSessions(ctx, false)
	if err != nil {
		return
	}
	for _, l := range list {
		switch l.Control {
		case protocol.ControlReleasing, protocol.ControlLaunching, protocol.ControlManual, protocol.ControlReturning:
		default:
			continue
		}
		if l.Host != host {
			continue
		}
		_, _ = s.transition(ctx, l.SessionID, func(x *store.Session) bool {
			if x.Control == protocol.ControlWorker || x.Control == protocol.ControlParked || x.Control == protocol.ControlUncertain {
				return false
			}
			x.SetControl(protocol.ControlUncertain, noteHostLost, "the link to host "+host+" was lost while "+string(x.Control))
			return true
		})
	}
}

// reconcileHost reconciles every handed-off session of host.
func (s *Service) reconcileHost(ctx context.Context, host string) {
	list, err := s.st.ListSessions(ctx, false)
	if err != nil {
		return
	}
	for _, l := range list {
		if l.Host == host && l.Control != protocol.ControlWorker {
			s.reconcile(ctx, l.SessionID)
		}
	}
}

// RecordHandoffStartup makes in-flight handoffs uncertain after a manager
// restart: what happened meanwhile is confirmed by reconciliation.
func (s *Service) RecordHandoffStartup(ctx context.Context) error {
	list, err := s.st.ListSessions(ctx, false)
	if err != nil {
		return err
	}
	for _, l := range list {
		switch l.Control {
		case protocol.ControlReleasing, protocol.ControlLaunching, protocol.ControlManual, protocol.ControlReturning:
			if _, err := s.setControl(ctx, l.SessionID, protocol.ControlUncertain, noteManagerRestart,
				"the manager restarted while "+string(l.Control)); err != nil {
				return err
			}
		}
	}
	return nil
}
