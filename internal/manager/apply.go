package manager

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// ApplyHostEvent folds one supervisor observation into state and the journal.
// Replayed host events (seq already applied for this supervisor instance) and
// events from an older worker generation are ignored.
func (s *Service) ApplyHostEvent(ctx context.Context, host, instance string, ev link.HostEvent) error {
	appended, background := false, false
	err := s.st.InTx(ctx, func(tx *store.Tx) error {
		fresh, err := tx.AdvanceHostCursor(host, instance, ev.HostSeq)
		if err != nil || !fresh {
			return err
		}
		ses, err := tx.GetSession(ev.SessionID)
		if protocol.CodeOf(err) == protocol.ErrSessionNotFound {
			s.log.Warn("event for unknown session", "host", host, "session", ev.SessionID, "type", ev.Type)
			return nil
		}
		if err != nil {
			return err
		}
		if handled, err := s.applyControlEvent(tx, &ses, ev); handled || err != nil {
			appended = err == nil
			return err
		}
		if ses.Generation != 0 && ev.Generation != 0 && ev.Generation < ses.Generation {
			s.log.Info("dropping stale-generation event", "session", ses.SessionID, "type", ev.Type)
			return nil
		}
		if ev.Generation > ses.Generation {
			ses.Generation = ev.Generation
		}
		ses.LastContactAt = time.Now()
		payload := ev.Payload
		reason := ev.Reason

		if ev.Type == protocol.EvUsageUpdated {
			// Bookkeeping for list_sessions/get_session, not a journal event.
			if err := tx.SetUsage(ses.SessionID, ev.Payload); err != nil {
				return err
			}
			return tx.SaveSession(ses)
		}
		if ev.Type == protocol.EvBackgroundChanged {
			// Session state for the overview and handoff, not a journal event.
			var p protocol.BackgroundPayload
			if json.Unmarshal(ev.Payload, &p) != nil || p.State == "" {
				p = protocol.BackgroundPayload{State: protocol.BackgroundUnknown}
			}
			gen := ev.Generation
			if gen == 0 {
				gen = ses.Generation
			}
			if err := tx.SetBackground(ses.SessionID, gen, p); err != nil {
				return err
			}
			background = true
			return tx.SaveSession(ses)
		}
		switch ev.Type {
		case protocol.EvSessionReady:
			var p protocol.ReadyPayload
			_ = json.Unmarshal(ev.Payload, &p)
			ses.Health, ses.NativeSessionID, ses.Capabilities = protocol.HealthResponsive, p.NativeSessionID, p.Capabilities
		case protocol.EvSessionStartFailed:
			ses.Health, ses.Run = protocol.HealthExited, protocol.RunFailed
			if err := tx.FinishRun(ev.RunID, protocol.RunFailed, "", reason); err != nil {
				return err
			}
			if err := s.closeSessionTx(tx, &ses, "start_failed"); err != nil {
				return err
			}
		case protocol.EvRunStarted:
			ses.Run, ses.CurrentRunID = protocol.RunRunning, ev.RunID
			if err := tx.SetRunState(ev.RunID, protocol.RunRunning); err != nil {
				return err
			}
		case protocol.EvRunCompleted, protocol.EvRunFailed, protocol.EvRunCancelled:
			var p protocol.RunResultPayload
			_ = json.Unmarshal(ev.Payload, &p)
			state := map[protocol.EventType]protocol.RunState{protocol.EvRunCompleted: protocol.RunCompleted,
				protocol.EvRunFailed: protocol.RunFailed, protocol.EvRunCancelled: protocol.RunCancelled}[ev.Type]
			if err := tx.FinishRun(ev.RunID, state, p.Result, p.Error); err != nil {
				return err
			}
			if ev.RunID == ses.CurrentRunID {
				ses.Run = state
			}
			if limit := s.cfg.ResultInline; limit > 0 && len(p.Result) > limit {
				p.Result, p.ResultTruncated, p.ResultRef = p.Result[:limit], true, ev.RunID
				payload, _ = json.Marshal(p)
			}
		case protocol.EvRunStalled:
			ses.Run = protocol.RunStalled
		case protocol.EvInputRequired, protocol.EvPermissionRequired:
			kind, id := "question", ""
			if ev.Type == protocol.EvPermissionRequired {
				var p protocol.PermissionPayload
				_ = json.Unmarshal(ev.Payload, &p)
				kind, id, ses.Run = "permission", p.PermissionID, protocol.RunWaitingPermission
			} else {
				var p protocol.QuestionPayload
				_ = json.Unmarshal(ev.Payload, &p)
				id, ses.Run = p.QuestionID, protocol.RunWaitingInput
			}
			if err := tx.InsertRequest(store.Request{ID: id, Kind: kind, SessionID: ses.SessionID, RunID: ev.RunID, Payload: ev.Payload}); err != nil {
				return err
			}
		case protocol.EvInputResolved, protocol.EvPermissionResolved:
			// The worker withdrew or lost the request; close it unless the controller already resolved it.
			var p protocol.ResolvedPayload
			_ = json.Unmarshal(ev.Payload, &p)
			changed, err := tx.CloseRequest(p.ID, p.Resolution)
			if err != nil {
				return err
			}
			if !changed {
				return nil // already resolved by the controller; nothing new to report
			}
			if ses.Run == protocol.RunWaitingInput || ses.Run == protocol.RunWaitingPermission {
				ses.Run = protocol.RunRunning
			}
		case protocol.EvTaskCompleted:
			ses.Outcome = protocol.OutcomeCompleted
		case protocol.EvAgentUnresponsive:
			ses.Health = protocol.HealthUnresponsive
		case protocol.EvAgentRecovered:
			ses.Health = protocol.HealthResponsive
			if ses.Run == protocol.RunStalled {
				ses.Run = protocol.RunRunning
			}
		case protocol.EvAgentCrashed:
			ses.Health = protocol.HealthCrashed
			if err := s.closeSessionTx(tx, &ses, "agent_crashed"); err != nil {
				return err
			}
		case protocol.EvSessionExited:
			if err := s.closeSessionTx(tx, &ses, reason); err != nil {
				return err
			}
		}
		if err := tx.SaveSession(ses); err != nil {
			return err
		}
		_, err = tx.AppendEvent(protocol.Event{SessionID: ses.SessionID, RunID: ev.RunID, Generation: ses.Generation,
			Type: ev.Type, ObservedAt: ev.ObservedAt, Reason: reason, Payload: payload})
		appended = err == nil
		return err
	})
	if appended || (background && err == nil) {
		s.signal()
	}
	return err
}

// HostLost marks every open session of host as unreachable (once per outage).
func (s *Service) HostLost(ctx context.Context, host string, since time.Time) error {
	s.controlLost(ctx, host)
	return s.hostEvent(ctx, host, func(ses *store.Session) (protocol.EventType, string, any, bool) {
		if ses.Health == protocol.HealthUnreachable {
			return "", "", nil, false
		}
		ses.Health = protocol.HealthUnreachable
		return protocol.EvAgentUnreachable, "host_link_lost", map[string]any{
			"host": host, "last_contact_at": since, "note": "process state behind the link is unknown"}, true
	})
}

// HostRestored reconciles host sessions against a supervisor snapshot.
// sameInstance=false means the supervisor restarted and its workers are gone.
func (s *Service) HostRestored(ctx context.Context, host string, snap link.Snapshot, sameInstance bool) error {
	alive := map[string]link.WorkerSnapshot{}
	for _, w := range snap.Workers {
		alive[w.SessionID] = w
	}
	var crashed []string
	err := s.hostEvent(ctx, host, func(ses *store.Session) (protocol.EventType, string, any, bool) {
		w, ok := alive[ses.SessionID]
		if ses.Control != protocol.ControlWorker {
			return "", "", nil, false // reconciled below
		}
		switch {
		case ok && ses.Health == protocol.HealthUnreachable:
			ses.Health = protocol.HealthResponsive
			return protocol.EvAgentRecovered, "link_restored", map[string]any{"pid": w.PID, "run": w.Run, "run_id": w.RunID}, true
		case !ok && !sameInstance:
			crashed = append(crashed, ses.SessionID)
		}
		return "", "", nil, false
	})
	if err != nil {
		return err
	}
	for _, id := range crashed {
		err := s.st.InTx(ctx, func(tx *store.Tx) error {
			ses, err := tx.GetSession(id)
			if err != nil || ses.Closed {
				return err
			}
			ses.Health = protocol.HealthCrashed
			if err := s.closeSessionTx(tx, &ses, "supervisor_restarted"); err != nil {
				return err
			}
			return appendEvent(tx, &ses, ses.CurrentRunID, protocol.EvAgentCrashed, "supervisor_restarted",
				protocol.FailurePayload{Stage: "host", LastState: ses.Run, DiagnosticID: protocol.NewID("diag"),
					Detail: "the host supervisor restarted; its workers did not survive"}, time.Time{})
		})
		if err != nil {
			return err
		}
		s.signal()
	}
	s.reconcileHost(ctx, host)
	return nil
}

// hostEvent applies fn to each open session of host and appends the returned event.
func (s *Service) hostEvent(ctx context.Context, host string, fn func(*store.Session) (protocol.EventType, string, any, bool)) error {
	list, err := s.st.ListSessions(ctx, false)
	if err != nil {
		return err
	}
	for _, l := range list {
		if l.Host != host {
			continue
		}
		emitted := false
		err := s.st.InTx(ctx, func(tx *store.Tx) error {
			ses, err := tx.GetSession(l.SessionID)
			if err != nil {
				return err
			}
			typ, reason, payload, ok := fn(&ses)
			if !ok {
				return nil
			}
			if err := tx.SaveSession(ses); err != nil {
				return err
			}
			emitted = true
			return appendEvent(tx, &ses, ses.CurrentRunID, typ, reason, payload, time.Time{})
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		if emitted {
			s.signal()
		}
	}
	return nil
}
