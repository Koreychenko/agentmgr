package manager

import (
	"context"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// Dismissing removes a session's card from the session overview (the local
// panel's ×). It never deletes anything: the session, its runs and events
// stay in the journal and list_sessions, and the agent's native transcript is
// untouched. Only a session whose worker is confirmed gone is hidden:
//
//   - An open, worker-controlled, idle session is closed first: the owning
//     supervisor stops the worker only if it is still idle (no turn, request
//     or background work, checked atomically with stopping it), and the card
//     stays until the worker's exit is confirmed.
//   - A closed session is hidden once its supervisor, asked now, confirms
//     that no worker and no other process uses its native session.
//
// A lost or unknown host, a session under manual control or in a handoff, a
// running turn, an open request or background work are refused. Stale or
// unknown state is never taken as proof of exit.

// dismissWait bounds how long dismissing waits for a worker's confirmed exit:
// the supervisor escalates to SIGTERM and SIGKILL within two close graces.
func (s *Service) dismissWait() time.Duration {
	if s.dismissTimeout > 0 {
		return s.dismissTimeout
	}
	return 2*s.cfg.Timeouts.CloseGrace.D() + 10*time.Second
}

func (s *Service) DismissSession(ctx context.Context, req protocol.DismissRequest) (protocol.DismissResponse, error) {
	resp := protocol.DismissResponse{SessionID: req.SessionID}
	unlock, err := s.lockSession(ctx, req.SessionID)
	if err != nil {
		return resp, err
	}
	defer unlock()
	ses, err := s.st.GetSession(ctx, req.SessionID)
	if err != nil {
		return resp, err
	}
	if done, err := s.st.Dismissed(ctx, ses.SessionID); err != nil || done {
		resp.Dismissed = done
		return resp, err
	}
	if ses.Control != protocol.ControlWorker {
		return resp, protocol.Errorf(protocol.ErrBusy, "the session is under manual control or in a handoff (%s); it is not dismissed", ses.Control)
	}
	h, err := s.reachable(ses)
	if err != nil {
		return resp, err
	}
	if !ses.Closed {
		if ses, err = s.closeIdleForDismiss(ctx, h, ses); err != nil {
			return resp, err
		}
	}
	// Ask the owning supervisor now; a closed record alone is not proof.
	st, err := s.handoffStatus(ctx, h, ses)
	if err != nil {
		return resp, protocol.Errorf(protocol.ErrHostUnreachable, "the host cannot confirm that the worker is gone (%v); the session stays listed", err)
	}
	if st.Worker {
		return resp, protocol.Errorf(protocol.ErrBusy, "a worker still runs for this session on %s; the session stays listed", ses.Host)
	}
	// A leftover or manually resumed process using the native session means
	// it is not over either.
	if len(st.Procs) > 0 {
		return resp, protocol.Errorf(protocol.ErrBusy, "processes still use this native session on %s (pids %v); the session stays listed", ses.Host, st.Procs)
	}
	err = s.st.InTx(ctx, func(tx *store.Tx) error {
		ok, err := tx.Dismiss(ses.SessionID)
		if err == nil && !ok {
			err = protocol.Errorf(protocol.ErrBusy, "the session changed while it was being dismissed; try again")
		}
		return err
	})
	if err != nil {
		return resp, err
	}
	s.signal()
	resp.Dismissed = true
	return resp, nil
}

// reachable returns the session's host link if the host is configured and
// connected now.
func (s *Service) reachable(ses store.Session) (HostLink, error) {
	h, err := s.host(ses.Host)
	if err != nil {
		return nil, protocol.Errorf(protocol.ErrHostUnreachable, "host %s is not configured, so the worker's exit cannot be confirmed; the session stays listed", ses.Host)
	}
	if st, ok := h.(hostStatus); (ok && !st.Status().Connected) || (!ses.Closed && ses.Health == protocol.HealthUnreachable) {
		return nil, protocol.Errorf(protocol.ErrHostUnreachable, "host %s is unreachable, so the worker's exit cannot be confirmed; the session stays listed", ses.Host)
	}
	return h, nil
}

// dismissable reports why an open session cannot be closed for dismissal.
func (s *Service) dismissable(ctx context.Context, ses store.Session) error {
	switch {
	case ses.Health != protocol.HealthResponsive:
		return protocol.Errorf(protocol.ErrBusy, "the worker is %s; dismiss it when it is responsive and idle", ses.Health)
	case ses.Run == protocol.RunRunning || ses.Run == protocol.RunStalled:
		return protocol.Errorf(protocol.ErrBusy, "a turn is running; it is never interrupted")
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
	bg, err := s.st.Background(ctx, ses.SessionID, ses.Generation)
	if err != nil {
		return err
	}
	if bg.Active() {
		return protocol.Errorf(protocol.ErrBusy, "background work may still be running; it is never interrupted")
	}
	return nil
}

// closeIdleForDismiss stops an idle worker and waits for its exit to be
// confirmed. The session lock must be held.
func (s *Service) closeIdleForDismiss(ctx context.Context, h HostLink, ses store.Session) (store.Session, error) {
	if !ses.Closing {
		if err := s.dismissable(ctx, ses); err != nil {
			return ses, err
		}
		// The supervisor re-checks idleness atomically with stopping.
		if err := h.Call(ctx, link.OpCloseIdle, link.SessionRef{SessionID: ses.SessionID}, nil); err != nil {
			if protocol.CodeOf(err) != protocol.ErrSessionNotFound {
				return ses, err
			}
			// The owning supervisor has no worker for it: already gone.
			if err := s.markClosed(ctx, ses.SessionID, "worker_absent"); err != nil {
				return ses, err
			}
		} else if err := s.st.InTx(ctx, func(tx *store.Tx) error {
			cur, err := tx.GetSession(ses.SessionID)
			if err != nil || cur.Closed {
				return err
			}
			cur.Closing = true
			return tx.SaveSession(cur)
		}); err != nil {
			return ses, err
		}
	}
	deadline := time.NewTimer(s.dismissWait())
	defer deadline.Stop()
	for {
		changed := s.OverviewChanged()
		cur, err := s.st.GetSession(ctx, ses.SessionID)
		if err != nil || cur.Closed {
			return cur, err
		}
		select {
		case <-ctx.Done():
			return cur, ctx.Err()
		case <-deadline.C:
			return cur, protocol.Errorf(protocol.ErrBusy, "the worker has not confirmed its exit yet; the session stays listed (try again)")
		case <-changed:
		case <-time.After(time.Second):
		}
	}
}
