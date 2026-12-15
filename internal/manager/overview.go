package manager

import (
	"context"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func validatePublicTitle(title string) error {
	if title == "" {
		return nil
	}
	if utf8.RuneCountInString(title) > 80 || strings.TrimSpace(title) == "" ||
		strings.ContainsAny(title, `/\`) || strings.IndexFunc(title, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return protocol.Errorf(protocol.ErrInvalidArgument, "public_title must be a short label (1–80 printable characters, no path separators)")
	}
	return nil
}

// quietAfter is how long without a worker event makes a session quiet.
const quietAfter = 2 * time.Minute

// shownBackground decides what of a session's raw background report (that of
// its current worker generation) may be shown. Background work is reported
// only while the worker that reports it is observed: never for a closed
// session, one without a worker (handoff) or whose worker is starting or
// gone; with a lost host link, work last known to run becomes unknown.
func shownBackground(b protocol.Background, closed bool, control protocol.Control, health protocol.Health) protocol.Background {
	switch {
	case closed || control != protocol.ControlWorker:
		return ""
	case health == protocol.HealthUnreachable:
		if b.Active() {
			return protocol.BackgroundUnknown
		}
		return ""
	case health != protocol.HealthResponsive && health != protocol.HealthUnresponsive:
		return ""
	case b == protocol.BackgroundRunning || b == protocol.BackgroundUnknown:
		return b
	}
	return ""
}

// Overview never polls workers, consumes events or advances a delivery cursor.
// A quiet worker may still be busy or idle; age is not a health diagnosis, and
// quiet is not stale: only a lost host link makes a session's state stale.
func (s *Service) Overview(ctx context.Context) (protocol.Overview, error) {
	now := time.Now().UTC()
	list, err := s.st.OverviewSessions(ctx, now.Add(-24*time.Hour))
	if err != nil {
		return protocol.Overview{}, err
	}
	for i := range list {
		v := &list[i]
		// A removed or disconnected host may not have emitted HostLost yet.
		h, err := s.host(v.Host)
		if status, ok := h.(hostStatus); err != nil || (ok && !status.Status().Connected) {
			v.HostLost = true
		}
		if !v.Closed {
			if v.HostLost {
				v.Health = protocol.HealthUnreachable
			}
			v.Stale = v.Health == protocol.HealthUnreachable
			v.Quiet = !v.Stale && v.LastContactAt != nil && now.Sub(*v.LastContactAt) > quietAfter
		}
		if v.Background = shownBackground(v.Background, v.Closed, v.Control, v.Health); v.Background != protocol.BackgroundRunning {
			v.BackgroundTasks = 0
		}
		switch v.Health {
		case protocol.HealthUnreachable, protocol.HealthUnresponsive, protocol.HealthCrashed:
			v.Attention = append(v.Attention, string(v.Health))
		}
		switch v.Run {
		case protocol.RunFailed, protocol.RunStalled:
			v.Attention = append(v.Attention, string(v.Run))
		}
		if !v.Closed && v.Control == protocol.ControlUncertain {
			v.Attention = append(v.Attention, "control")
		}
	}
	return protocol.Overview{SnapshotAt: now, Sessions: list}, nil
}

// overviewTiming tunes WatchOverview; tests shorten it per Service.
type overviewTiming struct {
	// recheck re-evaluates time-based fields (quiet contact, host link
	// state) that can change without a notification.
	recheck time.Duration
	// heartbeat confirms an unchanged snapshot is still current.
	heartbeat time.Duration
	// coalesce bounds recomputation during bursts of noisy events.
	coalesce time.Duration
}

var defaultOverviewTiming = overviewTiming{recheck: 5 * time.Second, heartbeat: 15 * time.Second, coalesce: 100 * time.Millisecond}

// WatchOverview calls snapshot with the current overview, then again whenever
// it changes, and heartbeat when nothing changed for a heartbeat interval. The
// change channel is taken before each read, so no change can fall between a
// read and the wait. Snapshots that differ only in snapshot_at or a slightly
// newer last_contact_at are not repeated. It returns when ctx ends or a
// callback fails.
func (s *Service) WatchOverview(ctx context.Context, snapshot func(protocol.Overview) error, heartbeat func(time.Time) error) error {
	tm := s.overviewTiming
	recheck := time.NewTicker(tm.recheck)
	defer recheck.Stop()
	beat := time.NewTimer(tm.heartbeat)
	defer beat.Stop()
	var last *protocol.Overview
	for {
		changed := s.OverviewChanged()
		v, err := s.Overview(ctx)
		if err != nil {
			return err
		}
		if last == nil || !protocol.SameOverview(*last, v) {
			if err := snapshot(v); err != nil {
				return err
			}
			last = &v
			beat.Reset(tm.heartbeat)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
			// Let a burst of events land before reading again.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(tm.coalesce):
			}
		case <-recheck.C:
		case <-beat.C:
			if err := heartbeat(time.Now().UTC()); err != nil {
				return err
			}
			beat.Reset(tm.heartbeat)
		}
	}
}
