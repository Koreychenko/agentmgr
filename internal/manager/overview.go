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

// Overview never polls workers, consumes events or advances a delivery cursor.
// A quiet worker may still be busy or idle; age is not a health diagnosis.
func (s *Service) Overview(ctx context.Context) (protocol.Overview, error) {
	now := time.Now().UTC()
	list, err := s.st.OverviewSessions(ctx, now.Add(-24*time.Hour))
	if err != nil {
		return protocol.Overview{}, err
	}
	for i := range list {
		v := &list[i]
		if !v.Closed {
			// A removed or disconnected host may not have emitted HostLost yet.
			h, err := s.host(v.Host)
			if status, ok := h.(hostStatus); err != nil || (ok && !status.Status().Connected) {
				v.Health = protocol.HealthUnreachable
			}
			v.Stale = v.Health == protocol.HealthUnreachable || (v.LastContactAt != nil && now.Sub(*v.LastContactAt) > 2*time.Minute)
		}
		switch v.Health {
		case protocol.HealthUnreachable, protocol.HealthUnresponsive, protocol.HealthCrashed:
			v.Attention = append(v.Attention, string(v.Health))
		}
		switch v.Run {
		case protocol.RunFailed, protocol.RunStalled:
			v.Attention = append(v.Attention, string(v.Run))
		}
	}
	return protocol.Overview{SnapshotAt: now, Sessions: list}, nil
}
