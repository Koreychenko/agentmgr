package store

import (
	"context"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// OverviewSessions reads one consistent projection without fetching cwd, native
// IDs, request bodies, results, errors, or event payloads. Background is the
// raw report of the session's current worker generation (the manager decides
// what of it may be shown). A missing run (e.g.
// run.started arrived before the send reply) cannot inherit any previous text.
func (s *Store) OverviewSessions(ctx context.Context, closedSince time.Time) ([]protocol.OverviewSession, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT s.session_id, COALESCE(r.run_id,''), s.host, s.agent_type,
		COALESCE(t.title,''), s.run_state, s.health, s.closed_at IS NOT NULL,
		CASE WHEN s.generation != 0 THEN s.last_contact_at ELSE '' END,
		EXISTS(SELECT 1 FROM requests WHERE session_id=s.session_id AND status='open' AND kind='question'),
		EXISTS(SELECT 1 FROM requests WHERE session_id=s.session_id AND status='open' AND kind='permission'),
		COALESCE(e.type,''), COALESCE(e.observed_at,''), s.control, s.control_note,
		COALESCE(b.state,''), COALESCE(b.tasks,0)
		FROM sessions s
		LEFT JOIN session_background b ON b.session_id=s.session_id AND b.generation=s.generation
		LEFT JOIN runs r ON r.run_id=s.current_run_id AND r.session_id=s.session_id
		LEFT JOIN run_titles t ON t.run_id=r.run_id
		LEFT JOIN events e ON e.sequence=(SELECT sequence FROM events
			WHERE session_id=s.session_id AND run_id=r.run_id AND
			(type='task.completed' OR (type IN ('input.resolved','permission.resolved') AND reason='controller'))
			ORDER BY sequence DESC LIMIT 1)
		WHERE s.dismissed_at='' AND (s.closed_at IS NULL OR s.closed_at>=?) ORDER BY s.session_id DESC`, ts(closedSince))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []protocol.OverviewSession{}
	for rows.Next() {
		var v protocol.OverviewSession
		var contact, observed string
		var question, permission bool
		var event protocol.EventType
		if err := rows.Scan(&v.SessionID, &v.RunID, &v.Host, &v.AgentType, &v.Title, &v.Run, &v.Health,
			&v.Closed, &contact, &question, &permission, &event, &observed, &v.Control, &v.ControlNote,
			&v.Background, &v.BackgroundTasks); err != nil {
			return nil, err
		}
		// The initial session timestamp is dispatch time, not worker contact.
		if contact != "" {
			at := parseTS(contact)
			v.LastContactAt = &at
		}
		v.Attention = []string{}
		if question {
			v.Attention = append(v.Attention, "input")
		}
		if permission {
			v.Attention = append(v.Attention, "permission")
		}
		if event != "" {
			m := &protocol.OverviewMilestone{RunID: v.RunID, At: parseTS(observed)}
			switch event {
			case protocol.EvTaskCompleted:
				m.Source, m.Text = "worker", "Task reported complete"
			case protocol.EvInputResolved:
				m.Source, m.Text = "controller", "Answer recorded"
			case protocol.EvPermissionResolved:
				m.Source, m.Text = "controller", "Decision recorded"
			}
			v.Milestone = m
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
