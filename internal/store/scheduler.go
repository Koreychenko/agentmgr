package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/calendar"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// frontier is the last nominal cron instant materialized, not the effective
// due time of that run. Moving or cancelling a run never shifts the series.
const schedulerSchema = `
CREATE TABLE IF NOT EXISTS schedules (
 id TEXT PRIMARY KEY, owner TEXT NOT NULL, prompt TEXT NOT NULL,
 run_at TEXT NOT NULL, cron TEXT NOT NULL, zone TEXT NOT NULL,
 paused INTEGER NOT NULL DEFAULT 0, frontier INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS schedules_owner ON schedules(owner);
CREATE INDEX IF NOT EXISTS schedules_due ON schedules(frontier) WHERE paused=0 AND cron<>'';
CREATE TABLE IF NOT EXISTS scheduled_runs (
 id TEXT PRIMARY KEY, schedule TEXT NOT NULL REFERENCES schedules(id),
 nominal INTEGER NOT NULL, due INTEGER NOT NULL, prompt TEXT NOT NULL,
 custom_prompt INTEGER NOT NULL DEFAULT 0, moved INTEGER NOT NULL DEFAULT 0,
 state TEXT NOT NULL DEFAULT 'pending', attempt TEXT NOT NULL DEFAULT '', turn TEXT NOT NULL DEFAULT '',
 worker TEXT NOT NULL DEFAULT '', agent TEXT NOT NULL DEFAULT '',
 UNIQUE(schedule,nominal)
);
CREATE INDEX IF NOT EXISTS scheduled_due ON scheduled_runs(due) WHERE state='pending';
CREATE INDEX IF NOT EXISTS scheduled_active ON scheduled_runs(schedule) WHERE state IN ('dispatching','admitted');
CREATE TABLE IF NOT EXISTS scheduled_results (
 run TEXT PRIMARY KEY REFERENCES scheduled_runs(id), outcome TEXT NOT NULL,
 text TEXT NOT NULL, error TEXT NOT NULL, recorded_at TEXT NOT NULL,
 prompt TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS schedule_bindings (
 owner TEXT PRIMARY KEY, agent TEXT NOT NULL, cwd TEXT NOT NULL,
 session_dir TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduled_notices (
 run TEXT PRIMARY KEY REFERENCES scheduled_runs(id), owner TEXT NOT NULL,
 taken INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS scheduled_notices_open ON scheduled_notices(owner) WHERE taken=0;
CREATE TABLE IF NOT EXISTS scheduled_worker_keys (
 digest TEXT PRIMARY KEY, owner TEXT NOT NULL, run TEXT NOT NULL,
 active INTEGER NOT NULL DEFAULT 1
);
`

// Columns added after the first scheduler release; see addColumns. A run
// claimed before agent existed was claimed by an OMP receiver.
var (
	scheduledRunColumns    = [][2]string{{"worker", "TEXT NOT NULL DEFAULT ''"}, {"agent", "TEXT NOT NULL DEFAULT ''"}}
	scheduledResultColumns = [][2]string{{"prompt", "TEXT NOT NULL DEFAULT ''"}}
)

// ScheduleCommand stores successful mutations and their replay response in
// the same SQLite transaction. Scope both the key and the digest by owner.
func ScheduleCommand[T any](tx *Tx, owner, id, kind string, payload any, apply func() (T, error)) (T, error) {
	var out T
	if strings.TrimSpace(id) == "" {
		return out, protocol.Errorf(protocol.ErrInvalidArgument, "command_id is required")
	}
	key := "scheduler:" + owner + ":" + id
	prior, err := tx.BeginCommand(key, kind+":"+owner, payload)
	if err != nil {
		return out, err
	}
	if prior != nil {
		err = json.Unmarshal(prior.Response, &out)
		return out, err
	}
	out, err = apply()
	if err != nil {
		return out, err
	}
	data, err := json.Marshal(out)
	if err == nil {
		_, err = tx.tx.Exec(`UPDATE commands SET response=? WHERE command_id=?`, data, key)
	}
	return out, err
}

const scheduleFields = `id,prompt,run_at,cron,zone,paused`

func scanSchedule(row scanner) (s protocol.Schedule, err error) {
	err = row.Scan(&s.ScheduleID, &s.Prompt, &s.RunAt, &s.Cron, &s.Timezone, &s.Paused)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrInvalidArgument, "schedule not found")
	}
	return
}

func (t *Tx) Schedule(owner, id string) (protocol.Schedule, error) {
	return scanSchedule(t.tx.QueryRow(`SELECT `+scheduleFields+` FROM schedules WHERE owner=? AND id=?`, owner, id))
}

func (t *Tx) Schedules(owner string) (protocol.Schedules, error) {
	out := protocol.Schedules{Schedules: []protocol.Schedule{}}
	rows, err := t.tx.Query(`SELECT `+scheduleFields+` FROM schedules WHERE owner=? ORDER BY rowid`, owner)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return out, err
		}
		out.Schedules = append(out.Schedules, s)
	}
	return out, rows.Err()
}

func firstInstant(s *protocol.Schedule, now time.Time) (time.Time, error) {
	if strings.TrimSpace(s.Prompt) == "" {
		return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "prompt is required")
	}
	if s.RunAt != "" {
		if s.Cron != "" || s.Timezone != "" {
			return time.Time{}, protocol.Errorf(protocol.ErrInvalidArgument, "set run_at or cron and timezone, not both")
		}
		at, err := calendar.Instant(s.RunAt)
		if err == nil {
			s.RunAt = ts(at)
		}
		return at, err
	}
	return calendar.Next(s.Cron, s.Timezone, now)
}

func (t *Tx) CreateSchedule(owner string, in protocol.ScheduleTaskRequest, now time.Time) (protocol.Schedule, error) {
	s := protocol.Schedule{ScheduleID: protocol.NewID("sch"), Prompt: in.Prompt}
	if in.RunAt != nil {
		s.RunAt = *in.RunAt
	}
	if in.Cron != nil {
		s.Cron = *in.Cron
	}
	if in.Timezone != nil {
		s.Timezone = *in.Timezone
	}
	at, err := firstInstant(&s, now)
	if err != nil {
		return s, err
	}
	_, err = t.tx.Exec(`INSERT INTO schedules(id,owner,prompt,run_at,cron,zone,frontier) VALUES(?,?,?,?,?,?,?)`, s.ScheduleID, owner, s.Prompt, s.RunAt, s.Cron, s.Timezone, at.UnixMilli())
	if err == nil {
		err = t.materialize(s, at)
	}
	return s, err
}

func (t *Tx) materialize(s protocol.Schedule, at time.Time) error {
	// An earlier rule may already have produced an override at this instant.
	_, err := t.tx.Exec(`INSERT INTO scheduled_runs(id,schedule,nominal,due,prompt) VALUES(?,?,?,?,?) ON CONFLICT(schedule,nominal) DO NOTHING`, protocol.NewID("occ"), s.ScheduleID, at.UnixMilli(), at.UnixMilli(), s.Prompt)
	return err
}

func (t *Tx) PauseSchedule(owner string, in protocol.PauseScheduleRequest) (protocol.Schedule, error) {
	s, err := t.Schedule(owner, in.ScheduleID)
	if err != nil {
		return s, err
	}
	s.Paused = in.Paused
	_, err = t.tx.Exec(`UPDATE schedules SET paused=? WHERE id=?`, s.Paused, s.ScheduleID)
	return s, err
}

func (t *Tx) EditSchedule(owner string, in protocol.EditScheduleRequest, now time.Time) (protocol.Schedule, error) {
	s, err := t.Schedule(owner, in.ScheduleID)
	if err != nil {
		return s, err
	}
	if (s.RunAt != "" && (in.Cron != nil || in.Timezone != nil)) || (s.Cron != "" && in.RunAt != nil) {
		return s, protocol.Errorf(protocol.ErrInvalidArgument, "cannot switch between one-shot and recurring schedules")
	}
	if in.Prompt == nil && in.RunAt == nil && in.Cron == nil && in.Timezone == nil {
		return s, protocol.Errorf(protocol.ErrInvalidArgument, "no changes supplied")
	}
	if in.Prompt != nil {
		s.Prompt = *in.Prompt
	}
	if in.RunAt != nil {
		s.RunAt = *in.RunAt
	}
	if in.Cron != nil {
		s.Cron = *in.Cron
	}
	if in.Timezone != nil {
		s.Timezone = *in.Timezone
	}
	at, err := firstInstant(&s, now)
	if err != nil {
		return s, err
	}
	changeTime := in.RunAt != nil || in.Cron != nil || in.Timezone != nil
	if s.RunAt != "" {
		// An edited one-shot is still the same occurrence. Don't resurrect it.
		res, err := t.tx.Exec(`UPDATE scheduled_runs SET prompt=CASE WHEN custom_prompt THEN prompt ELSE ? END,
		 due=CASE WHEN ? AND moved=0 THEN ? ELSE due END WHERE schedule=? AND state='pending'`, s.Prompt, changeTime, at.UnixMilli(), s.ScheduleID)
		if err != nil {
			return s, err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return s, protocol.Errorf(protocol.ErrBusy, "one-shot is no longer pending")
		}
	} else {
		if changeTime {
			// Keep already due work and explicit single-run exceptions.
			_, err = t.tx.Exec(`DELETE FROM scheduled_runs WHERE schedule=? AND state='pending' AND nominal>? AND moved=0 AND custom_prompt=0`, s.ScheduleID, now.UnixMilli())
			if err != nil {
				return s, err
			}
			if err = t.materialize(s, at); err != nil {
				return s, err
			}
		}
		if in.Prompt != nil {
			_, err = t.tx.Exec(`UPDATE scheduled_runs SET prompt=? WHERE schedule=? AND state='pending' AND custom_prompt=0`, s.Prompt, s.ScheduleID)
			if err != nil {
				return s, err
			}
		}
	}
	_, err = t.tx.Exec(`UPDATE schedules SET prompt=?,run_at=?,cron=?,zone=?,frontier=CASE WHEN ? THEN ? ELSE frontier END WHERE id=?`, s.Prompt, s.RunAt, s.Cron, s.Timezone, changeTime, at.UnixMilli(), s.ScheduleID)
	return s, err
}

// AdvanceSchedules catches up after downtime in bounded transactions. Keep
// one future occurrence available for editing, even without a receiver.
func (s *Store) AdvanceSchedules(ctx context.Context, now time.Time) error {
	return s.InTx(ctx, func(t *Tx) error {
		for range 256 {
			var entry protocol.Schedule
			var last int64
			err := t.tx.QueryRow(`SELECT id,prompt,cron,zone,frontier FROM schedules WHERE paused=0 AND cron<>'' AND frontier<=? ORDER BY frontier LIMIT 1`, now.UnixMilli()).Scan(&entry.ScheduleID, &entry.Prompt, &entry.Cron, &entry.Timezone, &last)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			at, err := calendar.Next(entry.Cron, entry.Timezone, time.UnixMilli(last))
			if err != nil {
				return err
			}
			if err = t.materialize(entry, at); err != nil {
				return err
			}
			if _, err = t.tx.Exec(`UPDATE schedules SET frontier=? WHERE id=?`, at.UnixMilli(), entry.ScheduleID); err != nil {
				return err
			}
		}
		return nil
	})
}
