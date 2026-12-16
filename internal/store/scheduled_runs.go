package store

import (
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/calendar"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const runQuery = `SELECT r.id,r.schedule,r.nominal,r.due,r.prompt,r.state,r.attempt,r.turn
 FROM scheduled_runs r JOIN schedules s ON s.id=r.schedule WHERE s.owner=?`

func scanScheduledRun(row scanner) (r protocol.ScheduledRun, err error) {
	var nominal, due int64
	err = row.Scan(&r.RunID, &r.ScheduleID, &nominal, &due, &r.Prompt, &r.State, &r.AttemptID, &r.TurnID)
	if err == nil {
		r.Occurrence = ts(time.UnixMilli(nominal))
		r.RunAt = ts(time.UnixMilli(due))
	}
	return
}

func (t *Tx) ScheduledRun(owner, id string) (protocol.ScheduledRun, error) {
	r, err := scanScheduledRun(t.tx.QueryRow(runQuery+` AND r.id=?`, owner, id))
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrRunNotFound, "scheduled run not found")
	}
	return r, err
}

func (t *Tx) ScheduledRuns(owner string, in protocol.ListScheduledRunsRequest) (protocol.ScheduledRuns, error) {
	out := protocol.ScheduledRuns{Runs: []protocol.ScheduledRun{}}
	if in.Limit == 0 {
		in.Limit = 100
	}
	if in.Limit < 1 || in.Limit > 500 || in.Offset < 0 {
		return out, protocol.Errorf(protocol.ErrInvalidArgument, "invalid limit or offset")
	}
	rows, err := t.tx.Query(runQuery+` AND (?='' OR r.schedule=?) ORDER BY r.due DESC,r.rowid DESC LIMIT ? OFFSET ?`, owner, in.ScheduleID, in.ScheduleID, in.Limit, in.Offset)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scanScheduledRun(rows)
		if err != nil {
			return out, err
		}
		out.Runs = append(out.Runs, r)
	}
	return out, rows.Err()
}

// The read and mutation share an immediate transaction with respect to claim.
func (t *Tx) ChangeRun(owner, id string, prompt, runAt *string) (protocol.ScheduledRun, error) {
	r, err := t.ScheduledRun(owner, id)
	if err != nil {
		return r, err
	}
	if r.State != "pending" {
		return r, protocol.Errorf(protocol.ErrBusy, "only pending runs can be changed")
	}
	switch {
	case prompt != nil:
		if strings.TrimSpace(*prompt) == "" {
			return r, protocol.Errorf(protocol.ErrInvalidArgument, "prompt is required")
		}
		r.Prompt = *prompt
		_, err = t.tx.Exec(`UPDATE scheduled_runs SET prompt=?,custom_prompt=1 WHERE id=?`, r.Prompt, id)
	case runAt != nil:
		at, e := calendar.Instant(*runAt)
		if e != nil {
			return r, e
		}
		r.RunAt = ts(at)
		_, err = t.tx.Exec(`UPDATE scheduled_runs SET due=?,moved=1 WHERE id=?`, at.UnixMilli(), id)
	default:
		r.State = "cancelled"
		_, err = t.tx.Exec(`UPDATE scheduled_runs SET state='cancelled' WHERE id=?`, id)
	}
	return r, err
}

func (t *Tx) Inflight(owner string) (protocol.ScheduledRun, error) {
	r, err := scanScheduledRun(t.tx.QueryRow(runQuery+` AND r.state IN ('dispatching','admitted')`, owner))
	if errors.Is(err, sql.ErrNoRows) {
		return r, nil
	}
	return r, err
}

// Claim is a one-way fence before the non-transactional native submission. A
// dropped response must be reconciled, never treated as another grant.
func (t *Tx) Claim(owner, attemptID string, now time.Time) (protocol.ScheduledRun, error) {
	active, err := t.Inflight(owner)
	if err != nil || active.RunID != "" {
		return protocol.ScheduledRun{}, err
	}
	r, err := scanScheduledRun(t.tx.QueryRow(runQuery+` AND s.paused=0 AND r.state='pending' AND r.due<=? ORDER BY r.due,r.rowid LIMIT 1`, owner, now.UnixMilli()))
	if errors.Is(err, sql.ErrNoRows) {
		return r, nil
	}
	if err != nil {
		return r, err
	}
	r.State = "dispatching"
	r.AttemptID = attemptID
	_, err = t.tx.Exec(`UPDATE scheduled_runs SET state=?,attempt=? WHERE id=?`, r.State, r.AttemptID, r.RunID)
	return r, err
}

func (t *Tx) ScheduledResult(owner, id string) (out protocol.ScheduledResult, err error) {
	err = t.tx.QueryRow(`SELECT r.id,r.attempt,r.turn,z.outcome,z.text,z.error,z.recorded_at FROM scheduled_results z
	 JOIN scheduled_runs r ON r.id=z.run JOIN schedules s ON s.id=r.schedule WHERE s.owner=? AND r.id=?`, owner, id).
		Scan(&out.RunID, &out.AttemptID, &out.TurnID, &out.Outcome, &out.Text, &out.Error, &out.RecordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrRunNotFound, "no recorded result for this scheduled run")
	}
	return
}

func (t *Tx) Receipt(owner string, in protocol.ScheduledReceipt) (protocol.OK, error) {
	ok := protocol.OK{OK: true}
	r, err := t.ScheduledRun(owner, in.RunID)
	if err != nil {
		return protocol.OK{}, err
	}
	conflict := protocol.Errorf(protocol.ErrCommandConflict, "receipt does not match the scheduled attempt")
	if in.AttemptID == "" || in.AttemptID != r.AttemptID || (r.TurnID != "" && in.TurnID != r.TurnID) {
		return protocol.OK{}, conflict
	}
	if in.Outcome == "deferred" && r.State == "dispatching" && in.TurnID == "" {
		// The adapter lost the idle race *before* calling sendMessage.
		_, err = t.tx.Exec(`UPDATE scheduled_runs SET state='pending',attempt='' WHERE id=?`, r.RunID)
		return ok, err
	}
	if in.TurnID == "" && in.Outcome != "ambiguous" {
		return protocol.OK{}, conflict
	}
	if in.Outcome == "admitted" && r.TurnID == in.TurnID {
		return ok, nil
	}
	if r.State != "dispatching" && r.State != "admitted" {
		prior, err := t.ScheduledResult(owner, in.RunID)
		if err != nil {
			return protocol.OK{}, err
		}
		if prior.Outcome != in.Outcome || prior.Text != in.Text || prior.Error != in.Error || prior.TurnID != in.TurnID {
			return protocol.OK{}, conflict
		}
		return ok, nil
	}
	switch in.Outcome {
	case "admitted", "no_text":
		if in.Text != "" {
			return protocol.OK{}, protocol.Errorf(protocol.ErrInvalidArgument, "unexpected text")
		}
	case "replied":
		if in.Text == "" {
			return protocol.OK{}, protocol.Errorf(protocol.ErrInvalidArgument, "missing reply")
		}
	case "failed", "interrupted", "ambiguous":
	default:
		return protocol.OK{}, protocol.Errorf(protocol.ErrInvalidArgument, "invalid receipt outcome")
	}
	// A terminal receipt includes admission proof too: the first POST may
	// have failed while the assistant was already answering.
	_, err = t.tx.Exec(`UPDATE scheduled_runs SET state=?,turn=? WHERE id=?`, in.Outcome, in.TurnID, r.RunID)
	if err == nil && in.Outcome != "admitted" {
		_, err = t.tx.Exec(`INSERT INTO scheduled_results(run,outcome,text,error,recorded_at) VALUES(?,?,?,?,?)`, r.RunID, in.Outcome, in.Text, in.Error, ts(time.Now()))
	}
	return ok, err
}
