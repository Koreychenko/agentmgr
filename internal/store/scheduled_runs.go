package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/koreychenko/agentmgr/internal/calendar"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Bounds on what one attempt stores and on the notice copy a controller is
// handed. The full stored result stays readable via get_scheduled_result.
const (
	MaxScheduledText  = 1 << 20
	maxScheduledError = 64 << 10
	NoticeTextLimit   = 2000
	NoticeErrorLimit  = 1000
)

const runQuery = `SELECT r.id,r.schedule,r.nominal,r.due,r.prompt,r.state,r.attempt,r.turn,r.worker
 FROM scheduled_runs r JOIN schedules s ON s.id=r.schedule WHERE s.owner=?`

func scanScheduledRun(row scanner) (r protocol.ScheduledRun, err error) {
	var nominal, due int64
	err = row.Scan(&r.RunID, &r.ScheduleID, &nominal, &due, &r.Prompt, &r.State, &r.AttemptID, &r.TurnID, &r.WorkerSessionID)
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

// Inflight is the owner's claimed attempt, if any. There is at most one.
func (t *Tx) Inflight(owner string) (protocol.ScheduledRun, error) {
	r, err := scanScheduledRun(t.tx.QueryRow(runQuery+` AND r.state IN ('dispatching','admitted')`, owner))
	if errors.Is(err, sql.ErrNoRows) {
		return r, nil
	}
	return r, err
}

// BindSchedule records where the owner's attempts run. The harness of an
// owner never changes: a capability belongs to one controller session.
func (t *Tx) BindSchedule(owner string, b protocol.ScheduleBinding, now time.Time) error {
	if !protocol.SchedulableAgent(b.Agent) {
		return protocol.Errorf(protocol.ErrCapabilityUnsupported, "%q controllers cannot schedule work", b.Agent)
	}
	if b.Cwd == "" || !filepath.IsAbs(b.Cwd) {
		return protocol.Errorf(protocol.ErrInvalidArgument, "cwd must be an absolute path")
	}
	if b.SessionDir != "" && !filepath.IsAbs(b.SessionDir) {
		return protocol.Errorf(protocol.ErrInvalidArgument, "session_dir must be an absolute path")
	}
	b.Cwd = filepath.Clean(b.Cwd)
	if b.SessionDir != "" {
		b.SessionDir = filepath.Clean(b.SessionDir)
	}
	var prior string
	err := t.tx.QueryRow(`SELECT agent FROM schedule_bindings WHERE owner=?`, owner).Scan(&prior)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && prior != string(b.Agent) {
		return protocol.Errorf(protocol.ErrCommandConflict, "this controller is bound to %s", prior)
	}
	_, err = t.tx.Exec(`INSERT INTO schedule_bindings(owner,agent,cwd,session_dir,updated_at) VALUES(?,?,?,?,?)
	 ON CONFLICT(owner) DO UPDATE SET cwd=excluded.cwd,session_dir=excluded.session_dir,updated_at=excluded.updated_at`,
		owner, b.Agent, b.Cwd, b.SessionDir, ts(now))
	return err
}

// Binding returns the owner's binding.
func (t *Tx) Binding(owner string) (b protocol.ScheduleBinding, err error) {
	err = t.tx.QueryRow(`SELECT agent,cwd,session_dir FROM schedule_bindings WHERE owner=?`, owner).Scan(&b.Agent, &b.Cwd, &b.SessionDir)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrInvalidArgument, "this controller has no schedule binding")
	}
	return
}

// ScheduledDispatch is one claimed attempt the daemon must execute.
type ScheduledDispatch struct {
	Owner   string
	Binding protocol.ScheduleBinding
	Run     protocol.ScheduledRun
}

// ClaimNext is the one-way fence before a worker starts: the earliest due run
// of a bound owner with no attempt in flight moves to "dispatching" under a
// fresh attempt ID. A claimed attempt is never handed out again.
func (t *Tx) ClaimNext(attemptID string, now time.Time) (ScheduledDispatch, bool, error) {
	var d ScheduledDispatch
	var nominal, due int64
	err := t.tx.QueryRow(`SELECT r.id,r.schedule,r.nominal,r.due,r.prompt,s.owner,b.agent,b.cwd,b.session_dir
	 FROM scheduled_runs r JOIN schedules s ON s.id=r.schedule JOIN schedule_bindings b ON b.owner=s.owner
	 WHERE s.paused=0 AND r.state='pending' AND r.due<=? AND NOT EXISTS (
	  SELECT 1 FROM scheduled_runs a JOIN schedules o ON o.id=a.schedule
	  WHERE o.owner=s.owner AND a.state IN ('dispatching','admitted'))
	 ORDER BY r.due,r.rowid LIMIT 1`, now.UnixMilli()).
		Scan(&d.Run.RunID, &d.Run.ScheduleID, &nominal, &due, &d.Run.Prompt, &d.Owner, &d.Binding.Agent, &d.Binding.Cwd, &d.Binding.SessionDir)
	if errors.Is(err, sql.ErrNoRows) {
		return d, false, nil
	}
	if err != nil {
		return d, false, err
	}
	d.Run.Occurrence = ts(time.UnixMilli(nominal))
	d.Run.RunAt = ts(time.UnixMilli(due))
	d.Run.State = "dispatching"
	d.Run.AttemptID = attemptID
	_, err = t.tx.Exec(`UPDATE scheduled_runs SET state='dispatching',attempt=?,agent=? WHERE id=? AND state='pending'`, attemptID, d.Binding.Agent, d.Run.RunID)
	return d, err == nil, err
}

type claimed struct {
	owner, state, attempt, agent, worker, turn, prompt string
}

func (t *Tx) claimed(runID string) (c claimed, err error) {
	err = t.tx.QueryRow(`SELECT s.owner,r.state,r.attempt,r.agent,r.worker,r.turn,r.prompt FROM scheduled_runs r
	 JOIN schedules s ON s.id=r.schedule WHERE r.id=?`, runID).Scan(&c.owner, &c.state, &c.attempt, &c.agent, &c.worker, &c.turn, &c.prompt)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrRunNotFound, "scheduled run not found")
	}
	return
}

// AdmitRun stores the native session of the attempt's worker before the
// worker is allowed to proceed. An error must abort the launch.
func (t *Tx) AdmitRun(runID, attemptID, native string) (protocol.ScheduledRun, error) {
	c, err := t.claimed(runID)
	if err != nil {
		return protocol.ScheduledRun{}, err
	}
	if attemptID == "" || c.attempt != attemptID {
		return protocol.ScheduledRun{}, protocol.Errorf(protocol.ErrCommandConflict, "admission does not match the scheduled attempt")
	}
	agent := protocol.AgentType(c.agent)
	switch {
	case c.state == "admitted" && c.worker == native:
	case c.state != "dispatching":
		return protocol.ScheduledRun{}, protocol.Errorf(protocol.ErrCommandConflict, "attempt is no longer awaiting admission")
	default:
		if err := protocol.ValidateNativeSessionID(agent, native); err != nil {
			return protocol.ScheduledRun{}, err
		}
		_, err = t.tx.Exec(`UPDATE scheduled_runs SET state='admitted',worker=?,turn=? WHERE id=?`, native, protocol.WorkerTurn(agent, native), runID)
		if err != nil {
			return protocol.ScheduledRun{}, err
		}
	}
	return t.ScheduledRun(c.owner, runID)
}

// FinishScheduledRun records the terminal outcome of a claimed attempt exactly once,
// with an owner-scoped notice. The identifiers come from the claim and the
// admission, never from the worker.
func (t *Tx) FinishScheduledRun(runID, attemptID string, in protocol.ScheduledReceipt, now time.Time) (protocol.ScheduledReceipt, error) {
	c, err := t.claimed(runID)
	if err != nil {
		return protocol.ScheduledReceipt{}, err
	}
	if attemptID == "" || c.attempt != attemptID {
		return protocol.ScheduledReceipt{}, protocol.Errorf(protocol.ErrCommandConflict, "receipt does not match the scheduled attempt")
	}
	if c.state != "dispatching" && c.state != "admitted" {
		return protocol.ScheduledReceipt{}, protocol.Errorf(protocol.ErrCommandConflict, "attempt already has a recorded result")
	}
	out := settle(in, c.worker)
	out.RunID, out.AttemptID, out.WorkerSessionID, out.TurnID = runID, attemptID, c.worker, c.turn
	return out, t.record(runID, c, out, now)
}

// settle normalizes a worker's outcome. Text claims without a recorded
// native session cannot be attributed, so they are ambiguous.
func settle(in protocol.ScheduledReceipt, worker string) protocol.ScheduledReceipt {
	out := protocol.ScheduledReceipt{Outcome: in.Outcome, Text: bound(in.Text, MaxScheduledText), Error: bound(in.Error, maxScheduledError)}
	note := func(s string) {
		if out.Error != "" {
			out.Error += "; "
		}
		out.Error += s
	}
	switch out.Outcome {
	case "replied", "no_text":
		switch {
		case worker == "":
			out.Outcome = "ambiguous"
			note("the worker finished without a recorded native session id")
		case strings.TrimSpace(out.Text) == "":
			out.Outcome, out.Text = "no_text", ""
		default:
			out.Outcome = "replied"
		}
	case "failed", "interrupted", "ambiguous":
	default:
		out.Outcome = "ambiguous"
		note(fmt.Sprintf("unrecognized worker outcome %q", in.Outcome))
	}
	return out
}

func (t *Tx) record(runID string, c claimed, r protocol.ScheduledReceipt, now time.Time) error {
	if _, err := t.tx.Exec(`UPDATE scheduled_runs SET state=? WHERE id=?`, r.Outcome, runID); err != nil {
		return err
	}
	if _, err := t.tx.Exec(`INSERT INTO scheduled_results(run,outcome,text,error,recorded_at,prompt) VALUES(?,?,?,?,?,?)`,
		runID, r.Outcome, r.Text, r.Error, ts(now), c.prompt); err != nil {
		return err
	}
	if _, err := t.tx.Exec(`INSERT INTO scheduled_notices(run,owner) VALUES(?,?)`, runID, c.owner); err != nil {
		return err
	}
	_, err := t.tx.Exec(`UPDATE scheduled_worker_keys SET active=0 WHERE run=?`, runID)
	return err
}

// OrphanScheduledRuns settles every attempt a previous daemon left claimed.
// Its worker may have acted, so the outcome is ambiguous and never retried.
// Every worker credential from before the restart stops working.
func (s *Store) OrphanScheduledRuns(ctx context.Context, now time.Time) (int, error) {
	n := 0
	err := s.InTx(ctx, func(t *Tx) error {
		n = 0
		rows, err := t.tx.Query(`SELECT id FROM scheduled_runs WHERE state IN ('dispatching','admitted') ORDER BY rowid`)
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, id := range ids {
			c, err := t.claimed(id)
			if err != nil {
				return err
			}
			r := protocol.ScheduledReceipt{Outcome: "ambiguous",
				Error: "agentmgr restarted while this attempt was " + c.state + "; its worker may have acted, so it was not retried"}
			if err := t.record(id, c, r, now); err != nil {
				return err
			}
			n++
		}
		_, err = t.tx.Exec(`UPDATE scheduled_worker_keys SET active=0`)
		return err
	})
	return n, err
}

func (t *Tx) ScheduledResult(owner, id string) (out protocol.ScheduledResult, err error) {
	err = t.tx.QueryRow(`SELECT r.id,r.schedule,r.attempt,r.agent,r.turn,r.worker,z.prompt,z.outcome,z.text,z.error,z.recorded_at FROM scheduled_results z
	 JOIN scheduled_runs r ON r.id=z.run JOIN schedules s ON s.id=r.schedule WHERE s.owner=? AND r.id=?`, owner, id).
		Scan(&out.RunID, &out.ScheduleID, &out.AttemptID, &out.Agent, &out.TurnID, &out.WorkerSessionID, &out.Prompt, &out.Outcome, &out.Text, &out.Error, &out.RecordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrRunNotFound, "no recorded result for this scheduled run")
	}
	if out.Agent == "" && err == nil {
		out.Agent = protocol.AgentOMP // claimed by a receiver before other harnesses could schedule
	}
	return
}

// TakeNotice consumes the owner's oldest undelivered notice in the same
// transaction that reads it: a lost response is never redelivered, and the
// stored result remains readable with get_scheduled_result. The zero value
// means there is none.
func (t *Tx) TakeNotice(owner string) (protocol.ScheduledResult, error) {
	var run string
	err := t.tx.QueryRow(`SELECT run FROM scheduled_notices WHERE owner=? AND taken=0 ORDER BY rowid LIMIT 1`, owner).Scan(&run)
	if errors.Is(err, sql.ErrNoRows) {
		return protocol.ScheduledResult{}, nil
	}
	if err != nil {
		return protocol.ScheduledResult{}, err
	}
	if _, err = t.tx.Exec(`UPDATE scheduled_notices SET taken=1 WHERE run=?`, run); err != nil {
		return protocol.ScheduledResult{}, err
	}
	// The notice never carries the prompt, and only a byte prefix of the text
	// and error one past each limit is read, so bound cuts it exactly as it
	// would the full value while a large result stays in the database.
	var res protocol.ScheduledResult
	var text, errText []byte
	err = t.tx.QueryRow(`SELECT r.id,r.schedule,r.attempt,r.agent,r.turn,r.worker,z.outcome,
	 substr(CAST(z.text AS BLOB),1,?),substr(CAST(z.error AS BLOB),1,?),z.recorded_at FROM scheduled_results z
	 JOIN scheduled_runs r ON r.id=z.run JOIN schedules s ON s.id=r.schedule WHERE s.owner=? AND r.id=?`,
		NoticeTextLimit+1, NoticeErrorLimit+1, owner, run).
		Scan(&res.RunID, &res.ScheduleID, &res.AttemptID, &res.Agent, &res.TurnID, &res.WorkerSessionID, &res.Outcome, &text, &errText, &res.RecordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = protocol.Errorf(protocol.ErrRunNotFound, "no recorded result for this scheduled run")
	}
	if err != nil {
		return protocol.ScheduledResult{}, err
	}
	if res.Agent == "" {
		res.Agent = protocol.AgentOMP // as in ScheduledResult
	}
	res.Text = bound(string(text), NoticeTextLimit)
	res.Error = bound(string(errText), NoticeErrorLimit)
	return res, nil
}

// AddWorkerKey registers the digest of an attempt's ephemeral worker
// credential. Only the digest is stored; it stays recognizable as a worker
// key after it expires, so it can never become an owner namespace.
func (t *Tx) AddWorkerKey(digest, owner, run string) error {
	_, err := t.tx.Exec(`INSERT INTO scheduled_worker_keys(digest,owner,run) VALUES(?,?,?)`, digest, owner, run)
	return err
}

// WorkerKey resolves a credential digest that belongs to a worker.
func (t *Tx) WorkerKey(digest string) (owner string, active, found bool, err error) {
	err = t.tx.QueryRow(`SELECT owner,active FROM scheduled_worker_keys WHERE digest=?`, digest).Scan(&owner, &active)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, false, nil
	}
	return owner, active, err == nil, err
}

// bound cuts s to at most n bytes on a rune boundary, marking the cut.
func bound(s string, n int) string {
	const mark = "…[truncated]"
	if len(s) <= n {
		return s
	}
	cut := max(n-len(mark), 0)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + mark
}
