// Package store persists manager state in SQLite: the A2S event journal, the
// receiver cursor, idempotent commands, sessions, runs, open requests and
// per-host replay cursors.
package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

const schema = `
CREATE TABLE IF NOT EXISTS events (
	sequence    INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id    TEXT NOT NULL UNIQUE,
	session_id  TEXT NOT NULL DEFAULT '',
	run_id      TEXT NOT NULL DEFAULT '',
	generation  INTEGER NOT NULL DEFAULT 0,
	type        TEXT NOT NULL,
	observed_at TEXT NOT NULL,
	recorded_at TEXT NOT NULL,
	reason      TEXT NOT NULL DEFAULT '',
	payload     BLOB
);
CREATE TABLE IF NOT EXISTS receiver_cursor (id INTEGER PRIMARY KEY CHECK (id = 1), acked INTEGER NOT NULL);
INSERT OR IGNORE INTO receiver_cursor (id, acked) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS commands (
	command_id   TEXT PRIMARY KEY,
	kind         TEXT NOT NULL,
	payload_hash TEXT NOT NULL,
	response     BLOB,
	error        BLOB,
	created_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
	session_id        TEXT PRIMARY KEY,
	agent_type        TEXT NOT NULL,
	host              TEXT NOT NULL,
	cwd               TEXT NOT NULL,
	native_session_id TEXT NOT NULL DEFAULT '',
	generation        INTEGER NOT NULL DEFAULT 0,
	health            TEXT NOT NULL,
	run_state         TEXT NOT NULL,
	outcome           TEXT NOT NULL,
	current_run_id    TEXT NOT NULL DEFAULT '',
	capabilities      BLOB,
	last_contact_at   TEXT NOT NULL,
	closing           INTEGER NOT NULL DEFAULT 0,
	closed_at         TEXT
);
DROP INDEX IF EXISTS sessions_open_cwd; -- several sessions may share a cwd (e.g. separate worktrees)
CREATE TABLE IF NOT EXISTS runs (
	run_id     TEXT PRIMARY KEY,
	session_id TEXT NOT NULL,
	state      TEXT NOT NULL,
	result     TEXT NOT NULL DEFAULT '',
	error      TEXT NOT NULL DEFAULT '',
	started_at TEXT NOT NULL,
	ended_at   TEXT
);
CREATE TABLE IF NOT EXISTS run_titles (
	run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
	title  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS requests (
	request_id TEXT PRIMARY KEY,
	kind       TEXT NOT NULL,
	session_id TEXT NOT NULL,
	run_id     TEXT NOT NULL DEFAULT '',
	payload    BLOB NOT NULL,
	status     TEXT NOT NULL,
	resolution TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS requests_open ON requests(session_id, kind) WHERE status='open';
CREATE INDEX IF NOT EXISTS sessions_by_close ON sessions(closed_at);
CREATE INDEX IF NOT EXISTS overview_milestones ON events(session_id, run_id, sequence DESC)
	WHERE type='task.completed' OR (type IN ('input.resolved','permission.resolved') AND reason='controller');
CREATE TABLE IF NOT EXISTS session_usage (
	session_id TEXT PRIMARY KEY,
	usage      BLOB NOT NULL
);
-- The last background state a worker reported, for the generation that
-- reported it; a session's other generations never inherit it.
CREATE TABLE IF NOT EXISTS session_background (
	session_id TEXT PRIMARY KEY,
	generation INTEGER NOT NULL,
	state      TEXT NOT NULL,
	tasks      INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS host_cursors (
	host     TEXT PRIMARY KEY,
	instance TEXT NOT NULL,
 	host_seq INTEGER NOT NULL
 );
` + schedulerSchema

// Store wraps the SQLite database.
type Store struct{ db *sql.DB }

// Open opens (creating if needed) the database at path.
func Open(ctx context.Context, path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(on)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // serialize writers; the workload is tiny
	if _, err := db.ExecContext(ctx, schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	for table, cols := range map[string][][2]string{
		"sessions": sessionControlColumns, "scheduled_runs": scheduledRunColumns, "scheduled_results": scheduledResultColumns,
	} {
		if err := addColumns(ctx, db, table, cols); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	return &Store{db: db}, nil
}

// sessionControlColumns hold the handoff state of a session (see protocol.Control).
var sessionControlColumns = [][2]string{
	{"control", "TEXT NOT NULL DEFAULT ''"},
	{"control_note", "TEXT NOT NULL DEFAULT ''"},
	{"control_detail", "TEXT NOT NULL DEFAULT ''"},
	{"control_since", "TEXT NOT NULL DEFAULT ''"},
	{"launch_id", "TEXT NOT NULL DEFAULT ''"},
	{"cli_pid", "INTEGER NOT NULL DEFAULT 0"},
	// dismissed_at: when the session was dismissed from the overview;
	// written only by Dismiss, never by SaveSession.
	{"dismissed_at", "TEXT NOT NULL DEFAULT ''"},
}

// addColumns adds missing columns to an existing table.
func addColumns(ctx context.Context, db *sql.DB, table string, cols [][2]string) error {
	rows, err := db.QueryContext(ctx, `SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return err
		}
		have[n] = true
	}
	rows.Close()
	for _, c := range cols {
		if !have[c[0]] {
			if _, err := db.ExecContext(ctx, `ALTER TABLE `+table+` ADD COLUMN `+c[0]+` `+c[1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Tx is a write transaction.
type Tx struct{ tx *sql.Tx }

// InTx runs fn in a transaction, committing if it returns nil.
func (s *Store) InTx(ctx context.Context, fn func(*Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(&Tx{tx: tx}); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func parseTS(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

// ---- events ----

// AppendEvent assigns event id, sequence and recorded time and persists e.
func (t *Tx) AppendEvent(e protocol.Event) (protocol.Event, error) {
	if e.EventID == "" {
		e.EventID = protocol.NewID("evt")
	}
	e.SchemaVersion = protocol.SchemaVersion
	e.RecordedAt = time.Now().UTC()
	if e.ObservedAt.IsZero() {
		e.ObservedAt = e.RecordedAt
	}
	res, err := t.tx.Exec(`INSERT INTO events (event_id, session_id, run_id, generation, type, observed_at, recorded_at, reason, payload)
		VALUES (?,?,?,?,?,?,?,?,?)`, e.EventID, e.SessionID, e.RunID, e.Generation, string(e.Type), ts(e.ObservedAt), ts(e.RecordedAt), e.Reason, []byte(e.Payload))
	if err != nil {
		return e, fmt.Errorf("append event: %w", err)
	}
	e.Sequence, err = res.LastInsertId()
	return e, err
}

// EventsAfter lists events with sequence > after.
func (s *Store) EventsAfter(ctx context.Context, after int64, limit int) ([]protocol.Event, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence, event_id, session_id, run_id, generation, type, observed_at, recorded_at, reason, payload
		FROM events WHERE sequence > ? ORDER BY sequence LIMIT ?`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Event
	for rows.Next() {
		var e protocol.Event
		var typ, obs, rec string
		var payload []byte
		if err := rows.Scan(&e.Sequence, &e.EventID, &e.SessionID, &e.RunID, &e.Generation, &typ, &obs, &rec, &e.Reason, &payload); err != nil {
			return nil, err
		}
		e.SchemaVersion = protocol.SchemaVersion
		e.Type, e.ObservedAt, e.RecordedAt = protocol.EventType(typ), parseTS(obs), parseTS(rec)
		if len(payload) > 0 {
			e.Payload = payload
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// SequenceBounds returns the oldest retained and the last sequence (0,0 if empty).
func (s *Store) SequenceBounds(ctx context.Context) (oldest, last int64, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT COALESCE(MIN(sequence),0), COALESCE(MAX(sequence),0) FROM events`).Scan(&oldest, &last)
	return
}

// LastEventTime returns the recorded time of the newest event.
func (s *Store) LastEventTime(ctx context.Context) (time.Time, error) {
	var v sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT recorded_at FROM events ORDER BY sequence DESC LIMIT 1`).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	return parseTS(v.String), err
}

// Ack advances the receiver cursor monotonically.
func (s *Store) Ack(ctx context.Context, seq int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE receiver_cursor SET acked = MAX(acked, ?) WHERE id = 1`, seq)
	return err
}

// Acked returns the receiver cursor.
func (s *Store) Acked(ctx context.Context) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `SELECT acked FROM receiver_cursor WHERE id = 1`).Scan(&v)
	return v, err
}

// Prune deletes acknowledged events older than retention.
func (s *Store) Prune(ctx context.Context, now time.Time, retention time.Duration) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM events WHERE sequence <= (SELECT acked FROM receiver_cursor WHERE id=1) AND recorded_at < ?`,
		ts(now.Add(-retention)))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ---- commands ----

// CommandRecord is a previously accepted command.
type CommandRecord struct {
	Response json.RawMessage
	Err      *protocol.Error
}

func hashPayload(kind string, payload any) string {
	b, _ := json.Marshal(payload)
	h := sha256.Sum256(append([]byte(kind+"\x00"), b...))
	return hex.EncodeToString(h[:])
}

// BeginCommand registers commandID. If it already exists with the same kind
// and payload, the prior record is returned; a different payload is a conflict.
func (t *Tx) BeginCommand(commandID, kind string, payload any) (*CommandRecord, error) {
	if commandID == "" {
		return nil, protocol.Errorf(protocol.ErrInvalidArgument, "command_id is required")
	}
	h := hashPayload(kind, payload)
	var oldHash string
	var resp, errb []byte
	err := t.tx.QueryRow(`SELECT payload_hash, response, error FROM commands WHERE command_id = ?`, commandID).Scan(&oldHash, &resp, &errb)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = t.tx.Exec(`INSERT INTO commands (command_id, kind, payload_hash, created_at) VALUES (?,?,?,?)`, commandID, kind, h, ts(time.Now()))
		return nil, err
	case err != nil:
		return nil, err
	}
	if oldHash != h {
		return nil, protocol.Errorf(protocol.ErrCommandConflict, "command_id %s was already used with a different request", commandID)
	}
	rec := &CommandRecord{Response: resp}
	if len(errb) > 0 {
		rec.Err = &protocol.Error{}
		_ = json.Unmarshal(errb, rec.Err)
	}
	return rec, nil
}

// FinishCommand stores the outcome of a command for replay.
func (s *Store) FinishCommand(ctx context.Context, commandID string, response any, cmdErr error) error {
	var resp, errb []byte
	if response != nil {
		resp, _ = json.Marshal(response)
	}
	if cmdErr != nil {
		var pe *protocol.Error
		if !errors.As(cmdErr, &pe) {
			pe = &protocol.Error{Code: protocol.ErrInternal, Message: cmdErr.Error()}
		}
		errb, _ = json.Marshal(pe)
	}
	_, err := s.db.ExecContext(ctx, `UPDATE commands SET response = ?, error = ? WHERE command_id = ?`, resp, errb, commandID)
	return err
}

// ---- sessions ----

// Session is a persisted worker session.
type Session struct {
	SessionID       string
	AgentType       protocol.AgentType
	Host            string
	Cwd             string
	NativeSessionID string
	Generation      int64
	Health          protocol.Health
	Run             protocol.RunState
	Outcome         protocol.Outcome
	CurrentRunID    string
	Capabilities    map[string]protocol.Capability
	LastContactAt   time.Time
	Closing         bool
	Closed          bool
	// Handoff state; see protocol.Control.
	Control       protocol.Control
	ControlNote   string
	ControlDetail string
	ControlSince  time.Time
	LaunchID      string
	CLIPID        int
}

// SetControl moves the session to control state c, stamping when it entered it.
func (s *Session) SetControl(c protocol.Control, note, detail string) {
	if s.Control != c {
		s.ControlSince = time.Now()
	}
	s.Control, s.ControlNote, s.ControlDetail = c, note, detail
}

// InsertSession creates a session. Any number of open sessions may share a host+cwd.
func (t *Tx) InsertSession(s Session) error {
	_, err := t.tx.Exec(`INSERT INTO sessions (session_id, agent_type, host, cwd, health, run_state, outcome, current_run_id, last_contact_at)
		VALUES (?,?,?,?,?,?,?,?,?)`, s.SessionID, string(s.AgentType), s.Host, s.Cwd, string(s.Health), string(s.Run), string(s.Outcome), s.CurrentRunID, ts(s.LastContactAt))
	return err
}

const sessionCols = `session_id, agent_type, host, cwd, native_session_id, generation, health, run_state, outcome, current_run_id, capabilities, last_contact_at, closing, closed_at,
	control, control_note, control_detail, control_since, launch_id, cli_pid`

type scanner interface{ Scan(...any) error }

func scanSession(r scanner) (Session, error) {
	var s Session
	var agent, health, run, outcome, contact string
	var caps []byte
	var closing int
	var closed sql.NullString
	var control, since string
	err := r.Scan(&s.SessionID, &agent, &s.Host, &s.Cwd, &s.NativeSessionID, &s.Generation, &health, &run, &outcome, &s.CurrentRunID, &caps, &contact, &closing, &closed,
		&control, &s.ControlNote, &s.ControlDetail, &since, &s.LaunchID, &s.CLIPID)
	if errors.Is(err, sql.ErrNoRows) {
		return s, protocol.Errorf(protocol.ErrSessionNotFound, "session not found")
	}
	if err != nil {
		return s, err
	}
	s.AgentType, s.Health, s.Run, s.Outcome = protocol.AgentType(agent), protocol.Health(health), protocol.RunState(run), protocol.Outcome(outcome)
	s.LastContactAt, s.Closing, s.Closed = parseTS(contact), closing != 0, closed.Valid
	s.Control = protocol.Control(control)
	if since != "" {
		s.ControlSince = parseTS(since)
	}
	if len(caps) > 0 {
		_ = json.Unmarshal(caps, &s.Capabilities)
	}
	return s, nil
}

// GetSession reads a session inside the transaction.
func (t *Tx) GetSession(id string) (Session, error) {
	return scanSession(t.tx.QueryRow(`SELECT `+sessionCols+` FROM sessions WHERE session_id = ?`, id))
}

// GetSession reads a session.
func (s *Store) GetSession(ctx context.Context, id string) (Session, error) {
	return scanSession(s.db.QueryRowContext(ctx, `SELECT `+sessionCols+` FROM sessions WHERE session_id = ?`, id))
}

// ListSessions lists sessions, newest first.
func (s *Store) ListSessions(ctx context.Context, includeClosed bool) ([]Session, error) {
	q := `SELECT ` + sessionCols + ` FROM sessions`
	if !includeClosed {
		q += ` WHERE closed_at IS NULL`
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY session_id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Session
	for rows.Next() {
		ses, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ses)
	}
	return out, rows.Err()
}

// SaveSession writes back all mutable fields.
func (t *Tx) SaveSession(s Session) error {
	caps, _ := json.Marshal(s.Capabilities)
	var closed any
	if s.Closed {
		closed = ts(time.Now())
	}
	since := ""
	if !s.ControlSince.IsZero() {
		since = ts(s.ControlSince)
	}
	_, err := t.tx.Exec(`UPDATE sessions SET native_session_id=?, generation=?, health=?, run_state=?, outcome=?, current_run_id=?, capabilities=?,
		last_contact_at=?, closing=?, closed_at=COALESCE(closed_at, ?),
		control=?, control_note=?, control_detail=?, control_since=?, launch_id=?, cli_pid=? WHERE session_id=?`,
		s.NativeSessionID, s.Generation, string(s.Health), string(s.Run), string(s.Outcome), s.CurrentRunID, caps,
		ts(s.LastContactAt), boolInt(s.Closing), closed,
		string(s.Control), s.ControlNote, s.ControlDetail, since, s.LaunchID, s.CLIPID, s.SessionID)
	return err
}

// Dismiss hides a closed, worker-controlled session from the overview. It
// reports false, changing nothing, unless the session is still in that state.
func (t *Tx) Dismiss(sessionID string) (bool, error) {
	res, err := t.tx.Exec(`UPDATE sessions SET dismissed_at=? WHERE session_id=? AND closed_at IS NOT NULL
		AND control='' AND dismissed_at=''`, ts(time.Now()), sessionID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Dismissed reports whether a session was dismissed from the overview.
func (s *Store) Dismissed(ctx context.Context, sessionID string) (bool, error) {
	var at string
	err := s.db.QueryRowContext(ctx, `SELECT dismissed_at FROM sessions WHERE session_id=?`, sessionID).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return false, protocol.Errorf(protocol.ErrSessionNotFound, "session %s not found", sessionID)
	}
	return at != "", err
}

// SetUsage stores the latest usage snapshot of a session (JSON).
func (t *Tx) SetUsage(sessionID string, usage []byte) error {
	_, err := t.tx.Exec(`INSERT INTO session_usage (session_id, usage) VALUES (?,?)
		ON CONFLICT(session_id) DO UPDATE SET usage=excluded.usage`, sessionID, usage)
	return err
}

// SetBackground records the background state reported by worker generation
// gen. A report of an older generation than the stored one is ignored.
func (t *Tx) SetBackground(sessionID string, gen int64, p protocol.BackgroundPayload) error {
	_, err := t.tx.Exec(`INSERT INTO session_background (session_id, generation, state, tasks) VALUES (?,?,?,?)
		ON CONFLICT(session_id) DO UPDATE SET generation=excluded.generation, state=excluded.state, tasks=excluded.tasks
		WHERE excluded.generation >= session_background.generation`, sessionID, gen, string(p.State), len(p.Tasks))
	return err
}

// Background reads the background state that worker generation gen last
// reported for a session: none if that generation reported nothing.
func (s *Store) Background(ctx context.Context, sessionID string, gen int64) (protocol.Background, error) {
	var state string
	err := s.db.QueryRowContext(ctx, `SELECT state FROM session_background WHERE session_id=? AND generation=?`, sessionID, gen).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && state == "") {
		return protocol.BackgroundNone, nil
	}
	return protocol.Background(state), err
}

// Usage reads the latest usage snapshot of a session (nil if none).
func (s *Store) Usage(ctx context.Context, sessionID string) ([]byte, error) {
	var b []byte
	err := s.db.QueryRowContext(ctx, `SELECT usage FROM session_usage WHERE session_id = ?`, sessionID).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return b, err
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ---- runs ----

// Run is one execution inside a session.
type Run struct {
	RunID     string
	SessionID string
	State     protocol.RunState
	Result    string
	Error     string
}

// InsertRun creates a run.
func (t *Tx) InsertRun(r Run, publicTitle string) error {
	_, err := t.tx.Exec(`INSERT INTO runs (run_id, session_id, state, started_at) VALUES (?,?,?,?)`, r.RunID, r.SessionID, string(r.State), ts(time.Now()))
	if err == nil && publicTitle != "" {
		_, err = t.tx.Exec(`INSERT INTO run_titles (run_id, title) VALUES (?,?)`, r.RunID, publicTitle)
	}
	return err
}

// FinishRun records a terminal state (first terminal state wins).
func (t *Tx) FinishRun(runID string, state protocol.RunState, result, errText string) error {
	_, err := t.tx.Exec(`UPDATE runs SET state=?, result=?, error=?, ended_at=? WHERE run_id=? AND ended_at IS NULL`,
		string(state), result, errText, ts(time.Now()), runID)
	return err
}

// SetRunState updates a non-terminal run state.
func (t *Tx) SetRunState(runID string, state protocol.RunState) error {
	_, err := t.tx.Exec(`UPDATE runs SET state=? WHERE run_id=? AND ended_at IS NULL`, string(state), runID)
	return err
}

// GetRun reads a run.
func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	var r Run
	var state string
	err := s.db.QueryRowContext(ctx, `SELECT run_id, session_id, state, result, error FROM runs WHERE run_id=?`, id).
		Scan(&r.RunID, &r.SessionID, &state, &r.Result, &r.Error)
	if errors.Is(err, sql.ErrNoRows) {
		return r, protocol.Errorf(protocol.ErrRunNotFound, "run %s not found", id)
	}
	r.State = protocol.RunState(state)
	return r, err
}

// GetRun reads a run inside the transaction.
func (t *Tx) GetRun(id string) (Run, error) {
	var r Run
	var state string
	err := t.tx.QueryRow(`SELECT run_id, session_id, state, result, error FROM runs WHERE run_id=?`, id).
		Scan(&r.RunID, &r.SessionID, &state, &r.Result, &r.Error)
	if errors.Is(err, sql.ErrNoRows) {
		return r, protocol.Errorf(protocol.ErrRunNotFound, "run %s not found", id)
	}
	r.State = protocol.RunState(state)
	return r, err
}

// ---- requests (questions and permissions) ----

// Request is an open question or permission.
type Request struct {
	ID        string
	Kind      string // question | permission
	SessionID string
	RunID     string
	Payload   json.RawMessage
	Status    string // open | resolved | closed
}

// InsertRequest records a new open request (idempotent on id).
func (t *Tx) InsertRequest(r Request) error {
	_, err := t.tx.Exec(`INSERT OR IGNORE INTO requests (request_id, kind, session_id, run_id, payload, status) VALUES (?,?,?,?,?, 'open')`,
		r.ID, r.Kind, r.SessionID, r.RunID, []byte(r.Payload))
	return err
}

// ResolveRequest atomically moves an open request to resolved. Exactly one
// of concurrent resolve/close calls wins; the loser gets question_closed /
// permission_closed.
func (t *Tx) ResolveRequest(id, kind, resolution string) (Request, error) {
	var r Request
	var payload []byte
	err := t.tx.QueryRow(`UPDATE requests SET status='resolved', resolution=? WHERE request_id=? AND kind=? AND status='open'
		RETURNING request_id, kind, session_id, run_id, payload, status`, resolution, id, kind).
		Scan(&r.ID, &r.Kind, &r.SessionID, &r.RunID, &payload, &r.Status)
	if errors.Is(err, sql.ErrNoRows) {
		code := protocol.ErrQuestionClosed
		if kind == "permission" {
			code = protocol.ErrPermissionClosed
		}
		return r, protocol.Errorf(code, "%s %s is not open (already answered, withdrawn, or unknown)", kind, id)
	}
	r.Payload = payload
	return r, err
}

// CloseRequest marks an open request closed; reports whether it was open.
func (t *Tx) CloseRequest(id, resolution string) (bool, error) {
	res, err := t.tx.Exec(`UPDATE requests SET status='closed', resolution=? WHERE request_id=? AND status='open'`, resolution, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// CloseSessionRequests closes every open request of a session and returns their ids and kinds.
func (t *Tx) CloseSessionRequests(sessionID, resolution string) ([]Request, error) {
	rows, err := t.tx.Query(`UPDATE requests SET status='closed', resolution=? WHERE session_id=? AND status='open' RETURNING request_id, kind`, resolution, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Request
	for rows.Next() {
		var r Request
		if err := rows.Scan(&r.ID, &r.Kind); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// OpenRequests lists open requests of a session.
func (s *Store) OpenRequests(ctx context.Context, sessionID string) ([]Request, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT request_id, kind, session_id, run_id, payload, status FROM requests WHERE session_id=? AND status='open' ORDER BY request_id`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Request
	for rows.Next() {
		var r Request
		var payload []byte
		if err := rows.Scan(&r.ID, &r.Kind, &r.SessionID, &r.RunID, &payload, &r.Status); err != nil {
			return nil, err
		}
		r.Payload = payload
		out = append(out, r)
	}
	return out, rows.Err()
}

// ---- host cursors ----

// HostCursor returns the last applied supervisor instance and sequence.
func (s *Store) HostCursor(ctx context.Context, host string) (instance string, seq int64, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT instance, host_seq FROM host_cursors WHERE host=?`, host).Scan(&instance, &seq)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	return
}

// AdvanceHostCursor stores the cursor; it returns false when seq was already applied.
func (t *Tx) AdvanceHostCursor(host, instance string, seq int64) (bool, error) {
	var curInst string
	var cur int64
	err := t.tx.QueryRow(`SELECT instance, host_seq FROM host_cursors WHERE host=?`, host).Scan(&curInst, &cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if curInst == instance && seq <= cur {
		return false, nil
	}
	_, err = t.tx.Exec(`INSERT INTO host_cursors (host, instance, host_seq) VALUES (?,?,?)
		ON CONFLICT(host) DO UPDATE SET instance=excluded.instance, host_seq=excluded.host_seq`, host, instance, seq)
	return err == nil, err
}

// SetHostInstance resets the cursor for a new supervisor instance.
func (s *Store) SetHostInstance(ctx context.Context, host, instance string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO host_cursors (host, instance, host_seq) VALUES (?,?,0)
		ON CONFLICT(host) DO UPDATE SET instance=excluded.instance, host_seq=0`, host, instance)
	return err
}
