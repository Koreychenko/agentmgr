package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// A database from the first scheduler release gains the worker and prompt
// columns, and a run admitted before the upgrade still reads back.
func TestSchedulerColumnsMigrate(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`DROP TABLE scheduled_results`, `DROP INDEX scheduled_due`, `DROP INDEX scheduled_active`, `DROP TABLE scheduled_runs`,
		`CREATE TABLE scheduled_runs (id TEXT PRIMARY KEY, schedule TEXT NOT NULL REFERENCES schedules(id),
		 nominal INTEGER NOT NULL, due INTEGER NOT NULL, prompt TEXT NOT NULL,
		 custom_prompt INTEGER NOT NULL DEFAULT 0, moved INTEGER NOT NULL DEFAULT 0,
		 state TEXT NOT NULL DEFAULT 'pending', attempt TEXT NOT NULL DEFAULT '', turn TEXT NOT NULL DEFAULT '', UNIQUE(schedule,nominal))`,
		`CREATE TABLE scheduled_results (run TEXT PRIMARY KEY REFERENCES scheduled_runs(id), outcome TEXT NOT NULL,
		 text TEXT NOT NULL, error TEXT NOT NULL, recorded_at TEXT NOT NULL)`,
		`INSERT INTO schedules(id,owner,prompt,run_at,cron,zone,frontier) VALUES('sch','A','p','2020-01-01T00:00:00Z','','',0)`,
		`INSERT INTO scheduled_runs(id,schedule,nominal,due,prompt,state,attempt,turn) VALUES('occ','sch',0,0,'p','admitted','a','old-entry')`,
	} {
		if _, err := st.db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	err = st.InTx(ctx, func(tx *Tx) error {
		r, err := tx.Inflight("A")
		if err != nil || r.RunID != "occ" || r.WorkerSessionID != "" {
			t.Fatalf("pre-upgrade run: %+v (%v)", r, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The receiver that claimed it is gone: settle, never replay.
	if n, err := st.OrphanScheduledRuns(ctx, time.Now()); err != nil || n != 1 {
		t.Fatalf("orphans: %d (%v)", n, err)
	}
	err = st.InTx(ctx, func(tx *Tx) error {
		res, err := tx.ScheduledResult("A", "occ")
		if err != nil || res.Outcome != "ambiguous" || res.Prompt != "p" || res.Agent != protocol.AgentOMP || res.TurnID != "old-entry" || res.ScheduleID != "sch" {
			t.Fatalf("result: %+v (%v)", res, err)
		}
		if r, err := tx.Inflight("A"); err != nil || r.RunID != "" {
			t.Fatalf("still in flight: %+v (%v)", r, err)
		}
		if n, err := tx.TakeNotice("A"); err != nil || n.RunID != "occ" || n.Outcome != "ambiguous" {
			t.Fatalf("notice: %+v (%v)", n, err)
		}
		if n, err := tx.TakeNotice("A"); err != nil || n.RunID != "" {
			t.Fatalf("duplicate notice: %+v (%v)", n, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := st.OrphanScheduledRuns(ctx, time.Now()); err != nil || n != 0 {
		t.Fatalf("settled twice: %d (%v)", n, err)
	}
}

func bindAt(t *testing.T, tx *Tx, owner string, agent protocol.AgentType) {
	t.Helper()
	if err := tx.BindSchedule(owner, protocol.ScheduleBinding{Agent: agent, Cwd: "/work/" + owner}, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func oneShot(t *testing.T, tx *Tx, owner, prompt string, at time.Time) protocol.ScheduledRun {
	t.Helper()
	runAt := at.UTC().Format(time.RFC3339)
	s, err := tx.CreateSchedule(owner, protocol.ScheduleTaskRequest{Prompt: prompt, RunAt: &runAt}, at)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := tx.ScheduledRuns(owner, protocol.ListScheduledRunsRequest{ScheduleID: s.ScheduleID})
	if err != nil || len(runs.Runs) != 1 {
		t.Fatalf("runs: %+v (%v)", runs, err)
	}
	return runs.Runs[0]
}

func TestScheduleBindingIsPrivateAndStable(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "b.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	err = st.InTx(ctx, func(tx *Tx) error {
		for _, a := range []protocol.AgentType{protocol.AgentCline, protocol.AgentHermes, "bogus"} {
			if err := tx.BindSchedule("X", protocol.ScheduleBinding{Agent: a, Cwd: "/w"}, time.Now()); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
				t.Fatalf("%s bound: %v", a, err)
			}
		}
		if err := tx.BindSchedule("X", protocol.ScheduleBinding{Agent: protocol.AgentCodex, Cwd: "rel"}, time.Now()); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
			t.Fatalf("relative cwd: %v", err)
		}
		bindAt(t, tx, "A", protocol.AgentCodex)
		if err := tx.BindSchedule("A", protocol.ScheduleBinding{Agent: protocol.AgentCodex, Cwd: "/moved/../w2", SessionDir: "/s"}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := tx.BindSchedule("A", protocol.ScheduleBinding{Agent: protocol.AgentClaude, Cwd: "/w"}, time.Now()); protocol.CodeOf(err) != protocol.ErrCommandConflict {
			t.Fatalf("harness changed: %v", err)
		}
		b, err := tx.Binding("A")
		if err != nil || b != (protocol.ScheduleBinding{Agent: protocol.AgentCodex, Cwd: "/w2", SessionDir: "/s"}) {
			t.Fatalf("binding: %+v (%v)", b, err)
		}
		if _, err := tx.Binding("B"); err == nil {
			t.Fatal("unbound owner has a binding")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Unbound owners wait; bound owners get one attempt each; a claim is a
// one-way fence even under simultaneous claimers.
func TestClaimNextOnePerOwnerAcrossOwners(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "c.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now()
	err = st.InTx(ctx, func(tx *Tx) error {
		bindAt(t, tx, "A", protocol.AgentClaude)
		bindAt(t, tx, "B", protocol.AgentOpenCode)
		for _, o := range []string{"A", "A", "B", "B", "U"} {
			oneShot(t, tx, o, "p-"+o, now.Add(-time.Minute))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan ScheduledDispatch, 16)
	errs := make(chan error, 16)
	for range 16 {
		go func() {
			var d ScheduledDispatch
			var ok bool
			err := st.InTx(ctx, func(tx *Tx) error {
				var err error
				d, ok, err = tx.ClaimNext(protocol.NewID("attempt"), now)
				return err
			})
			if !ok {
				d = ScheduledDispatch{}
			}
			results <- d
			errs <- err
		}()
	}
	owners := map[string]int{}
	for range 16 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		if d := <-results; d.Owner != "" {
			owners[d.Owner]++
			if d.Run.State != "dispatching" || d.Binding.Cwd != "/work/"+d.Owner {
				t.Fatalf("dispatch: %+v", d)
			}
		}
	}
	if len(owners) != 2 || owners["A"] != 1 || owners["B"] != 1 {
		t.Fatalf("claims: %v", owners)
	}
}

func TestAdmitAndFinishTagEveryHarness(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ids := map[protocol.AgentType]string{
		protocol.AgentOMP:      "0196f1c2-7d3a-7c3e-9f1a-2b3c4d5e6f70",
		protocol.AgentClaude:   "5b9c2f0e-3a4d-4e5f-8a6b-7c8d9e0f1a2b",
		protocol.AgentCodex:    "0197a0b1-c2d3-7e4f-8a5b-6c7d8e9f0a1b",
		protocol.AgentOpenCode: "ses_0123456789abABCDEFGHIJKLMN",
	}
	now := time.Now()
	for agent, native := range ids {
		owner := "owner-" + string(agent)
		err := st.InTx(ctx, func(tx *Tx) error {
			bindAt(t, tx, owner, agent)
			oneShot(t, tx, owner, "work", now.Add(-time.Second))
			d, ok, err := tx.ClaimNext("att-"+string(agent), now)
			if err != nil || !ok || d.Owner != owner {
				t.Fatalf("%s claim: %+v %v %v", agent, d, ok, err)
			}
			for _, bad := range []string{"", "../x", "--resume", native + "x", "0196F1C2-7D3A-7C3E-9F1A-2B3C4D5E6F70"} {
				if _, err := tx.AdmitRun(d.Run.RunID, d.Run.AttemptID, bad); err == nil {
					t.Fatalf("%s admitted %q", agent, bad)
				}
			}
			if _, err := tx.AdmitRun(d.Run.RunID, "other", native); protocol.CodeOf(err) != protocol.ErrCommandConflict {
				t.Fatalf("%s wrong attempt admitted: %v", agent, err)
			}
			r, err := tx.AdmitRun(d.Run.RunID, d.Run.AttemptID, native)
			if err != nil || r.State != "admitted" || r.WorkerSessionID != native || r.TurnID != protocol.WorkerTurn(agent, native) {
				t.Fatalf("%s admit: %+v (%v)", agent, r, err)
			}
			if _, err := tx.AdmitRun(d.Run.RunID, d.Run.AttemptID, native); err != nil {
				t.Fatalf("%s repeated admission: %v", agent, err)
			}
			text := strings.Repeat("é", NoticeTextLimit)
			errText := strings.Repeat("ü", NoticeErrorLimit)
			out, err := tx.FinishScheduledRun(d.Run.RunID, d.Run.AttemptID, protocol.ScheduledReceipt{Outcome: "replied", Text: text, Error: errText, WorkerSessionID: "forged", TurnID: "forged"}, now)
			if err != nil || out.Outcome != "replied" || out.WorkerSessionID != native || out.TurnID != protocol.WorkerTurn(agent, native) {
				t.Fatalf("%s finish: %+v (%v)", agent, out, err)
			}
			if _, err := tx.FinishScheduledRun(d.Run.RunID, d.Run.AttemptID, protocol.ScheduledReceipt{Outcome: "replied", Text: "again"}, now); protocol.CodeOf(err) != protocol.ErrCommandConflict {
				t.Fatalf("%s finished twice: %v", agent, err)
			}
			full, err := tx.ScheduledResult(owner, d.Run.RunID)
			if err != nil || full.Text != text || full.Error != errText || full.Prompt != "work" || full.Agent != agent || full.ScheduleID != d.Run.ScheduleID {
				t.Fatalf("%s result: %+v (%v)", agent, full.Agent, err)
			}
			if n, err := tx.TakeNotice("someone-else"); err != nil || n.RunID != "" {
				t.Fatalf("%s notice leaked: %+v (%v)", agent, n, err)
			}
			n, err := tx.TakeNotice(owner)
			if err != nil || n.RunID != d.Run.RunID || n.WorkerSessionID != native || len(n.Text) > NoticeTextLimit || !strings.HasSuffix(n.Text, "…[truncated]") {
				t.Fatalf("%s notice: %d bytes (%v)", agent, len(n.Text), err)
			}
			// The notice is bounded valid UTF-8, never carries the prompt, and
			// still names the schedule and harness.
			if !utf8.ValidString(n.Text) || len(n.Error) > NoticeErrorLimit || !strings.HasSuffix(n.Error, "…[truncated]") || !utf8.ValidString(n.Error) ||
				n.Prompt != "" || n.ScheduleID != d.Run.ScheduleID || n.Agent != agent || n.AttemptID != d.Run.AttemptID || n.Outcome != "replied" || n.RecordedAt == "" {
				t.Fatalf("%s notice: run %s schedule %s agent %s outcome %s prompt %d bytes error %d bytes", agent, n.RunID, n.ScheduleID, n.Agent, n.Outcome, len(n.Prompt), len(n.Error))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// A worker that fails before reporting its native session cannot be
// attributed: it is recorded without one, and text claims become ambiguous.
func TestFinishWithoutNativeSession(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "f.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now()
	err = st.InTx(ctx, func(tx *Tx) error {
		bindAt(t, tx, "A", protocol.AgentCodex)
		for _, c := range []struct{ in, want string }{{"failed", "failed"}, {"replied", "ambiguous"}, {"weird", "ambiguous"}} {
			oneShot(t, tx, "A", c.in, now.Add(-time.Second))
			d, ok, err := tx.ClaimNext(protocol.NewID("attempt"), now)
			if err != nil || !ok {
				t.Fatalf("claim: %v %v", ok, err)
			}
			out, err := tx.FinishScheduledRun(d.Run.RunID, d.Run.AttemptID, protocol.ScheduledReceipt{Outcome: c.in, Text: "t", Error: "boom"}, now)
			if err != nil || out.Outcome != c.want || out.WorkerSessionID != "" || out.TurnID != "" {
				t.Fatalf("%s: %+v (%v)", c.in, out, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRecurringOverridesSurviveDowntime(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "scheduler.db")
	open := func() *Store {
		st, err := Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	st := open()
	now := time.Date(2026, 3, 7, 10, 0, 0, 0, time.UTC)
	var id string
	do := func(fn func(*Tx) error) {
		t.Helper()
		if err := st.InTx(ctx, fn); err != nil {
			t.Fatal(err)
		}
	}
	do(func(tx *Tx) error {
		s, err := tx.CreateSchedule("A", protocol.ScheduleTaskRequest{Cron: new("0 9 * * *"), Timezone: new("America/New_York"), Prompt: "daily"}, now)
		if err != nil {
			return err
		}
		id = s.ScheduleID
		runs, err := tx.ScheduledRuns("A", protocol.ListScheduledRunsRequest{ScheduleID: id})
		if err != nil {
			return err
		}
		if len(runs.Runs) != 1 || runs.Runs[0].RunAt != "2026-03-07T14:00:00Z" {
			t.Fatalf("first occurrence: %+v", runs)
		}
		prompt, at := "only me", "2026-03-10T00:00:00Z"
		if _, err = tx.ChangeRun("A", runs.Runs[0].RunID, &prompt, nil); err != nil {
			return err
		}
		_, err = tx.ChangeRun("A", runs.Runs[0].RunID, nil, &at)
		return err
	})
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = open()
	now = time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)
	for range 2 {
		if err := st.AdvanceSchedules(ctx, now); err != nil {
			t.Fatal(err)
		}
	}
	var grant protocol.ScheduledRun
	do(func(tx *Tx) error {
		runs, err := tx.ScheduledRuns("A", protocol.ListScheduledRunsRequest{})
		if err != nil {
			return err
		}
		if len(runs.Runs) != 3 || runs.Runs[0].Prompt != "only me" || runs.Runs[0].Occurrence != "2026-03-07T14:00:00Z" || runs.Runs[1].RunAt != "2026-03-09T13:00:00Z" {
			t.Fatalf("wrong recurrence: %+v", runs)
		}
		bindAt(t, tx, "B", protocol.AgentOMP)
		if other, ok, err := tx.ClaimNext("other", now); err != nil || ok {
			t.Fatalf("claimed for an unbound owner: %+v (%v)", other, err)
		}
		bindAt(t, tx, "A", protocol.AgentOMP)
		d, ok, err := tx.ClaimNext("first", now)
		if err != nil {
			return err
		}
		grant = d.Run
		if !ok || d.Owner != "A" || grant.Prompt != "daily" || grant.RunAt != "2026-03-08T13:00:00Z" {
			t.Fatalf("override drifted: %+v", d)
		}
		return nil
	})
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = open()
	defer st.Close()
	do(func(tx *Tx) error {
		r, err := tx.Inflight("A")
		if err != nil {
			return err
		}
		if r != grant {
			t.Fatalf("lost dispatch fence: %+v", r)
		}
		later := now.Add(48 * time.Hour)
		duplicate, ok, err := tx.ClaimNext("second", later)
		if err != nil {
			return err
		}
		if ok {
			t.Fatalf("duplicate or concurrent delivery: %+v", duplicate)
		}
		if _, err := tx.FinishScheduledRun(r.RunID, "wrong", protocol.ScheduledReceipt{Outcome: "ambiguous"}, now); protocol.CodeOf(err) != protocol.ErrCommandConflict {
			t.Fatalf("accepted wrong receipt: %v", err)
		}
		_, err = tx.FinishScheduledRun(r.RunID, r.AttemptID, protocol.ScheduledReceipt{Outcome: "ambiguous"}, now)
		return err
	})
	do(func(tx *Tx) error {
		r, ok, err := tx.ClaimNext("third", now)
		if err != nil {
			return err
		}
		if ok {
			t.Fatalf("ambiguous attempt retried: %+v", r)
		}
		result, err := tx.ScheduledResult("A", grant.RunID)
		if err != nil {
			return err
		}
		if result.Outcome != "ambiguous" || result.Text != "" {
			t.Fatalf("bad receipt: %+v", result)
		}
		return nil
	})
}
