package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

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
		other, err := tx.Claim("B", "other", now)
		if err != nil {
			return err
		}
		if other.RunID != "" {
			t.Fatalf("wrong owner: %+v", other)
		}
		grant, err = tx.Claim("A", "first", now)
		if err != nil {
			return err
		}
		if grant.Prompt != "daily" || grant.RunAt != "2026-03-08T13:00:00Z" {
			t.Fatalf("override drifted: %+v", grant)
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
		duplicate, err := tx.Claim("A", "second", later)
		if err != nil {
			return err
		}
		if duplicate.RunID != "" {
			t.Fatalf("duplicate or concurrent delivery: %+v", duplicate)
		}
		if _, err := tx.Receipt("A", protocol.ScheduledReceipt{RunID: r.RunID, AttemptID: "wrong", Outcome: "ambiguous"}); protocol.CodeOf(err) != protocol.ErrCommandConflict {
			t.Fatalf("accepted wrong receipt: %v", err)
		}
		_, err = tx.Receipt("A", protocol.ScheduledReceipt{RunID: r.RunID, AttemptID: r.AttemptID, Outcome: "ambiguous"})
		return err
	})
	do(func(tx *Tx) error {
		r, err := tx.Claim("A", "third", now)
		if err != nil {
			return err
		}
		if r.RunID != "" {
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
