package manager

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

func hostEventGen(t *testing.T, svc *Service, ses, run string, gen int64, typ protocol.EventType, payload any) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	if err := svc.ApplyHostEvent(context.Background(), "local", "inst", link.HostEvent{HostSeq: seq.Add(1), SessionID: ses, RunID: run,
		Generation: gen, Type: typ, ObservedAt: time.Now(), Payload: raw}); err != nil {
		t.Fatal(err)
	}
}

func bgPayload(state protocol.Background, ids ...string) protocol.BackgroundPayload {
	p := protocol.BackgroundPayload{State: state}
	for _, id := range ids {
		p.Tasks = append(p.Tasks, protocol.BackgroundTask{ID: id, Kind: "shell"})
	}
	return p
}

func setContact(t *testing.T, svc *Service, id string, at time.Time) {
	t.Helper()
	if err := svc.st.InTx(t.Context(), func(tx *store.Tx) error {
		s, err := tx.GetSession(id)
		if err != nil {
			return err
		}
		s.LastContactAt = at
		return tx.SaveSession(s)
	}); err != nil {
		t.Fatal(err)
	}
}

func wantBackground(t *testing.T, svc *Service, what string, state protocol.Background, tasks int) protocol.OverviewSession {
	t.Helper()
	s := oneSession(t, svc)
	if s.Background != state || s.BackgroundTasks != tasks {
		t.Fatalf("%s: background %q (%d tasks), want %q (%d): %+v", what, s.Background, s.BackgroundTasks, state, tasks, s)
	}
	return s
}

func TestOverviewBackgroundAcrossTurns(t *testing.T) {
	ctx := t.Context()
	svc, _ := newTestService(t)
	a := start(t, svc, "first", "/private")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, nil)
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "x", "y"))
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunCompleted, protocol.RunResultPayload{Result: "private"})
	s := wantBackground(t, svc, "turn ended, two tasks run", protocol.BackgroundRunning, 2)
	if s.Run != protocol.RunCompleted || s.Stale || len(s.Attention) != 0 {
		t.Fatalf("turn state and background are separate: %+v", s)
	}
	// Another turn starts and ends; the background work is unaffected.
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvRunStarted, nil)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvRunCompleted, nil)
	wantBackground(t, svc, "after another turn", protocol.BackgroundRunning, 2)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "y"))
	wantBackground(t, svc, "one task ended", protocol.BackgroundRunning, 1)

	// Quiet is not stale and does not end known background work.
	setContact(t, svc, a.SessionID, time.Now().Add(-time.Hour))
	if s := wantBackground(t, svc, "quiet", protocol.BackgroundRunning, 1); s.Stale || !s.Quiet {
		t.Fatalf("quiet session: %+v", s)
	}
	// Observation lost: never shown as running.
	if err := svc.HostLost(ctx, "local", time.Now()); err != nil {
		t.Fatal(err)
	}
	if s := wantBackground(t, svc, "host lost", protocol.BackgroundUnknown, 0); !s.Stale || s.Quiet {
		t.Fatalf("lost: %+v", s)
	}
	if err := svc.HostRestored(ctx, "local", link.Snapshot{Workers: []link.WorkerSnapshot{{SessionID: a.SessionID, Generation: 1}}}, true); err != nil {
		t.Fatal(err)
	}
	wantBackground(t, svc, "link restored", protocol.BackgroundRunning, 1)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundNone))
	wantBackground(t, svc, "all ended", "", 0)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundUnknown))
	wantBackground(t, svc, "unknown", protocol.BackgroundUnknown, 0)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvBackgroundChanged, map[string]any{"state": 5})
	wantBackground(t, svc, "unreadable report", protocol.BackgroundUnknown, 0)
	hostEvent(t, svc, a.SessionID, "run_2", protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "z"))

	// A worker exit ends it.
	hostEvent(t, svc, a.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{})
	if s := wantBackground(t, svc, "crashed", "", 0); !s.Closed {
		t.Fatalf("crash: %+v", s)
	}
}

// A new worker incarnation never inherits the previous one's background
// work, and a late report of the old one is dropped.
func TestOverviewBackgroundPerGeneration(t *testing.T) {
	svc, _ := newTestService(t)
	a := start(t, svc, "first", "/private")
	hostEventGen(t, svc, a.SessionID, a.RunID, 1, protocol.EvSessionReady, nil)
	hostEventGen(t, svc, a.SessionID, a.RunID, 1, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "x"))
	wantBackground(t, svc, "generation 1", protocol.BackgroundRunning, 1)
	hostEventGen(t, svc, a.SessionID, "", 2, protocol.EvSessionReady, nil)
	wantBackground(t, svc, "generation 2 ready", "", 0)
	hostEventGen(t, svc, a.SessionID, a.RunID, 1, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "x", "late"))
	wantBackground(t, svc, "late report of generation 1", "", 0)
	hostEventGen(t, svc, a.SessionID, "", 2, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "n"))
	wantBackground(t, svc, "generation 2", protocol.BackgroundRunning, 1)
	// A worker that is starting (e.g. returning after a handoff) shows nothing.
	if err := svc.st.InTx(t.Context(), func(tx *store.Tx) error {
		s, err := tx.GetSession(a.SessionID)
		if err != nil {
			return err
		}
		s.Health = protocol.HealthStarting
		return tx.SaveSession(s)
	}); err != nil {
		t.Fatal(err)
	}
	wantBackground(t, svc, "starting", "", 0)
}

// Background work is shown only for a worker-controlled session.
func TestShownBackground(t *testing.T) {
	R, U := protocol.BackgroundRunning, protocol.BackgroundUnknown
	for _, c := range []struct {
		in      protocol.Background
		closed  bool
		control protocol.Control
		health  protocol.Health
		want    protocol.Background
	}{
		{R, false, "", protocol.HealthResponsive, R},
		{R, false, "", protocol.HealthUnresponsive, R},
		{U, false, "", protocol.HealthResponsive, U},
		{protocol.BackgroundNone, false, "", protocol.HealthResponsive, ""},
		{R, false, "", protocol.HealthUnreachable, U},
		{protocol.BackgroundNone, false, "", protocol.HealthUnreachable, ""},
		{R, true, "", protocol.HealthResponsive, ""},
		{R, false, protocol.ControlReleasing, protocol.HealthResponsive, ""},
		{R, false, protocol.ControlManual, protocol.HealthExited, ""},
		{R, false, "", protocol.HealthExited, ""},
		{R, false, "", protocol.HealthCrashed, ""},
		{R, false, "", protocol.HealthStarting, ""},
	} {
		if got := shownBackground(c.in, c.closed, c.control, c.health); got != c.want {
			t.Errorf("%+v: got %q", c, got)
		}
	}
}

// Takeover never interrupts background work.
func TestTakeableWaitsForBackground(t *testing.T) {
	ctx := t.Context()
	svc, _ := newTestService(t)
	a := start(t, svc, "first", "/private")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: testNative})
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunCompleted, nil)
	ses, err := svc.st.GetSession(ctx, a.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.takeable(ctx, ses); err != nil {
		t.Fatalf("idle session: %v", err)
	}
	for _, state := range []protocol.Background{protocol.BackgroundRunning, protocol.BackgroundUnknown} {
		hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvBackgroundChanged, bgPayload(state, "x"))
		if err := svc.takeable(ctx, ses); protocol.CodeOf(err) != protocol.ErrBusy {
			t.Fatalf("take with %s background work: %v", state, err)
		}
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundNone))
	if err := svc.takeable(ctx, ses); err != nil {
		t.Fatalf("after background ended: %v", err)
	}
}

// The live stream: quiet does not make a session stale, and a background
// change is pushed although it is not a journal event.
func TestOverviewStreamBackgroundAndQuiet(t *testing.T) {
	svc, _ := newTestService(t)
	svc.overviewTiming = overviewTiming{recheck: 10 * time.Millisecond, heartbeat: time.Hour, coalesce: time.Millisecond}
	a := start(t, svc, "first", "/private")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, nil)
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunCompleted, nil)
	setContact(t, svc, a.SessionID, time.Now().Add(-time.Hour))
	_, before, _ := svc.st.SequenceBounds(t.Context())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	snaps := make(chan protocol.Overview, 16)
	go func() {
		_ = svc.WatchOverview(ctx, func(v protocol.Overview) error { snaps <- v; return nil }, func(time.Time) error { return nil })
	}()
	next := func() protocol.OverviewSession {
		select {
		case v := <-snaps:
			return v.Sessions[0]
		case <-time.After(5 * time.Second):
			t.Fatal("no snapshot")
		}
		return protocol.OverviewSession{}
	}
	if s := next(); s.Stale || !s.Quiet || s.Background != "" {
		t.Fatalf("quiet idle: %+v", s)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvBackgroundChanged, bgPayload(protocol.BackgroundRunning, "x"))
	if s := next(); s.Background != protocol.BackgroundRunning || s.BackgroundTasks != 1 || s.Stale || s.Quiet {
		t.Fatalf("background pushed: %+v", s)
	}
	if _, after, _ := svc.st.SequenceBounds(t.Context()); after != before {
		t.Fatalf("background changes are not journal events (%d -> %d)", before, after)
	}
	if !slices.Contains([]protocol.Background{protocol.BackgroundRunning}, oneSession(t, svc).Background) {
		t.Fatal("overview disagrees with the stream")
	}
}
