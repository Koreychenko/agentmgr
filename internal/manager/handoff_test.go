package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

const testNative = "0b5c1a1e-1d2b-4c3d-8e4f-5a6b7c8d9e0f"

// hoHost scripts a supervisor for handoff tests. Each op can be answered
// by a function; by default calls succeed.
type hoHost struct {
	mu    sync.Mutex
	calls []string
	ops   map[string]func(body any, out any) error
}

func (h *hoHost) Call(_ context.Context, op string, body, out any) error {
	h.mu.Lock()
	h.calls = append(h.calls, op)
	fn := h.ops[op]
	h.mu.Unlock()
	if fn != nil {
		return fn(body, out)
	}
	return nil
}

func (h *hoHost) LaunchCommand(args []string) ([]string, error) {
	return append([]string{"agentmgr"}, args...), nil
}

func (h *hoHost) set(op string, fn func(body, out any) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops[op] = fn
}

func (h *hoHost) callsOf() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.calls...)
}

type hoEnv struct {
	t   *testing.T
	svc *Service
	h   *hoHost
	id  string
	gen int64
	seq int64
	mu  sync.Mutex
}

func (e *hoEnv) event(gen int64, typ protocol.EventType, payload any) {
	e.t.Helper()
	e.mu.Lock()
	e.seq++
	n := e.seq
	e.mu.Unlock()
	raw, _ := json.Marshal(payload)
	if err := e.svc.ApplyHostEvent(context.Background(), "local", "inst", link.HostEvent{HostSeq: n, SessionID: e.id,
		Generation: gen, Type: typ, ObservedAt: time.Now(), Payload: raw}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *hoEnv) session() store.Session {
	e.t.Helper()
	ses, err := e.svc.st.GetSession(context.Background(), e.id)
	if err != nil {
		e.t.Fatal(err)
	}
	return ses
}

func (e *hoEnv) status(st link.HandoffStatus) {
	e.h.set(link.OpHandoffStatus, func(_, out any) error { *out.(*link.HandoffStatus) = st; return nil })
}

// newHandoffEnv starts an idle Claude session whose worker (generation 100)
// is ready with native session testNative and finished its first turn.
func newHandoffEnv(t *testing.T) *hoEnv {
	svc, _ := newTestService(t)
	svc.handoffTiming = handoffTiming{releaseWait: 2 * time.Second, returnWait: 2 * time.Second, launchLimit: time.Hour, watch: time.Hour}
	h := &hoHost{ops: map[string]func(any, any) error{}}
	svc.SetHosts(map[string]HostLink{"local": h})
	resp, err := svc.StartSession(context.Background(), protocol.StartSessionRequest{CommandID: "s", AgentType: protocol.AgentClaude,
		Host: "local", Cwd: "/w", Prompt: "p"})
	if err != nil {
		t.Fatal(err)
	}
	e := &hoEnv{t: t, svc: svc, h: h, id: resp.SessionID, gen: 100}
	e.event(e.gen, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: testNative})
	raw, _ := json.Marshal(protocol.RunResultPayload{Result: "ok"})
	if err := svc.ApplyHostEvent(context.Background(), "local", "inst", link.HostEvent{HostSeq: 1000, SessionID: e.id, RunID: resp.RunID,
		Generation: e.gen, Type: protocol.EvRunCompleted, Payload: raw}); err != nil {
		t.Fatal(err)
	}
	e.seq = 1000
	e.status(link.HandoffStatus{Worker: true, WorkerGen: e.gen})
	// The worker exits shortly after it is released.
	h.set(link.OpRelease, func(any, any) error {
		go func() { time.Sleep(20 * time.Millisecond); e.event(e.gen, protocol.EvSessionExited, nil) }()
		e.status(link.HandoffStatus{})
		return nil
	})
	return e
}

func TestHandoffRoundTrip(t *testing.T) {
	e := newHandoffEnv(t)
	ctx := context.Background()
	resp, err := e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Control != protocol.ControlLaunching || len(resp.Launch) == 0 {
		t.Fatalf("take: %+v", resp)
	}
	ses := e.session()
	if ses.Closed || ses.LaunchID == "" || e.h.callsOf()[len(e.h.callsOf())-1] != link.OpHandoffExpect {
		t.Fatalf("after take: closed=%v launch=%q calls=%v", ses.Closed, ses.LaunchID, e.h.callsOf())
	}
	// Nothing is dispatched while the session is handed off.
	if _, err := e.svc.SendMessage(ctx, protocol.SendMessageRequest{CommandID: "m1", SessionID: e.id, Text: "x"}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("send while launching: %v", err)
	}
	e.event(0, protocol.EvHandoffCLIStarted, protocol.HandoffCLIPayload{LaunchID: ses.LaunchID, PID: 42})
	if s := e.session(); s.Control != protocol.ControlManual || s.CLIPID != 42 {
		t.Fatalf("cli started: %+v", s)
	}
	// A late event of the old worker changes nothing.
	e.event(e.gen, protocol.EvRunStarted, nil)
	if s := e.session(); s.Control != protocol.ControlManual || s.Run != protocol.RunCompleted {
		t.Fatalf("stale worker event applied: %+v", s)
	}
	// A second take focuses the running CLI instead of launching another.
	resp, err = e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id})
	if err != nil || resp.Control != protocol.ControlManual || len(resp.Launch) != 0 {
		t.Fatalf("take while manual: %+v %v", resp, err)
	}
	// Return is refused until the CLI's exit is confirmed.
	if _, err := e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("return while manual: %v", err)
	}
	// An exit report of another launch is ignored.
	e.event(0, protocol.EvHandoffCLIExited, protocol.HandoffCLIPayload{LaunchID: "launch_other"})
	if s := e.session(); s.Control != protocol.ControlManual {
		t.Fatalf("foreign launch exit applied: %+v", s)
	}
	code := 0
	e.event(0, protocol.EvHandoffCLIExited, protocol.HandoffCLIPayload{LaunchID: ses.LaunchID, ExitCode: &code})
	if s := e.session(); s.Control != protocol.ControlParked {
		t.Fatalf("cli exited: %+v", s)
	}
	var start link.StartWorker
	e.h.set(link.OpResumeWorker, func(body, _ any) error {
		start = body.(link.StartWorker)
		go func() {
			time.Sleep(20 * time.Millisecond)
			e.event(start.Generation, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: testNative})
		}()
		return nil
	})
	resp, err = e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id})
	if err != nil || resp.Control != protocol.ControlWorker {
		t.Fatalf("return: %+v %v", resp, err)
	}
	if start.Prompt != "" || start.ResumeSessionID != testNative || start.Generation <= e.gen || start.SessionID != e.id {
		t.Fatalf("resume request: %+v", start)
	}
	s := e.session()
	if s.SessionID != e.id || s.Closed || s.Health != protocol.HealthResponsive || s.Run != protocol.RunIdle {
		t.Fatalf("after return: %+v", s)
	}
	// Events of the worker before the takeover stay dropped.
	e.event(e.gen, protocol.EvAgentCrashed, nil)
	if s := e.session(); s.Closed {
		t.Fatal("old-generation crash closed the returned session")
	}
	if _, err := e.svc.SendMessage(ctx, protocol.SendMessageRequest{CommandID: "m2", SessionID: e.id, Text: "x"}); err != nil {
		t.Fatalf("send after return: %v", err)
	}
	// control.changed is journaled for every transition.
	evs, _ := e.svc.Events(ctx, 0, 500)
	var path []protocol.Control
	for _, ev := range evs {
		if ev.Type == protocol.EvControlChanged {
			var p protocol.ControlPayload
			_ = json.Unmarshal(ev.Payload, &p)
			path = append(path, p.Control)
		}
	}
	want := fmt.Sprint([]protocol.Control{"releasing", "parked", "launching", "manual", "parked", "returning", ""})
	if fmt.Sprint(path) != want {
		t.Fatalf("control path %v, want %v", path, want)
	}
}

func TestTakeRefusesBusyOrPending(t *testing.T) {
	e := newHandoffEnv(t)
	ctx := context.Background()
	e.event(e.gen, protocol.EvRunStarted, nil)
	if _, err := e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("take while running: %v", err)
	}
	e.event(e.gen, protocol.EvPermissionRequired, protocol.PermissionPayload{PermissionID: "perm_1", Action: "Bash"})
	if _, err := e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("take with an open permission: %v", err)
	}
	for _, c := range e.h.callsOf() {
		if c == link.OpRelease {
			t.Fatal("a busy session was released")
		}
	}
	if s := e.session(); s.Control != protocol.ControlWorker {
		t.Fatalf("control changed: %q", s.Control)
	}
	// The supervisor's own check refuses too, and nothing changes.
	e2 := newHandoffEnv(t)
	e2.h.set(link.OpRelease, func(any, any) error { return protocol.Errorf(protocol.ErrBusy, "a turn is running") })
	if _, err := e2.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e2.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("take refused by host: %v", err)
	}
	if s := e2.session(); s.Control != protocol.ControlWorker {
		t.Fatalf("control after refusal: %q", s.Control)
	}
}

// Concurrent sends and takes: once the release reaches the host, no send
// follows it, and a send never succeeds after the session left the worker.
func TestConcurrentSendAndTake(t *testing.T) {
	for i := 0; i < 20; i++ {
		e := newHandoffEnv(t)
		ctx := context.Background()
		var wg sync.WaitGroup
		var sendOK, takeOK bool
		var mu sync.Mutex
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, err := e.svc.SendMessage(ctx, protocol.SendMessageRequest{CommandID: "m", SessionID: e.id, Text: "x"})
			mu.Lock()
			sendOK = err == nil
			mu.Unlock()
		}()
		go func() {
			defer wg.Done()
			r, err := e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id})
			mu.Lock()
			takeOK = err == nil && r.Control == protocol.ControlLaunching
			mu.Unlock()
		}()
		wg.Wait()
		if sendOK == takeOK {
			t.Fatalf("round %d: send=%v take=%v; exactly one must win", i, sendOK, takeOK)
		}
		released := false
		for _, c := range e.h.callsOf() {
			if c == link.OpRelease {
				released = true
			}
			if c == link.OpSend && released {
				t.Fatalf("round %d: send dispatched after release: %v", i, e.h.callsOf())
			}
		}
	}
}

func TestUncertainReleaseIsReconciled(t *testing.T) {
	e := newHandoffEnv(t)
	ctx := context.Background()
	e.h.set(link.OpRelease, func(any, any) error { return protocol.Errorf(protocol.ErrHostUnreachable, "link dropped") })
	if _, err := e.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e.id}); err == nil {
		t.Fatal("take succeeded although the release is unknown")
	}
	if s := e.session(); s.Control != protocol.ControlUncertain || s.ControlNote != noteReleaseUnknown {
		t.Fatalf("after lost release: %q %q", s.Control, s.ControlNote)
	}
	if _, err := e.svc.SendMessage(ctx, protocol.SendMessageRequest{CommandID: "m", SessionID: e.id, Text: "x"}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("send while uncertain: %v", err)
	}
	// Host unreachable: still uncertain.
	e.h.set(link.OpHandoffStatus, func(any, any) error { return protocol.Errorf(protocol.ErrHostUnreachable, "down") })
	if r, _ := e.svc.CheckControl(ctx, protocol.HandoffRequest{SessionID: e.id}); r.Control != protocol.ControlUncertain {
		t.Fatalf("check while unreachable: %+v", r)
	}
	// A CLI started by hand on the host keeps it blocked.
	e.status(link.HandoffStatus{Procs: []int{77}})
	if r, _ := e.svc.CheckControl(ctx, protocol.HandoffRequest{SessionID: e.id}); r.Control != protocol.ControlUncertain || r.Note != noteProcRunning {
		t.Fatalf("check with a foreign process: %+v", r)
	}
	// The release did happen and the worker is gone: parked.
	e.status(link.HandoffStatus{})
	if r, _ := e.svc.CheckControl(ctx, protocol.HandoffRequest{SessionID: e.id}); r.Control != protocol.ControlParked {
		t.Fatalf("check with nothing running: %+v", r)
	}
	// Or the release never arrived and the worker still serves: back to it.
	e2 := newHandoffEnv(t)
	e2.h.set(link.OpRelease, func(any, any) error { return protocol.Errorf(protocol.ErrInternal, "timeout") })
	_, _ = e2.svc.TakeControl(ctx, protocol.HandoffRequest{SessionID: e2.id})
	e2.status(link.HandoffStatus{Worker: true, WorkerGen: e2.gen})
	if r, _ := e2.svc.CheckControl(ctx, protocol.HandoffRequest{SessionID: e2.id}); r.Control != protocol.ControlWorker {
		t.Fatalf("check with the worker alive: %+v", r)
	}
}

func takeToManual(t *testing.T, e *hoEnv) store.Session {
	t.Helper()
	if _, err := e.svc.TakeControl(context.Background(), protocol.HandoffRequest{SessionID: e.id}); err != nil {
		t.Fatal(err)
	}
	ses := e.session()
	e.event(0, protocol.EvHandoffCLIStarted, protocol.HandoffCLIPayload{LaunchID: ses.LaunchID, PID: 42})
	return e.session()
}

func TestHostLossAndRestartAreFailClosed(t *testing.T) {
	e := newHandoffEnv(t)
	ctx := context.Background()
	ses := takeToManual(t, e)
	if err := e.svc.HostLost(ctx, "local", time.Now()); err != nil {
		t.Fatal(err)
	}
	if s := e.session(); s.Control != protocol.ControlUncertain || s.ControlNote != noteHostLost {
		t.Fatalf("after host loss: %q %q", s.Control, s.ControlNote)
	}
	e.h.set(link.OpHandoffStatus, func(any, any) error { return protocol.Errorf(protocol.ErrHostUnreachable, "down") })
	if _, err := e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("return while the CLI may run: %v", err)
	}
	for _, c := range e.h.callsOf() {
		if c == link.OpResumeWorker {
			t.Fatal("a worker was started while the host was unreachable")
		}
	}
	// Reconnected: the supervisor restarted (no workers), the launcher re-attached.
	e.status(link.HandoffStatus{LaunchID: ses.LaunchID, CLIPID: 42})
	if err := e.svc.HostRestored(ctx, "local", link.Snapshot{Instance: "new"}, false); err != nil {
		t.Fatal(err)
	}
	if s := e.session(); s.Closed || s.Control != protocol.ControlManual {
		t.Fatalf("after restore: closed=%v control=%q", s.Closed, s.Control)
	}
	// Manager restart: every in-flight handoff is uncertain until reconciled.
	if err := e.svc.RecordHandoffStartup(ctx); err != nil {
		t.Fatal(err)
	}
	if s := e.session(); s.Control != protocol.ControlUncertain || s.ControlNote != noteManagerRestart {
		t.Fatalf("after manager restart: %q", s.Control)
	}
	// Reboot: nothing of the session runs on the host any more.
	e.status(link.HandoffStatus{})
	if err := e.svc.HostRestored(ctx, "local", link.Snapshot{Instance: "rebooted"}, false); err != nil {
		t.Fatal(err)
	}
	if s := e.session(); s.Closed || s.Control != protocol.ControlParked {
		t.Fatalf("after reboot: closed=%v control=%q", s.Closed, s.Control)
	}
}

func TestReturnFailures(t *testing.T) {
	ctx := context.Background()
	e := newHandoffEnv(t)
	ses := takeToManual(t, e)
	e.event(0, protocol.EvHandoffCLIExited, protocol.HandoffCLIPayload{LaunchID: ses.LaunchID})
	// The host finds the CLI still in use: refused, still parked.
	e.h.set(link.OpResumeWorker, func(any, any) error { return protocol.Errorf(protocol.ErrBusy, "other processes use it") })
	if _, err := e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("return refused: %v", err)
	}
	if s := e.session(); s.Control != protocol.ControlParked || s.ControlNote != noteReturnFailed {
		t.Fatalf("after refused return: %q %q", s.Control, s.ControlNote)
	}
	// The worker fails to resume: parked again, the card stays open.
	e.h.set(link.OpResumeWorker, func(body, _ any) error {
		gen := body.(link.StartWorker).Generation
		go func() {
			time.Sleep(20 * time.Millisecond)
			e.event(gen, protocol.EvSessionStartFailed, protocol.FailurePayload{Detail: "No conversation found"})
		}()
		return nil
	})
	if _, err := e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id}); err == nil {
		t.Fatal("failed resume reported as success")
	}
	if s := e.session(); s.Closed || s.Control != protocol.ControlParked {
		t.Fatalf("after failed resume: closed=%v %q", s.Closed, s.Control)
	}
	// A resume reporting another native session is not accepted.
	e.h.set(link.OpResumeWorker, func(body, _ any) error {
		gen := body.(link.StartWorker).Generation
		go func() {
			time.Sleep(20 * time.Millisecond)
			e.event(gen, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: "forked"})
		}()
		return nil
	})
	_, _ = e.svc.ReturnControl(ctx, protocol.HandoffRequest{SessionID: e.id})
	if s := e.session(); s.Control != protocol.ControlUncertain {
		t.Fatalf("after a forked resume: %q", s.Control)
	}
}

func TestResumeOfHandedOffNativeSessionIsRejected(t *testing.T) {
	e := newHandoffEnv(t)
	takeToManual(t, e)
	_, err := e.svc.StartSession(context.Background(), protocol.StartSessionRequest{CommandID: "s2", AgentType: protocol.AgentClaude,
		Host: "local", Cwd: "/w", Prompt: "p", ResumeSessionID: testNative})
	if protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("start_session resuming a handed-off native session: %v", err)
	}
}
