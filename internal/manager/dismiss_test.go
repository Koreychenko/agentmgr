package manager

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// dismissHost answers close_idle and handoff_status like a supervisor.
type dismissHost struct {
	mu        sync.Mutex
	calls     []string
	worker    bool  // a worker runs for the session
	procs     []int // other processes using the native session
	closeErr  error // close_idle refusal
	connected bool
	onClose   func() // after an accepted close_idle
}

func (h *dismissHost) Call(_ context.Context, op string, _ any, out any) error {
	h.mu.Lock()
	h.calls = append(h.calls, op)
	var after func()
	defer func() {
		if after != nil {
			go after()
		}
	}()
	defer h.mu.Unlock()
	switch op {
	case link.OpCloseIdle:
		if h.closeErr != nil {
			return h.closeErr
		}
		after = h.onClose
	case link.OpHandoffStatus:
		*out.(*link.HandoffStatus) = link.HandoffStatus{Instance: "inst", Worker: h.worker, Procs: h.procs}
	}
	return nil
}

func (h *dismissHost) Status() protocol.HostView {
	h.mu.Lock()
	defer h.mu.Unlock()
	return protocol.HostView{Name: "local", Connected: h.connected}
}

func (h *dismissHost) count(op string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.calls {
		if c == op {
			n++
		}
	}
	return n
}

func (h *dismissHost) set(f func(*dismissHost)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f(h)
}

func dismissService(t *testing.T, path string) (*Service, *dismissHost) {
	t.Helper()
	if path == "" {
		path = filepath.Join(t.TempDir(), "m.db")
	}
	st, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := New(st, config.Default(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	h := &dismissHost{worker: true, connected: true}
	svc.SetHosts(map[string]HostLink{"local": h})
	return svc, h
}

// idleSession starts a session whose first turn has ended.
func idleSession(t *testing.T, svc *Service, cmd string) protocol.StartSessionResponse {
	t.Helper()
	a := start(t, svc, cmd, "/w")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: testNative})
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunCompleted, nil)
	return a
}

func listed(t *testing.T, svc *Service, id string) bool {
	t.Helper()
	v, err := svc.Overview(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(v.Sessions, func(s protocol.OverviewSession) bool { return s.SessionID == id })
}

func dismiss(svc *Service, id string) error {
	_, err := svc.DismissSession(context.Background(), protocol.DismissRequest{SessionID: id})
	return err
}

// An idle worker is closed on its supervisor and the card stays until the
// worker's exit is confirmed; the history stays.
func TestDismissIdleWaitsForConfirmedExit(t *testing.T) {
	svc, h := dismissService(t, "")
	a := idleSession(t, svc, "a")
	exit := make(chan struct{})
	h.set(func(h *dismissHost) {
		h.onClose = func() {
			<-exit
			h.set(func(h *dismissHost) { h.worker = false })
			hostEvent(t, svc, a.SessionID, "", protocol.EvSessionExited, protocol.FailurePayload{})
		}
	})
	done := make(chan error, 1)
	go func() { done <- dismiss(svc, a.SessionID) }()
	deadline := time.Now().Add(5 * time.Second)
	for h.count(link.OpCloseIdle) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if !listed(t, svc, a.SessionID) {
		t.Fatal("hidden before the worker's exit was confirmed")
	}
	select {
	case err := <-done:
		t.Fatalf("returned before the exit: %v", err)
	default:
	}
	close(exit)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if listed(t, svc, a.SessionID) {
		t.Fatal("still listed after a confirmed exit")
	}
	all, err := svc.ListSessions(t.Context(), true)
	if err != nil || !slices.ContainsFunc(all, func(s protocol.SessionView) bool { return s.SessionID == a.SessionID && s.Closed }) {
		t.Fatalf("history lost: %v %+v", err, all)
	}
	if err := dismiss(svc, a.SessionID); err != nil {
		t.Fatalf("dismissing again: %v", err)
	}
}

// Without a confirmed exit nothing is hidden, and the error says so.
func TestDismissUnconfirmedExitStaysListed(t *testing.T) {
	svc, _ := dismissService(t, "")
	svc.dismissTimeout = 100 * time.Millisecond
	a := idleSession(t, svc, "a")
	if err := dismiss(svc, a.SessionID); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("unconfirmed exit: %v", err)
	}
	if !listed(t, svc, a.SessionID) {
		t.Fatal("hidden without a confirmed exit")
	}
}

// A crashed session is hidden directly once its supervisor confirms that no
// worker runs; not while it reports one.
func TestDismissCrashed(t *testing.T) {
	svc, h := dismissService(t, "")
	a := idleSession(t, svc, "a")
	hostEvent(t, svc, a.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{})
	if err := dismiss(svc, a.SessionID); protocol.CodeOf(err) != protocol.ErrBusy || !listed(t, svc, a.SessionID) {
		t.Fatalf("supervisor reports a worker: %v", err)
	}
	// No worker, but a leftover or manually resumed process still uses the
	// native session: not over either.
	h.set(func(h *dismissHost) { h.worker, h.procs = false, []int{4242} })
	if err := dismiss(svc, a.SessionID); protocol.CodeOf(err) != protocol.ErrBusy || !listed(t, svc, a.SessionID) {
		t.Fatalf("a process uses the native session: %v", err)
	}
	h.set(func(h *dismissHost) { h.procs = nil })
	if err := dismiss(svc, a.SessionID); err != nil || listed(t, svc, a.SessionID) {
		t.Fatalf("crashed: %v", err)
	}
	if h.count(link.OpCloseIdle) != 0 {
		t.Fatal("a closed session's worker was asked to close")
	}
}

// An unreachable host proves nothing: open or crashed, the card stays.
func TestDismissUnreachableRefused(t *testing.T) {
	svc, h := dismissService(t, "")
	a := idleSession(t, svc, "a")
	b := idleSession(t, svc, "b")
	hostEvent(t, svc, b.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{})
	h.set(func(h *dismissHost) { h.worker, h.connected = false, false })
	for _, id := range []string{a.SessionID, b.SessionID} {
		if err := dismiss(svc, id); protocol.CodeOf(err) != protocol.ErrHostUnreachable || !listed(t, svc, id) {
			t.Fatalf("unreachable host: %v", err)
		}
	}
	// The overview tells the panel, so that it disables the ×, also for the
	// closed (crashed) card.
	ov, err := svc.Overview(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range ov.Sessions {
		if !v.HostLost {
			t.Errorf("%s (closed=%v): host lost not shown", v.SessionID, v.Closed)
		}
	}
	// A lost link recorded on the session, even with the link back up but
	// not yet reconciled, is refused too.
	h.set(func(h *dismissHost) { h.connected = true })
	if err := svc.HostLost(t.Context(), "local", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := dismiss(svc, a.SessionID); protocol.CodeOf(err) != protocol.ErrHostUnreachable {
		t.Fatalf("session marked unreachable: %v", err)
	}
	if h.count(link.OpCloseIdle) != 0 {
		t.Fatal("an unreachable worker was asked to close")
	}
	// A host that left the configuration cannot confirm anything.
	svc.SetHosts(map[string]HostLink{})
	if err := dismiss(svc, b.SessionID); protocol.CodeOf(err) != protocol.ErrHostUnreachable || !listed(t, svc, b.SessionID) {
		t.Fatalf("unknown host: %v", err)
	}
}

// Work in progress, open requests, background work and manual control are
// never targeted; the supervisor's own refusal changes nothing.
func TestDismissRefusesBusySessions(t *testing.T) {
	svc, h := dismissService(t, "")
	running := start(t, svc, "running", "/w")
	hostEvent(t, svc, running.SessionID, running.RunID, protocol.EvSessionReady, nil)
	asking := idleSession(t, svc, "asking")
	hostEvent(t, svc, asking.SessionID, asking.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q1", Text: "?"})
	bg := idleSession(t, svc, "bg")
	hostEvent(t, svc, bg.SessionID, "", protocol.EvBackgroundChanged, protocol.BackgroundPayload{State: protocol.BackgroundUnknown})
	manual := idleSession(t, svc, "manual")
	if _, err := svc.setControl(t.Context(), manual.SessionID, protocol.ControlManual, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{running.SessionID, asking.SessionID, bg.SessionID, manual.SessionID} {
		if err := dismiss(svc, id); protocol.CodeOf(err) != protocol.ErrBusy || !listed(t, svc, id) {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if h.count(link.OpCloseIdle) != 0 {
		t.Fatal("a busy worker was asked to close")
	}
	// The worker started work after the manager's check: the supervisor
	// refuses atomically and the session is unchanged.
	idle := idleSession(t, svc, "idle")
	h.set(func(h *dismissHost) {
		h.closeErr = protocol.Errorf(protocol.ErrBusy, "a turn is running; wait until it ends")
	})
	if err := dismiss(svc, idle.SessionID); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("supervisor refusal: %v", err)
	}
	if ses, _ := svc.st.GetSession(t.Context(), idle.SessionID); ses.Closing || ses.Closed || !listed(t, svc, idle.SessionID) {
		t.Fatalf("a refused close changed the session: %+v", ses)
	}
}

// Dismissal is serialized with dispatch and ownership changes, and is
// re-checked atomically when it is stored.
func TestDismissRaces(t *testing.T) {
	svc, h := dismissService(t, "")
	a := idleSession(t, svc, "a")
	exit := make(chan struct{})
	h.set(func(h *dismissHost) {
		h.onClose = func() {
			<-exit
			h.set(func(h *dismissHost) { h.worker = false })
			hostEvent(t, svc, a.SessionID, "", protocol.EvSessionExited, protocol.FailurePayload{})
		}
	})
	done := make(chan error, 1)
	go func() { done <- dismiss(svc, a.SessionID) }()
	for h.count(link.OpCloseIdle) == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	// A message and a takeover wait for the dismissal (same session lock),
	// then find the session closed.
	sent := make(chan error, 1)
	go func() {
		_, err := svc.SendMessage(context.Background(), protocol.SendMessageRequest{CommandID: "m", SessionID: a.SessionID, Text: "x"})
		sent <- err
	}()
	took := make(chan error, 1)
	go func() {
		_, err := svc.TakeControl(context.Background(), protocol.HandoffRequest{SessionID: a.SessionID})
		took <- err
	}()
	// A new session started meanwhile is unaffected.
	b := idleSession(t, svc, "b")
	select {
	case err := <-sent:
		t.Fatalf("message dispatched during the dismissal: %v", err)
	case err := <-took:
		t.Fatalf("takeover during the dismissal: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(exit)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-sent; protocol.CodeOf(err) != protocol.ErrSessionClosed {
		t.Fatalf("message after the dismissal: %v", err)
	}
	if err := <-took; protocol.CodeOf(err) != protocol.ErrSessionClosed {
		t.Fatalf("takeover after the dismissal: %v", err)
	}
	if listed(t, svc, a.SessionID) || !listed(t, svc, b.SessionID) {
		t.Fatal("wrong cards listed")
	}

	// Ownership that changes without the lock (host events) is re-checked
	// when the dismissal is stored.
	c := idleSession(t, svc, "c")
	hostEvent(t, svc, c.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{})
	if err := svc.st.InTx(t.Context(), func(tx *store.Tx) error {
		ses, err := tx.GetSession(c.SessionID)
		if err != nil {
			return err
		}
		ses.SetControl(protocol.ControlParked, "", "")
		return tx.SaveSession(ses)
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.st.InTx(t.Context(), func(tx *store.Tx) error {
		ok, err := tx.Dismiss(c.SessionID)
		if ok {
			t.Error("dismissed a session no longer worker-controlled")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// Dismissal survives a manager restart and is invisible to nothing else.
func TestDismissPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.db")
	svc, h := dismissService(t, path)
	a := idleSession(t, svc, "a")
	hostEvent(t, svc, a.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{})
	h.set(func(h *dismissHost) { h.worker = false })
	if err := dismiss(svc, a.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := svc.st.Close(); err != nil {
		t.Fatal(err)
	}
	again, _ := dismissService(t, path)
	if listed(t, again, a.SessionID) {
		t.Fatal("dismissal lost across a restart")
	}
	if _, err := again.GetSession(t.Context(), a.SessionID); err != nil {
		t.Fatalf("session record lost: %v", err)
	}
	if _, last, _ := again.st.SequenceBounds(t.Context()); last == 0 {
		t.Fatal("event history lost")
	}
}
