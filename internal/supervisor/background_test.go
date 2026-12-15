package supervisor

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// chanWorker is a worker whose events the test sends.
type chanWorker struct {
	ch   chan adapter.Event
	done chan struct{}
}

func newChanWorker() *chanWorker {
	return &chanWorker{ch: make(chan adapter.Event), done: make(chan struct{})}
}

func (w *chanWorker) PID() int                     { return 0 }
func (w *chanWorker) Events() <-chan adapter.Event { return w.ch }
func (w *chanWorker) Exit() adapter.ExitStatus     { <-w.done; c := 0; return adapter.ExitStatus{Code: &c} }
func (w *chanWorker) Kill(syscall.Signal)          {}
func (w *chanWorker) Close() error                 { return nil }
func (w *chanWorker) Capabilities() map[string]protocol.Capability {
	return map[string]protocol.Capability{"interrupt": protocol.CapSupported}
}
func (w *chanWorker) Send(context.Context, string, protocol.DeliveryPolicy) error { return nil }
func (w *chanWorker) Interrupt(context.Context) error                             { return nil }
func (w *chanWorker) Probe(context.Context) error                                 { return nil }

// backgroundEvents lists the background.changed events in the journal.
func backgroundEvents(s *Supervisor) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, ev := range s.journal {
		if ev.Type != protocol.EvBackgroundChanged {
			continue
		}
		var p protocol.BackgroundPayload
		_ = json.Unmarshal(ev.Payload, &p)
		x := string(p.State)
		for _, t := range p.Tasks {
			x += " " + t.ID
		}
		if p.Turn {
			x += " +turn"
		}
		out = append(out, fmt.Sprintf("g%d:%s", ev.Generation, x))
	}
	return out
}

func bg(state protocol.Background, ids ...string) adapter.Event {
	p := &protocol.BackgroundPayload{State: state}
	for _, id := range ids {
		p.Tasks = append(p.Tasks, protocol.BackgroundTask{ID: id, Kind: "shell"})
	}
	return adapter.Event{Kind: adapter.Background, Background: p}
}

// Background work outlives turns, a turn the agent starts by itself counts
// as background work, and release (takeover) waits for both to end.
func TestBackgroundAcrossTurnsAndRelease(t *testing.T) {
	s, ws := testSupervisor(t)
	w := newChanWorker()
	ws.agentType, ws.w = protocol.AgentClaude, w
	s.SetInteractive(protocol.AgentClaude, func(string) (string, []string) { return "claude", nil })
	pumped := make(chan struct{})
	go func() { s.pump(ws); close(pumped) }()
	send := func(evs ...adapter.Event) {
		for _, ev := range evs {
			w.ch <- ev
		}
	}
	// The pump takes the next event only after handling the previous one,
	// so one more event means everything before it was handled.
	settle := func() { send(adapter.Event{Kind: adapter.Progress}) }
	release := func() error {
		settle()
		ws.mu.Lock()
		closing := ws.closing
		ws.mu.Unlock()
		if closing {
			t.Fatal("a refused release changed the worker")
		}
		return s.release("ses_1")
	}

	send(adapter.Event{Kind: adapter.Ready, NativeSessionID: hoNative},
		adapter.Event{Kind: adapter.TurnStarted}, // the controller's turn
		bg(protocol.BackgroundRunning, "a"), bg(protocol.BackgroundRunning, "a", "b"),
		adapter.Event{Kind: adapter.RunCompleted})
	if err := release(); protocol.CodeOf(err) != protocol.ErrBusy || !strings.Contains(err.Error(), "background") {
		t.Fatalf("release with background work: %v", err)
	}
	// One task ending does not hide the other; a duplicate report is not sent again.
	send(bg(protocol.BackgroundRunning, "b"), bg(protocol.BackgroundRunning, "b"))
	if err := release(); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release with one task left: %v", err)
	}
	// b ends outside a turn: the agent announces a turn of its own before
	// the level drops, so it never looks idle in between, then takes it.
	send(adapter.Event{Kind: adapter.TurnExpected}, bg(protocol.BackgroundNone))
	if err := release(); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release before the agent's own turn starts: %v", err)
	}
	send(adapter.Event{Kind: adapter.TurnStarted})
	if err := release(); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release during the agent's own turn: %v", err)
	}
	send(adapter.Event{Kind: adapter.RunCompleted}, bg(protocol.BackgroundUnknown))
	if err := release(); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release with unknown background work: %v", err)
	}
	send(bg(protocol.BackgroundNone))
	if err := release(); err != nil {
		t.Fatalf("release once everything ended: %v", err)
	}
	close(w.ch)
	close(w.done)
	<-pumped
	want := []string{"g1:running a", "g1:running a b", "g1:running b", "g1:running b +turn", "g1:running +turn", "g1:none", "g1:unknown", "g1:none"}
	if got := backgroundEvents(s); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("background events\n got %q\nwant %q", got, want)
	}
}

// A message queued during the agent's own turn joins it: the turn's result
// ends both, and the turn is the controller's from then on.
func TestSelfTurnJoinedByControllerMessage(t *testing.T) {
	s, ws := testSupervisor(t)
	w := newChanWorker()
	ws.agentType, ws.w, ws.run = protocol.AgentClaude, w, protocol.RunCompleted
	pumped := make(chan struct{})
	go func() { s.pump(ws); close(pumped) }()
	w.ch <- adapter.Event{Kind: adapter.Ready}
	w.ch <- adapter.Event{Kind: adapter.TurnStarted}
	w.ch <- adapter.Event{Kind: adapter.Progress}
	if err := s.send(context.Background(), link.SendInput{SessionID: "ses_1", RunID: "run_2", Text: "more"}); err != nil {
		t.Fatal(err)
	}
	w.ch <- adapter.Event{Kind: adapter.RunCompleted}
	w.ch <- adapter.Event{Kind: adapter.Progress}
	ws.mu.Lock()
	run, self, runID := ws.run, ws.selfTurn, ws.runID
	ws.mu.Unlock()
	if run != protocol.RunCompleted || self || runID != "run_2" {
		t.Fatalf("after the joined turn: run=%s self=%v run_id=%s", run, self, runID)
	}
	close(w.ch)
	close(w.done)
	<-pumped
	if got := backgroundEvents(s); fmt.Sprint(got) != fmt.Sprint([]string{"g1:running +turn", "g1:none"}) {
		t.Fatalf("background events %q", got)
	}
}

// An announced turn that never starts stops counting after followUpWait.
func TestAnnouncedTurnExpires(t *testing.T) {
	s, ws := testSupervisor(t)
	w := newChanWorker()
	ws.agentType, ws.w, ws.run = protocol.AgentClaude, w, protocol.RunCompleted
	s.SetInteractive(protocol.AgentClaude, func(string) (string, []string) { return "claude", nil })
	pumped := make(chan struct{})
	go func() { s.pump(ws); close(pumped) }()
	w.ch <- adapter.Event{Kind: adapter.Ready}
	w.ch <- adapter.Event{Kind: adapter.TurnExpected}
	w.ch <- adapter.Event{Kind: adapter.Progress}
	ws.mu.Lock()
	ready := ws.ready
	ws.mu.Unlock()
	if !ready {
		t.Fatal("not ready")
	}
	if err := s.release("ses_1"); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release while a turn is announced: %v", err)
	}
	ws.mu.Lock()
	ws.turnDue = ws.turnDue.Add(-followUpWait)
	ws.mu.Unlock()
	s.syncBackground(ws) // what the watchdog does every second
	if err := s.release("ses_1"); err != nil {
		t.Fatalf("release after the announced turn expired: %v", err)
	}
	close(w.ch)
	close(w.done)
	<-pumped
	if got := backgroundEvents(s); fmt.Sprint(got) != fmt.Sprint([]string{"g1:running +turn", "g1:none"}) {
		t.Fatalf("background events %q", got)
	}
}

// A message with reject_if_busy is refused during a turn the agent started
// by itself, and a controller turn is never taken for one of the agent's
// own, even when its init reaches the pump before Send returns.
func TestSendDuringOwnTurn(t *testing.T) {
	s, ws := testSupervisor(t)
	w := newChanWorker()
	ws.agentType, ws.w, ws.run = protocol.AgentClaude, w, protocol.RunCompleted
	pumped := make(chan struct{})
	go func() { s.pump(ws); close(pumped) }()
	w.ch <- adapter.Event{Kind: adapter.Ready}
	w.ch <- adapter.Event{Kind: adapter.TurnExpected}
	w.ch <- adapter.Event{Kind: adapter.Progress}
	err := s.send(context.Background(), link.SendInput{SessionID: "ses_1", RunID: "run_2", Text: "x", Delivery: protocol.DeliverRejectIfBusy})
	if protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("reject_if_busy during an announced own turn: %v", err)
	}
	w.ch <- adapter.Event{Kind: adapter.RunCompleted} // the own turn ended
	w.ch <- adapter.Event{Kind: adapter.Progress}
	// Send blocks; the turn's init is handled before it returns.
	sw := &blockingSend{chanWorker: w, release: make(chan struct{}), entered: make(chan struct{})}
	ws.mu.Lock()
	ws.w = sw
	ws.mu.Unlock()
	done := make(chan error)
	go func() {
		done <- s.send(context.Background(), link.SendInput{SessionID: "ses_1", RunID: "run_3", Text: "y"})
	}()
	<-sw.entered
	w.ch <- adapter.Event{Kind: adapter.TurnStarted}
	w.ch <- adapter.Event{Kind: adapter.Progress}
	close(sw.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	ws.mu.Lock()
	self := ws.selfTurn
	ws.mu.Unlock()
	if self {
		t.Fatal("the controller's turn was taken for the agent's own")
	}
	close(w.ch)
	close(w.done)
	<-pumped
}

type blockingSend struct {
	*chanWorker
	release chan struct{}
	entered chan struct{}
}

func (b *blockingSend) Send(context.Context, string, protocol.DeliveryPolicy) error {
	close(b.entered)
	<-b.release
	return nil
}
