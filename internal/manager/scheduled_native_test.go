package manager

import (
	"context"
	"errors"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// fakeNative is a scripted adapter.Worker: its events are queued up front and
// the channel closes on Close or Kill (or never, with holdOpen).
type fakeNative struct {
	ev       chan adapter.Event
	holdOpen bool // Close does not end the process; only SIGKILL does

	mu          sync.Mutex
	once        sync.Once
	interrupts  int
	closes      int
	kills       []syscall.Signal
	onInterrupt func()
}

// stats reads the recorded calls under the lock.
func (f *fakeNative) stats() (interrupts, closes int, kills []syscall.Signal) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.interrupts, f.closes, append([]syscall.Signal(nil), f.kills...)
}

func newFakeNative(evs ...adapter.Event) *fakeNative {
	f := &fakeNative{ev: make(chan adapter.Event, 64)}
	for _, e := range evs {
		f.ev <- e
	}
	return f
}

func (f *fakeNative) end()                         { f.once.Do(func() { close(f.ev) }) }
func (f *fakeNative) PID() int                     { return 1 }
func (f *fakeNative) Events() <-chan adapter.Event { return f.ev }
func (f *fakeNative) Send(context.Context, string, protocol.DeliveryPolicy) error {
	return errors.New("no follow-ups for scheduled workers")
}
func (f *fakeNative) Probe(context.Context) error { return adapter.ErrUnsupported }
func (f *fakeNative) Interrupt(context.Context) error {
	f.mu.Lock()
	f.interrupts++
	fn := f.onInterrupt
	f.mu.Unlock()
	if fn != nil {
		fn()
	}
	return nil
}
func (f *fakeNative) Close() error {
	f.mu.Lock()
	f.closes++
	f.mu.Unlock()
	if !f.holdOpen {
		f.end()
	}
	return nil
}
func (f *fakeNative) Kill(sig syscall.Signal) {
	f.mu.Lock()
	f.kills = append(f.kills, sig)
	f.mu.Unlock()
	if sig == syscall.SIGKILL {
		f.end()
	}
}
func (f *fakeNative) Exit() adapter.ExitStatus {
	c := 2
	return adapter.ExitStatus{Code: &c, Stderr: "provider exploded\n"}
}
func (f *fakeNative) Capabilities() map[string]protocol.Capability { return nil }

type nativeRig struct {
	spec     adapter.StartSpec
	admitted []string
	starts   int
}

// useFakeStarter makes the native harnesses admit id, then return w or startErr.
func useFakeStarter(t *testing.T, rig *nativeRig, id string, w adapter.Worker, startErr error) {
	t.Helper()
	old := scheduledNativeStarter
	t.Cleanup(func() { scheduledNativeStarter = old })
	scheduledNativeStarter = func(_ config.Config, agent protocol.AgentType) (adapter.Starter, error) {
		if agent != protocol.AgentClaude && agent != protocol.AgentCodex && agent != protocol.AgentOpenCode {
			return old(config.Config{}, agent)
		}
		return func(_ context.Context, spec adapter.StartSpec) (adapter.Worker, error) {
			rig.starts++
			rig.spec = spec
			if err := spec.Admit(id); err != nil {
				return nil, err
			}
			if startErr != nil {
				return nil, startErr
			}
			return w, nil
		}, nil
	}
}

func nativeCfg() config.Config {
	cfg := config.Default()
	cfg.Timeouts.PhaseNoProgress = config.Duration(time.Second)
	cfg.Timeouts.ToolDeadline = config.Duration(time.Second)
	cfg.Timeouts.CloseGrace = config.Duration(100 * time.Millisecond)
	return cfg
}

func nativeRun() protocol.ScheduledRun {
	return protocol.ScheduledRun{RunID: "run1", ScheduleID: "sch1", AttemptID: "att1", Prompt: "summarise the logs"}
}

func runNative(t *testing.T, ctx context.Context, agent protocol.AgentType, rig *nativeRig) protocol.ScheduledReceipt {
	t.Helper()
	binding := protocol.ScheduleBinding{Agent: agent, Cwd: t.TempDir()}
	return runScheduledNative(ctx, nativeCfg(), binding, nativeRun(), "", func(id string) error {
		rig.admitted = append(rig.admitted, id)
		return nil
	})
}

func TestScheduledNativeRepliesForEachHarness(t *testing.T) {
	for _, agent := range []protocol.AgentType{protocol.AgentClaude, protocol.AgentCodex, protocol.AgentOpenCode} {
		t.Run(string(agent), func(t *testing.T) {
			rig := &nativeRig{}
			w := newFakeNative(
				adapter.Event{Kind: adapter.Ready, NativeSessionID: "native-1"},
				adapter.Event{Kind: adapter.Progress},
				adapter.Event{Kind: adapter.RunCompleted, Text: "all good"},
			)
			useFakeStarter(t, rig, "native-1", w, nil)
			r := runNative(t, context.Background(), agent, rig)
			if r.Outcome != "replied" || r.Text != "all good" || r.Error != "" {
				t.Fatalf("receipt = %+v", r)
			}
			if r.WorkerSessionID != "native-1" || r.RunID != "run1" || r.AttemptID != "att1" {
				t.Fatalf("receipt ids = %+v", r)
			}
			if strings.Join(rig.admitted, ",") != "native-1" || rig.starts != 1 {
				t.Fatalf("admitted %v in %d start(s)", rig.admitted, rig.starts)
			}
			s := rig.spec
			if !s.Scheduled || s.ResumeSessionID != "" || s.SessionID != "" || s.SupervisorSocket != "" || s.SelfBinary != "" ||
				s.ScheduledRunID != "run1" {
				t.Fatalf("spec is not an isolated scheduled start: %+v", s)
			}
			if !strings.Contains(s.Prompt, "summarise the logs") || !strings.Contains(s.Prompt, "run run1 · attempt att1") {
				t.Fatalf("prompt = %q", s.Prompt)
			}
			if _, closes, kills := w.stats(); closes == 0 || len(kills) == 0 || kills[len(kills)-1] != syscall.SIGKILL {
				t.Fatalf("worker not stopped: closes=%d kills=%v", closes, kills)
			}
		})
	}
}

func TestScheduledNativeDeniesPermissionsAndClosesQuestions(t *testing.T) {
	rig := &nativeRig{}
	var replies []adapter.Reply
	rec := func(r adapter.Reply) error { replies = append(replies, r); return nil }
	w := newFakeNative(
		adapter.Event{Kind: adapter.Permission, NativeID: "p1", Action: "rm -rf /", Respond: rec},
		adapter.Event{Kind: adapter.Question, NativeID: "q1", Text: "which?", Respond: rec},
		adapter.Event{Kind: adapter.RunCompleted},
	)
	useFakeStarter(t, rig, "n", w, nil)
	r := runNative(t, context.Background(), protocol.AgentCodex, rig)
	if len(replies) != 2 || replies[0].Allow || replies[0].Cancel || !replies[1].Cancel {
		t.Fatalf("replies = %+v", replies)
	}
	if r.Outcome != "no_text" || !strings.Contains(r.Error, "1 permission request(s) denied, 1 question(s) closed") {
		t.Fatalf("receipt = %+v", r)
	}
}

func TestScheduledNativeFailureOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		evs     []adapter.Event
		outcome string
		errSub  string
	}{
		{"run failed", []adapter.Event{{Kind: adapter.RunFailed, Text: "provider auth"}}, "failed", "provider auth"},
		{"cancelled by agent", []adapter.Event{{Kind: adapter.RunCancelled, Text: "partial"}}, "interrupted", "cancelled"},
		{"wrong session", []adapter.Event{{Kind: adapter.Ready, NativeSessionID: "other"}}, "failed", "different native session"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rig := &nativeRig{}
			w := newFakeNative(c.evs...)
			useFakeStarter(t, rig, "n", w, nil)
			r := runNative(t, context.Background(), protocol.AgentClaude, rig)
			if r.Outcome != c.outcome || !strings.Contains(r.Error, c.errSub) || r.WorkerSessionID != "n" {
				t.Fatalf("receipt = %+v", r)
			}
		})
	}
	t.Run("exit without result", func(t *testing.T) {
		rig := &nativeRig{}
		w := newFakeNative(adapter.Event{Kind: adapter.Progress})
		w.end()
		useFakeStarter(t, rig, "n", w, nil)
		r := runNative(t, context.Background(), protocol.AgentOpenCode, rig)
		if r.Outcome != "failed" || !strings.Contains(r.Error, "exited with code 2") || !strings.Contains(r.Error, "provider exploded") {
			t.Fatalf("receipt = %+v", r)
		}
	})
}

func TestScheduledNativeAdmissionAndStartFailures(t *testing.T) {
	t.Run("admission refused", func(t *testing.T) {
		rig := &nativeRig{}
		useFakeStarter(t, rig, "n", newFakeNative(), nil)
		binding := protocol.ScheduleBinding{Agent: protocol.AgentClaude, Cwd: t.TempDir()}
		r := runScheduledNative(context.Background(), nativeCfg(), binding, nativeRun(), "", func(string) error { return errors.New("db closed") })
		if r.Outcome != "failed" || !strings.HasPrefix(r.Error, "worker not started") || !strings.Contains(r.Error, "db closed") || r.WorkerSessionID != "" {
			t.Fatalf("receipt = %+v", r)
		}
	})
	t.Run("start fails after admission", func(t *testing.T) {
		rig := &nativeRig{}
		useFakeStarter(t, rig, "n", nil, errors.New("turn/start: timeout"))
		r := runNative(t, context.Background(), protocol.AgentCodex, rig)
		if r.Outcome != "failed" || r.WorkerSessionID != "n" || !strings.Contains(r.Error, "while starting") || rig.starts != 1 {
			t.Fatalf("receipt = %+v (starts %d)", r, rig.starts)
		}
	})
	t.Run("no harness for agent", func(t *testing.T) {
		rig := &nativeRig{}
		useFakeStarter(t, rig, "n", newFakeNative(), nil)
		for _, a := range []protocol.AgentType{protocol.AgentCline, protocol.AgentHermes, protocol.AgentOMP} {
			r := runNative(t, context.Background(), a, rig)
			if r.Outcome != "failed" || !strings.HasPrefix(r.Error, "worker not started") || len(rig.admitted) != 0 {
				t.Fatalf("%s: receipt = %+v admitted %v", a, r, rig.admitted)
			}
		}
	})
	t.Run("bad cwd", func(t *testing.T) {
		rig := &nativeRig{}
		useFakeStarter(t, rig, "n", newFakeNative(), nil)
		for _, cwd := range []string{"relative/dir", "/nonexistent/agentmgr/dir"} {
			r := runScheduledNative(context.Background(), nativeCfg(), protocol.ScheduleBinding{Agent: protocol.AgentClaude, Cwd: cwd},
				nativeRun(), "", func(string) error { t.Fatal("admitted"); return nil })
			if r.Outcome != "failed" || rig.starts != 0 {
				t.Fatalf("%s: receipt = %+v", cwd, r)
			}
		}
	})
}

func TestScheduledNativeShutdownAndIdle(t *testing.T) {
	t.Run("daemon stops", func(t *testing.T) {
		rig := &nativeRig{}
		w := newFakeNative(adapter.Event{Kind: adapter.Ready, NativeSessionID: "n"})
		w.onInterrupt = func() { w.ev <- adapter.Event{Kind: adapter.RunCancelled, Text: "half done"} }
		useFakeStarter(t, rig, "n", w, nil)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, cancel)
		r := runNative(t, ctx, protocol.AgentClaude, rig)
		if n, _, _ := w.stats(); r.Outcome != "interrupted" || !strings.Contains(r.Error, "daemon stopped") || r.Text != "half done" || n != 1 {
			t.Fatalf("receipt = %+v interrupts=%d", r, n)
		}
	})
	t.Run("no progress, close ignored", func(t *testing.T) {
		rig := &nativeRig{}
		w := newFakeNative(adapter.Event{Kind: adapter.Ready, NativeSessionID: "n"})
		w.holdOpen = true
		useFakeStarter(t, rig, "n", w, nil)
		r := runNative(t, context.Background(), protocol.AgentOpenCode, rig)
		if r.Outcome != "failed" || !strings.Contains(r.Error, "no progress") {
			t.Fatalf("receipt = %+v", r)
		}
		if n, closes, kills := w.stats(); n != 1 || closes != 1 || len(kills) < 2 || kills[0] != syscall.SIGTERM {
			t.Fatalf("stop sequence: interrupts=%d closes=%d kills=%v", n, closes, kills)
		}
	})
}

func TestNativeWorkerPromptHasNoCredential(t *testing.T) {
	p := nativeWorkerPrompt(nativeRun())
	if !strings.HasPrefix(p, "[agentmgr scheduled task · schedule sch1 · run run1 · attempt att1]\nsummarise the logs") {
		t.Fatalf("prompt = %q", p)
	}
}
