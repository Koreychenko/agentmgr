package supervisor

import (
	"context"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const hoNative = "5f239841-847c-4e78-adeb-48a3987dfa21"

func handoffSupervisor(t *testing.T) *Supervisor {
	s, _ := testSupervisor(t)
	delete(s.workers, "ses_1")
	s.SetInteractive(protocol.AgentClaude, func(id string) (string, []string) { return "sleep", []string{"30"} })
	s.procs = func(string) []int { return nil }
	s.starters = map[protocol.AgentType]adapter.Starter{
		protocol.AgentClaude: func(context.Context, adapter.StartSpec) (adapter.Worker, error) { return nil, context.Canceled },
	}
	return s
}

func lastEvent(s *Supervisor) link.HostEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journal[len(s.journal)-1]
}

func TestReleaseRefusesActiveWork(t *testing.T) {
	s, ws := testSupervisor(t)
	ws.agentType, ws.ready = protocol.AgentClaude, true
	ws.w = &stubWorker{}
	s.SetInteractive(protocol.AgentClaude, func(string) (string, []string) { return "claude", nil })
	if err := s.release("ses_1"); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release while running: %v", err)
	}
	ws.run = protocol.RunCompleted
	ws.pending["q_1"] = &pendingReq{kind: "question"}
	if err := s.release("ses_1"); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("release with an open question: %v", err)
	}
	delete(ws.pending, "q_1")
	if ws.closing {
		t.Fatal("a refused release changed the worker")
	}
	ws.agentType = protocol.AgentCline
	if err := s.release("ses_1"); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
		t.Fatalf("release of an agent without a takeover path: %v", err)
	}
}

func TestLaunchIsAuthorizedOnce(t *testing.T) {
	s := handoffSupervisor(t)
	reg := link.HandoffRegister{SessionID: "ses_a", LaunchID: "launch_1", NativeID: hoNative, LauncherPID: os.Getpid()}
	if _, err := s.handoffRegister(reg); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("unauthorized launch admitted: %v", err)
	}
	exp := link.HandoffExpect{SessionID: "ses_a", LaunchID: "launch_1", AgentType: protocol.AgentClaude, NativeID: hoNative, Cwd: "/w"}
	if err := s.handoffExpect(exp); err != nil {
		t.Fatal(err)
	}
	// While a launch is authorized, no worker may resume the native session.
	if err := s.start(link.StartWorker{SessionID: "ses_b", AgentType: protocol.AgentClaude, ResumeSessionID: hoNative, Prompt: "p"}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("resume during an authorized launch: %v", err)
	}
	if _, err := s.handoffRegister(link.HandoffRegister{SessionID: "ses_a", LaunchID: "launch_old", NativeID: hoNative, LauncherPID: os.Getpid()}); err == nil {
		t.Fatal("a stale launch was admitted")
	}
	run, err := s.handoffRegister(reg)
	if err != nil || run.Binary == "" {
		t.Fatalf("authorized launch: %+v %v", run, err)
	}
	if _, err := s.handoffRegister(reg); err == nil {
		t.Fatal("the same launch was admitted twice")
	}
	if err := s.handoffExpect(exp); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("a second launch while the first is registered: %v", err)
	}
	// The CLI runs; its exit is seen in the process table without any report.
	cli := exec.Command("sleep", "30")
	if err := cli.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.handoffUpdate(link.HandoffUpdate{SessionID: "ses_a", LaunchID: "launch_1", CLIPID: cli.Process.Pid}); err != nil {
		t.Fatal(err)
	}
	if ev := lastEvent(s); ev.Type != protocol.EvHandoffCLIStarted {
		t.Fatalf("event %s", ev.Type)
	}
	if err := s.start(link.StartWorker{SessionID: "ses_a", AgentType: protocol.AgentClaude, ResumeSessionID: hoNative, Generation: 2}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("return while the CLI runs: %v", err)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); st.LaunchID != "launch_1" || st.CLIPID != cli.Process.Pid {
		t.Fatalf("status: %+v", st)
	}
	_ = cli.Process.Kill()
	_ = cli.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for lastEvent(s).Type != protocol.EvHandoffCLIExited {
		if time.Now().After(deadline) {
			t.Fatal("the CLI's exit was not detected")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); st.LaunchID != "" {
		t.Fatalf("status after exit: %+v", st)
	}
}

func TestForeignProcessesBlockHandoff(t *testing.T) {
	s := handoffSupervisor(t)
	s.procs = scanProcs
	other := exec.Command("sh", "-c", "sleep 30", "sh", hoNative) // e.g. `claude --resume <id>` started by hand
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Process.Kill(); _ = other.Wait() }()
	exp := link.HandoffExpect{SessionID: "ses_a", LaunchID: "launch_1", AgentType: protocol.AgentClaude, NativeID: hoNative}
	if err := s.handoffExpect(exp); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("launch while another process uses the session: %v", err)
	}
	if err := s.start(link.StartWorker{SessionID: "ses_b", AgentType: protocol.AgentClaude, ResumeSessionID: hoNative, Prompt: "p"}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("resume while another process uses the session: %v", err)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); len(st.Procs) != 1 || st.Procs[0] != other.Process.Pid {
		t.Fatalf("status procs: %+v", st)
	}
}

func TestPromptlessStartOnlyForReturn(t *testing.T) {
	s := handoffSupervisor(t)
	if err := s.start(link.StartWorker{SessionID: "ses_a", AgentType: protocol.AgentClaude, ResumeSessionID: hoNative}); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
		t.Fatalf("prompt-less start without a manager generation: %v", err)
	}
	if err := s.start(link.StartWorker{SessionID: "ses_a", AgentType: protocol.AgentCline, ResumeSessionID: "1797330136026_hbSyZ_cli", Generation: 5}); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
		t.Fatalf("prompt-less start for an agent without takeover: %v", err)
	}
}

type stubWorker struct{}

func (stubWorker) PID() int                                                    { return 0 }
func (stubWorker) Events() <-chan adapter.Event                                { return nil }
func (stubWorker) Exit() adapter.ExitStatus                                    { select {} }
func (stubWorker) Kill(syscall.Signal)                                         {}
func (stubWorker) Close() error                                                { return nil }
func (stubWorker) Capabilities() map[string]protocol.Capability                { return nil }
func (stubWorker) Send(context.Context, string, protocol.DeliveryPolicy) error { return nil }
func (stubWorker) Interrupt(context.Context) error                             { return nil }
func (stubWorker) Probe(context.Context) error                                 { return nil }

// A terminal opened twice for one take runs two launchers of the same
// launch: exactly one is admitted, and neither blocks the other's scan.
func TestDuplicateLauncherOfOneLaunch(t *testing.T) {
	s := handoffSupervisor(t)
	s.procs = scanProcs
	if err := s.handoffExpect(link.HandoffExpect{SessionID: "ses_a", LaunchID: "launch_1", AgentType: protocol.AgentClaude, NativeID: hoNative}); err != nil {
		t.Fatal(err)
	}
	twin := exec.Command("sh", "-c", "sleep 30", "sh", "-native", hoNative, "-launch", "launch_1")
	if err := twin.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = twin.Process.Kill(); _ = twin.Wait() }()
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); len(st.Procs) != 0 {
		t.Fatalf("the launch's own launcher counted as another process: %+v", st)
	}
	reg := link.HandoffRegister{SessionID: "ses_a", LaunchID: "launch_1", NativeID: hoNative, LauncherPID: os.Getpid()}
	if _, err := s.handoffRegister(reg); err != nil {
		t.Fatalf("first launcher: %v", err)
	}
	reg.LauncherPID = twin.Process.Pid
	if _, err := s.handoffRegister(reg); err == nil {
		t.Fatal("second launcher of the same launch admitted")
	}
}

func TestLaunchAuthorizationExpiresAndIsRevocable(t *testing.T) {
	s := handoffSupervisor(t)
	exp := link.HandoffExpect{SessionID: "ses_a", LaunchID: "launch_1", AgentType: protocol.AgentClaude, NativeID: hoNative, TTLMillis: 50}
	if err := s.handoffExpect(exp); err != nil {
		t.Fatal(err)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); st.Expected != "launch_1" {
		t.Fatalf("status: %+v", st)
	}
	time.Sleep(80 * time.Millisecond)
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a", NativeID: hoNative}); st.Expected != "" {
		t.Fatalf("expired authorization still reported: %+v", st)
	}
	reg := link.HandoffRegister{SessionID: "ses_a", LaunchID: "launch_1", NativeID: hoNative, LauncherPID: os.Getpid()}
	if _, err := s.handoffRegister(reg); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("expired launch admitted: %v", err)
	}
	// Revoked: the launcher is refused and a resume is no longer blocked by it.
	exp.TTLMillis = 0
	if err := s.handoffExpect(exp); err != nil {
		t.Fatal(err)
	}
	if err := s.handoffRevoke(link.HandoffRevoke{SessionID: "ses_a", LaunchID: "launch_other"}); err != nil {
		t.Fatal(err)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a"}); st.Expected != "launch_1" {
		t.Fatal("revoking another launch withdrew this one")
	}
	if err := s.handoffRevoke(link.HandoffRevoke{SessionID: "ses_a", LaunchID: "launch_1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.handoffRegister(reg); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("revoked launch admitted: %v", err)
	}
	s.mu.Lock()
	err := s.handoffConflictLocked(hoNative, nil)
	s.mu.Unlock()
	if err != nil {
		t.Fatalf("revoked launch still blocks the native session: %v", err)
	}
	// Once registered, a launch can no longer be revoked.
	if err := s.handoffExpect(exp); err != nil {
		t.Fatal(err)
	}
	if _, err := s.handoffRegister(reg); err != nil {
		t.Fatal(err)
	}
	if err := s.handoffRevoke(link.HandoffRevoke{SessionID: "ses_a", LaunchID: "launch_1"}); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("revoke of a registered launch: %v", err)
	}
}

// A CLI that has already ended when its PID is reported (a zombie until the
// launcher reaps it) is confirmed exited at once.
func TestCLIGoneAtReportIsFinished(t *testing.T) {
	s := handoffSupervisor(t)
	if err := s.handoffExpect(link.HandoffExpect{SessionID: "ses_a", LaunchID: "launch_1", AgentType: protocol.AgentClaude, NativeID: hoNative}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.handoffRegister(link.HandoffRegister{SessionID: "ses_a", LaunchID: "launch_1", NativeID: hoNative, LauncherPID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	cli := exec.Command("true")
	if err := cli.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cli.Process.Pid
	for procStart(pid) != 0 { // wait until it is a zombie
		time.Sleep(5 * time.Millisecond)
	}
	defer func() { _ = cli.Wait() }()
	if err := s.handoffUpdate(link.HandoffUpdate{SessionID: "ses_a", LaunchID: "launch_1", CLIPID: pid}); err != nil {
		t.Fatal(err)
	}
	if ev := lastEvent(s); ev.Type != protocol.EvHandoffCLIExited {
		t.Fatalf("event %s", ev.Type)
	}
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_a"}); st.LaunchID != "" {
		t.Fatalf("still tracked: %+v", st)
	}
}

func TestStatusReportsWorkerReadiness(t *testing.T) {
	s, ws := testSupervisor(t)
	ws.generation = 7
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_1"}); !st.Worker || st.WorkerReady || st.WorkerNative != "" {
		t.Fatalf("starting worker: %+v", st)
	}
	s.mu.Lock()
	ws.nativeID = hoNative
	s.mu.Unlock()
	ws.ready = true
	if st := s.handoffStatus(link.HandoffQuery{SessionID: "ses_1"}); !st.WorkerReady || st.WorkerNative != hoNative || st.WorkerGen != 7 {
		t.Fatalf("ready worker: %+v", st)
	}
}
