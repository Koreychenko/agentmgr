package adapter

import (
	"os/exec"
	"strings"
	"syscall"
	"testing"
)

func TestScheduledEnvDropsEveryAgentmgrVariable(t *testing.T) {
	base := []string{"PATH=/bin", "AGENTMGR_CONTROLLER=secret", "AGENTMGR_CONTROLLER_FD=3", "AGENTMGR_SOCKET=/s",
		"AGENTMGR_SESSION_ID=ses_1", "AGENTMGR_WORKER=1", "HOME=/h", "AGENTMGR_SCHEDULE_RUN_ID=stale"}
	got := strings.Join(ScheduledEnv(base, "run-1", "NO_COLOR=1"), "|")
	if got != "PATH=/bin|HOME=/h|AGENTMGR_SCHEDULE_RUN_ID=run-1|NO_COLOR=1" {
		t.Fatalf("env = %s", got)
	}
}

func TestCheckScheduled(t *testing.T) {
	ok := func(string) error { return nil }
	if err := (StartSpec{ResumeSessionID: "x"}).CheckScheduled(); err != nil {
		t.Fatalf("ordinary spec: %v", err)
	}
	if err := (StartSpec{Scheduled: true, Prompt: "p", Admit: ok}).CheckScheduled(); err != nil {
		t.Fatalf("valid scheduled spec: %v", err)
	}
	for _, s := range []StartSpec{
		{Scheduled: true, Prompt: "p", Admit: ok, ResumeSessionID: "x"},
		{Scheduled: true, Admit: ok},
		{Scheduled: true, Prompt: "p"},
	} {
		if s.CheckScheduled() == nil {
			t.Fatalf("accepted %+v", s)
		}
	}
}

func TestStartProcKeepsScheduledAttributes(t *testing.T) {
	cmd := exec.Command("true")
	cmd.SysProcAttr = ScheduledProcAttr()
	p, err := StartProc(cmd)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Stdin.Close()
	_, _ = p.Stdout.Read(make([]byte, 1))
	p.Wait()
	if a := cmd.SysProcAttr; !a.Setpgid || a.Pdeathsig != syscall.SIGTERM {
		t.Fatalf("attrs = %+v", a)
	}
	plain := exec.Command("true")
	p, err = StartProc(plain)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Stdin.Close()
	_, _ = p.Stdout.Read(make([]byte, 1))
	p.Wait()
	if a := plain.SysProcAttr; !a.Setpgid || a.Pdeathsig != 0 {
		t.Fatalf("ordinary attrs = %+v", a)
	}
}
