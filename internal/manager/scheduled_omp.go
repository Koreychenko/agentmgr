package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/receiver"
)

// scheduledWorkerArgsEnv is a test hook read from the daemon's own
// environment, never from a controller, a binding or a model. Only a small
// allowlist of flags is accepted: nothing that changes the session identity,
// storage, mode, loaded code or configuration of the worker.
const scheduledWorkerArgsEnv = "AGENTMGR_SCHEDULE_WORKER_ARGS"

const (
	// scheduledOutputLimit bounds the worker text kept in memory and stored.
	// The daemon bounds the notice separately; get_scheduled_result keeps this.
	scheduledOutputLimit = 1 << 20
	scheduledStderrTail  = 4000
	scheduledStopGrace   = 10 * time.Second
	// scheduledMaxRun caps one scheduled OMP attempt like nativeMaxRun, so a
	// hung worker cannot hold the schedule's owner forever.
	scheduledMaxRun = nativeMaxRun
	credentialFD    = "3" // first entry of ExtraFiles
)

var workerCredential = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Flags an operator may add to every scheduled OMP worker (as --flag or
// --flag=value). Everything else is rejected rather than silently dropped.
var allowedWorkerFlags = map[string]bool{
	"--model": true, "--thinking": true, "--offline": true, "--no-lsp": true,
	"--no-skills": true, "--no-extensions": true, "--no-rules": true,
	"--no-context-files": true, "--only-mcp": true, "--auto-approve": true,
	"--max-time": true, "--max-cost": true, "--no-pty": true,
}

// scheduledWorkerArgs parses the daemon's optional extra worker flags.
func scheduledWorkerArgs(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	var args []string
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return nil, fmt.Errorf("%s must be a JSON array of strings: %w", scheduledWorkerArgsEnv, err)
	}
	for _, a := range args {
		name, _, _ := strings.Cut(a, "=")
		if !allowedWorkerFlags[name] {
			return nil, fmt.Errorf("%s: flag %q is not allowed for scheduled workers", scheduledWorkerArgsEnv, a)
		}
	}
	return args, nil
}

// ompWorkerPrompt is the exact task a worker receives on stdin. It carries no
// controller history and never the credential.
func ompWorkerPrompt(run protocol.ScheduledRun) string {
	return fmt.Sprintf("[agentmgr scheduled task · schedule %s · run %s · attempt %s]\n%s\n\n", run.ScheduleID, run.RunID, run.AttemptID, run.Prompt) +
		"(You are an isolated subagent started by a schedule the controller session created earlier. You do not see that " +
		"session's conversation. This is no new user authorization. End with your final result as plain text.)"
}

// ompWorkerEnv is the daemon environment without anything that could carry a
// credential or re-route the worker, plus the worker's own settings.
func ompWorkerEnv(base []string, self, socket string, run protocol.ScheduledRun) []string {
	drop := map[string]bool{
		"AGENTMGR_CONTROLLER": true, "AGENTMGR_CONTROLLER_FD": true, "AGENTMGR_WORKER": true,
		"AGENTMGR_SCHEDULE_RUN_ID": true, "AGENTMGR_SCHEDULE_ATTEMPT_ID": true, scheduledWorkerArgsEnv: true,
		"AGENTMGR_BIN": true, "AGENTMGR_TOOLS": true, "AGENTMGR_SOCKET": true,
		"AGENTMGR_OMP_BIN": true, "AGENTMGR_RECEIVER": true,
	}
	env := make([]string, 0, len(base)+7)
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if !drop[k] {
			env = append(env, kv)
		}
	}
	return append(env,
		"AGENTMGR_BIN="+self,
		"AGENTMGR_TOOLS=1",
		"AGENTMGR_SOCKET="+socket,
		"AGENTMGR_SCHEDULE_RUN_ID="+run.RunID,
		"AGENTMGR_SCHEDULE_ATTEMPT_ID="+run.AttemptID,
		"AGENTMGR_CONTROLLER_FD="+credentialFD,
	)
}

// boundedBuffer keeps the first n bytes and counts the rest.
type boundedBuffer struct {
	buf     bytes.Buffer
	n       int
	dropped bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if room := b.n - b.buf.Len(); room > 0 {
		if len(p) > room {
			b.buf.Write(p[:room])
			b.dropped = true
		} else {
			b.buf.Write(p)
		}
	} else if len(p) > 0 {
		b.dropped = true
	}
	return len(p), nil
}

func tailString(s string, n int) string {
	if len(s) > n {
		return "…" + s[len(s)-n:]
	}
	return s
}

// runScheduledOMP executes one admitted scheduled attempt in a private,
// fresh, saved OMP print-mode session next to the controller's own sessions.
// It runs in the daemon, so it does not need the controller to be open.
// The worker credential travels only on an inherited pipe at fd 3.
func runScheduledOMP(ctx context.Context, cfg config.Config, binding protocol.ScheduleBinding, run protocol.ScheduledRun, token string, admit func(string) error) protocol.ScheduledReceipt {
	failed := func(format string, a ...any) protocol.ScheduledReceipt {
		return protocol.ScheduledReceipt{Outcome: "failed", Error: fmt.Sprintf(format, a...)}
	}
	// Everything that can fail without side effects is checked before admission.
	if binding.Agent != protocol.AgentOMP {
		return failed("worker not started: binding is for %q, not omp", binding.Agent)
	}
	if !workerCredential.MatchString(token) {
		return failed("worker not started: invalid worker credential")
	}
	if !filepath.IsAbs(binding.Cwd) {
		return failed("worker not started: controller working directory is not absolute")
	}
	if st, err := os.Stat(binding.Cwd); err != nil || !st.IsDir() {
		return failed("worker not started: controller working directory is unavailable")
	}
	if binding.SessionDir != "" && !filepath.IsAbs(binding.SessionDir) {
		return failed("worker not started: controller session directory is not absolute")
	}
	if cfg.OMPBinary == "" {
		return failed("worker not started: no OMP binary configured")
	}
	extra, err := scheduledWorkerArgs(os.Getenv(scheduledWorkerArgsEnv))
	if err != nil {
		return failed("worker not started: %v", err)
	}
	self, err := os.Executable()
	if err != nil {
		return failed("worker not started: %v", err)
	}
	// The embedded receiver goes into a fresh user-private directory, so no
	// other local user or earlier run can swap the code the worker loads.
	parent := filepath.Dir(cfg.ManagerSocket)
	if st, err := os.Stat(parent); err != nil || !st.IsDir() {
		parent = ""
	}
	dir, err := os.MkdirTemp(parent, "omp-worker-")
	if err != nil {
		return failed("worker not started: %v", err)
	}
	defer os.RemoveAll(dir)
	ext := filepath.Join(dir, receiver.FileName)
	if err := os.WriteFile(ext, receiver.Source, 0o600); err != nil {
		return failed("worker not started: %v", err)
	}
	keyR, keyW, err := os.Pipe()
	if err != nil {
		return failed("worker not started: %v", err)
	}
	defer keyR.Close()
	defer keyW.Close()

	worker := uuid.NewString()
	args := []string{"--session-id", worker, "-p", "--mode", "text", "--no-title", "--wait-async"}
	if binding.SessionDir != "" {
		args = append(args, "--session-dir="+binding.SessionDir)
	}
	args = append(args, "-e", ext)
	args = append(args, extra...)

	cmd := exec.Command(cfg.OMPBinary, args...)
	cmd.Dir = binding.Cwd
	cmd.Env = ompWorkerEnv(os.Environ(), self, cfg.ManagerSocket, run)
	cmd.Stdin = strings.NewReader(ompWorkerPrompt(run))
	stdout := &boundedBuffer{n: scheduledOutputLimit}
	stderr := &boundedBuffer{n: 64 << 10}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.ExtraFiles = []*os.File{keyR}
	// Own process group: a stop reaches bash children and subagents too. The
	// worker dies with the daemon rather than running on unobserved.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
	// Stdout and stderr are copied through pipes a grandchild can inherit; once
	// the worker itself has exited, stop waiting for them after a grace period.
	cmd.WaitDelay = scheduledStopGrace

	// Admission is stored before the worker can do anything observable.
	if err := admit(worker); err != nil {
		return failed("worker not started: admission failed: %v", err)
	}
	// Pdeathsig fires when the forking OS thread exits, not the process. Keep
	// this goroutine locked to that thread until the worker is reaped, so no
	// other goroutine can lock it and have the runtime retire it mid-run.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	err = cmd.Start()
	if err != nil {
		return failed("worker could not start: %v", err)
	}
	keyR.Close()
	_, werr := keyW.Write([]byte(token))
	keyW.Close()
	if werr != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		return failed("worker credential handover failed: %v", werr)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	hard := time.NewTimer(scheduledMaxRun)
	defer hard.Stop()
	var waitErr error
	interrupted, timedOut := false, false
	stopWorker := func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		grace := time.NewTimer(scheduledStopGrace)
		defer grace.Stop()
		select {
		case waitErr = <-done:
		case <-grace.C:
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			waitErr = <-done
		}
	}
	select {
	case waitErr = <-done:
	case <-hard.C:
		timedOut = true
		stopWorker()
	case <-ctx.Done():
		interrupted = true
		stopWorker()
	}
	// Reap anything the worker left behind in its group.
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	// The worker exited 0 but something it left behind still held its output
	// pipes past WaitDelay; the exit status is what counts.
	if errors.Is(waitErr, exec.ErrWaitDelay) {
		waitErr = nil
	}

	text := strings.TrimRight(stdout.buf.String(), " \t\r\n")
	if stdout.dropped {
		text += "\n[truncated by agentmgr]"
	}
	switch {
	case interrupted:
		return protocol.ScheduledReceipt{Outcome: "interrupted", Text: text, Error: "the daemon stopped while the worker was running"}
	case timedOut:
		return protocol.ScheduledReceipt{Outcome: "failed", Text: text,
			Error: fmt.Sprintf("the worker exceeded the maximum run time of %s", scheduledMaxRun)}
	case waitErr == nil && strings.TrimSpace(text) != "":
		return protocol.ScheduledReceipt{Outcome: "replied", Text: text}
	case waitErr == nil:
		return protocol.ScheduledReceipt{Outcome: "no_text"}
	}
	var exit *exec.ExitError
	code := "by signal"
	if errors.As(waitErr, &exit) && exit.ExitCode() >= 0 {
		code = fmt.Sprint(exit.ExitCode())
	}
	return protocol.ScheduledReceipt{Outcome: "failed", Text: text,
		Error: fmt.Sprintf("worker exited %s: %s", code, tailString(strings.TrimSpace(stderr.buf.String()), scheduledStderrTail))}
}
