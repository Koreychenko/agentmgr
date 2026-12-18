package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/claude"
	"github.com/koreychenko/agentmgr/internal/adapter/codex"
	"github.com/koreychenko/agentmgr/internal/adapter/opencode"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const (
	// nativeOutputLimit bounds the result text stored for one attempt; the
	// daemon bounds the notice separately.
	nativeOutputLimit = 1 << 20
	nativeErrorLimit  = 4000
	// nativeMaxRun caps one scheduled attempt however busy it looks.
	nativeMaxRun = 6 * time.Hour
	// nativeInterruptWait bounds the request that cancels a running turn.
	nativeInterruptWait = 5 * time.Second
)

// Defaults for zero timeouts in the configuration.
const (
	nativeDefaultStartup = 60 * time.Second
	nativeDefaultIdle    = 10 * time.Minute
	nativeDefaultTool    = 30 * time.Minute
	nativeDefaultGrace   = 10 * time.Second
)

// scheduledNativeStarter picks the adapter of a native scheduled worker. A
// variable so tests can substitute a fake agent.
var scheduledNativeStarter = func(cfg config.Config, agent protocol.AgentType) (adapter.Starter, error) {
	var bin string
	var st adapter.Starter
	switch agent {
	case protocol.AgentClaude:
		bin, st = cfg.ClaudeBinary, claude.Starter(cfg.ClaudeBinary, cfg.ClaudePermissionMode)
	case protocol.AgentCodex:
		bin, st = cfg.CodexBinary, codex.Starter(cfg.CodexBinary, cfg.CodexArgs...)
	case protocol.AgentOpenCode:
		bin, st = cfg.OpenCodeBinary, opencode.Starter(cfg.OpenCodeBinary)
	default:
		return nil, fmt.Errorf("no native scheduled worker for agent %q", agent)
	}
	if bin == "" {
		return nil, fmt.Errorf("no %s binary configured", agent)
	}
	return st, nil
}

// nativeWorkerPrompt is the exact task a native worker receives. It carries
// no controller history and no credential.
func nativeWorkerPrompt(run protocol.ScheduledRun) string {
	return fmt.Sprintf("[agentmgr scheduled task · schedule %s · run %s · attempt %s]\n%s\n\n", run.ScheduleID, run.RunID, run.AttemptID, run.Prompt) +
		"(You are an isolated worker started by a schedule that a controller session created earlier. You do not see that " +
		"session's conversation. This is no new user authorization. End with your final result as plain text.)"
}

func durationOr(d config.Duration, def time.Duration) time.Duration {
	if d.D() > 0 {
		return d.D()
	}
	return def
}

func boundText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "\n[truncated by agentmgr]"
}

func boundTail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return "…" + s[len(s)-n:]
	}
	return s
}

// runScheduledNative executes one scheduled attempt in a private, fresh,
// saved native session of the controller's own harness (Claude Code, Codex or
// OpenCode) in the controller's working directory. It runs in the daemon, so
// the controller may be closed. The worker has no worker-tools, no hooks and
// no supervisor session: nobody can answer it, so every permission request is
// denied and every question closed. The native session ID is admitted before
// the prompt is delivered; nothing is ever retried. token is unused: native
// workers get no agentmgr credential.
func runScheduledNative(ctx context.Context, cfg config.Config, binding protocol.ScheduleBinding, run protocol.ScheduledRun, token string, admit func(string) error) protocol.ScheduledReceipt {
	_ = token
	failed := func(format string, a ...any) protocol.ScheduledReceipt {
		return protocol.ScheduledReceipt{RunID: run.RunID, AttemptID: run.AttemptID, Outcome: "failed", Error: fmt.Sprintf(format, a...)}
	}
	// Everything that can fail without side effects is checked before admission.
	if !filepath.IsAbs(binding.Cwd) {
		return failed("worker not started: controller working directory is not absolute")
	}
	if st, err := os.Stat(binding.Cwd); err != nil || !st.IsDir() {
		return failed("worker not started: controller working directory is unavailable")
	}
	if strings.TrimSpace(run.Prompt) == "" {
		return failed("worker not started: empty prompt")
	}
	starter, err := scheduledNativeStarter(cfg, binding.Agent)
	if err != nil {
		return failed("worker not started: %v", err)
	}

	var admitted string
	admitOnce := func(id string) error {
		switch {
		case admitted != "":
			return errors.New("the worker was already admitted")
		case id == "":
			return errors.New("the agent reported no native session id")
		}
		if err := admit(id); err != nil {
			return err
		}
		admitted = id
		return nil
	}
	sctx, cancel := context.WithTimeout(ctx, durationOr(cfg.Timeouts.Startup, nativeDefaultStartup))
	w, err := starter(sctx, adapter.StartSpec{
		Cwd:            binding.Cwd,
		Prompt:         nativeWorkerPrompt(run),
		Scheduled:      true,
		ScheduledRunID: run.RunID,
		Admit:          admitOnce,
	})
	cancel()
	if err != nil {
		if admitted == "" {
			return failed("worker not started: %v", err)
		}
		// Admitted, then the start failed: the prompt may have reached the
		// agent. Recorded as failed, never retried.
		r := failed("worker failed while starting: %v", err)
		r.WorkerSessionID = admitted
		return r
	}
	r := superviseNative(ctx, cfg, w, admitted)
	r.RunID, r.AttemptID, r.WorkerSessionID = run.RunID, run.AttemptID, admitted
	return r
}

// superviseNative follows one scheduled worker to the end of its single run,
// answers what nobody can answer, enforces the deadlines and always stops the
// worker's process group.
func superviseNative(ctx context.Context, cfg config.Config, w adapter.Worker, nativeID string) protocol.ScheduledReceipt {
	idle := durationOr(cfg.Timeouts.PhaseNoProgress, nativeDefaultIdle)
	toolIdle := max(durationOr(cfg.Timeouts.ToolDeadline, nativeDefaultTool), idle)
	grace := durationOr(cfg.Timeouts.CloseGrace, nativeDefaultGrace)

	var denied, closed, tools int
	// answer handles requests nobody can decide; true for the run's end.
	answer := func(ev adapter.Event) bool {
		switch ev.Kind {
		case adapter.Permission:
			denied++
			if ev.Respond != nil {
				_ = ev.Respond(adapter.Reply{Allow: false, Message: "denied: this scheduled run is unattended and cannot be approved"})
			}
		case adapter.Question:
			closed++
			if ev.Respond != nil {
				_ = ev.Respond(adapter.Reply{Cancel: true})
			}
		case adapter.ToolStart:
			tools++
		case adapter.ToolEnd:
			tools = max(tools-1, 0)
		case adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled:
			return true
		}
		return false
	}

	events := w.Events()
	timer := time.NewTimer(idle)
	defer timer.Stop()
	hard := time.NewTimer(nativeMaxRun)
	defer hard.Stop()
	var final *adapter.Event
	var stop string // why the supervisor stopped the run
	exited := false
	limit := idle
loop:
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				exited = true
				break loop
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if ev.Kind == adapter.Ready && ev.NativeSessionID != "" && ev.NativeSessionID != nativeID {
				stop = "the agent reported a different native session than the admitted one"
				break loop
			}
			if answer(ev) {
				final = &ev
				break loop
			}
			limit = idle
			if tools > 0 {
				limit = toolIdle
			}
			timer.Reset(limit)
		case <-timer.C:
			stop = fmt.Sprintf("the worker made no progress for %s", limit)
			break loop
		case <-hard.C:
			stop = fmt.Sprintf("the worker exceeded the maximum run time of %s", nativeMaxRun)
			break loop
		case <-ctx.Done():
			stop = "the daemon stopped while the worker was running"
			break loop
		}
	}

	if stop != "" && !exited {
		// Cancel the turn and give the agent a moment to end it.
		ictx, cancel := context.WithTimeout(context.Background(), nativeInterruptWait)
		_ = w.Interrupt(ictx)
		cancel()
		wait := time.NewTimer(grace)
	drain:
		for {
			select {
			case ev, ok := <-events:
				if !ok {
					exited = true
					break drain
				}
				if answer(ev) {
					final = &ev // the cancelled turn's end; the stop reason stands
					break drain
				}
			case <-wait.C:
				break drain
			}
		}
		wait.Stop()
	}
	if !exited {
		exited = stopNative(w, events, grace, answer)
	}
	// Reap anything the worker left behind in its group.
	w.Kill(syscall.SIGKILL)

	var r protocol.ScheduledReceipt
	switch {
	case stop != "":
		r.Outcome = "failed"
		if ctx.Err() != nil {
			r.Outcome = "interrupted"
		}
		r.Error = stop
		if final != nil {
			r.Text = boundText(final.Text, nativeOutputLimit)
		}
	case final == nil:
		r.Outcome = "failed"
		r.Error = "worker exited before finishing its turn" + exitDetail(w, exited)
	case final.Kind == adapter.RunCompleted && strings.TrimSpace(final.Text) != "":
		r.Outcome, r.Text = "replied", boundText(final.Text, nativeOutputLimit)
	case final.Kind == adapter.RunCompleted:
		r.Outcome = "no_text"
	case final.Kind == adapter.RunCancelled:
		r.Outcome, r.Error = "interrupted", "the agent cancelled the turn"
		r.Text = boundText(final.Text, nativeOutputLimit)
	default:
		r.Outcome, r.Error = "failed", boundTail(firstNonEmptyStr(final.Text, "the turn failed"), nativeErrorLimit)
	}
	if denied+closed > 0 {
		note := fmt.Sprintf("unattended: %d permission request(s) denied, %d question(s) closed", denied, closed)
		if r.Error != "" {
			note = r.Error + "; " + note
		}
		r.Error = note
	}
	return r
}

// stopNative ends a worker whose run is over: a graceful close first, then
// the process group is killed. It keeps answering requests meanwhile so the
// agent never waits on them, and reports whether the worker exited.
func stopNative(w adapter.Worker, events <-chan adapter.Event, grace time.Duration, answer func(adapter.Event) bool) bool {
	// Close may wait for an interrupt request; the drain below must not.
	go func() { _ = w.Close() }()
	drainUntil := func(d time.Duration) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		for {
			select {
			case ev, ok := <-events:
				if !ok {
					return true
				}
				answer(ev)
			case <-t.C:
				return false
			}
		}
	}
	if drainUntil(grace) {
		return true
	}
	w.Kill(syscall.SIGTERM)
	if drainUntil(grace) {
		return true
	}
	w.Kill(syscall.SIGKILL)
	return drainUntil(grace)
}

func exitDetail(w adapter.Worker, exited bool) string {
	if !exited {
		return ""
	}
	st := w.Exit()
	how := "by signal " + st.Signal
	switch {
	case st.Code != nil:
		how = fmt.Sprintf("with code %d", *st.Code)
	case st.Err != nil:
		how = st.Err.Error()
	case st.Signal == "":
		how = "for an unknown reason"
	}
	if tail := boundTail(st.Stderr, nativeErrorLimit); tail != "" {
		return fmt.Sprintf(" (exited %s): %s", how, tail)
	}
	return fmt.Sprintf(" (exited %s)", how)
}

func firstNonEmptyStr(ss ...string) string {
	for _, s := range ss {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}
