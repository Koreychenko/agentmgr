//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/eventmsg"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

// Exit code with which an asyncRewake hook wakes the Claude Code session; its
// stderr is shown to Claude as a system reminder.
const exitRewake = 2

// waitBudget bounds one waiter; the hook timeout is set above it. When it runs
// out the waiter exits quietly and the next Stop hook arms a fresh one.
const waitBudget = 23 * time.Hour

var safeID = regexp.MustCompile(`[^A-Za-z0-9_-]`)

// claudeWait is run by the SessionStart and Stop hooks of a session started by
// `agentmgr claude`, as an asyncRewake hook. It waits for significant manager
// events, prints them to stderr and exits 2, which wakes the session (idle or
// not). Each session keeps one waiter: a new one replaces the previous one.
func claudeWait(ctx context.Context, cfg config.Config, stdin io.Reader) int {
	var hook struct {
		SessionID string `json:"session_id"`
	}
	_ = json.NewDecoder(io.LimitReader(stdin, 1<<20)).Decode(&hook)
	dir, err := cacheDir()
	if err != nil {
		return 0
	}
	pidFile := filepath.Join(dir, "claude-wait-"+safeID.ReplaceAllString(firstNonEmpty(hook.SessionID, "default"), "_")+".pid")
	replacePrevious(pidFile)
	_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
	defer func() {
		if b, err := os.ReadFile(pidFile); err == nil && strings.TrimSpace(string(b)) == strconv.Itoa(os.Getpid()) {
			_ = os.Remove(pidFile)
		}
	}()

	// A replaced waiter is stopped with SIGTERM; it must not lose events it has
	// already taken, so the signal is ignored while they are being handed over.
	var committing atomic.Bool
	ctx, cancel := context.WithTimeout(ctx, waitBudget)
	defer cancel()
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	go func() {
		for range sigs {
			if !committing.Load() {
				cancel()
			}
		}
	}()

	// Claude Code does not stop background hooks when it exits; a waiter whose
	// session is gone would keep taking events, so it watches its ancestors.
	go watchAncestors(ctx, cancel, &committing)

	client := manager.NewClient(cfg.ManagerSocket)
	var msgs []string
	var last int64
	var downSince time.Time
	reported := false
	for ctx.Err() == nil {
		err := client.Stream(ctx, -1, func(ev protocol.Event) error {
			downSince = time.Time{}
			if eventmsg.Significant[ev.Type] {
				msgs = append(msgs, eventmsg.Describe(ev))
			}
			last = ev.Sequence
			if len(msgs) == 0 {
				return client.Ack(ctx, last) // bookkeeping only: consume and keep waiting
			}
			return errBatch
		})
		if errors.Is(err, errBatch) {
			// Give closely following events a moment to join the same wake-up.
			committing.Store(true)
			drain(client, &msgs, &last)
			fmt.Fprintln(os.Stderr, strings.Join(msgs, "\n\n"))
			_ = client.Ack(context.Background(), last)
			return exitRewake
		}
		if ctx.Err() != nil {
			return 0
		}
		if downSince.IsZero() {
			downSince = time.Now()
		}
		if !reported && time.Since(downSince) >= cfg.Timeouts.HostLoss.D() {
			fmt.Fprintf(os.Stderr, "[agentmgr manager unreachable]\nThe agent manager has not been reachable since %s (%v). Background worker results and questions cannot be delivered until it is back.\n",
				downSince.UTC().Format(time.RFC3339), err)
			return exitRewake
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(2 * time.Second):
		}
	}
	return 0
}

var errBatch = errors.New("batch ready")

// drain adds events that arrive within a short window after the first one.
func drain(client *manager.Client, msgs *[]string, last *int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = client.Stream(ctx, *last, func(ev protocol.Event) error {
		if eventmsg.Significant[ev.Type] {
			*msgs = append(*msgs, eventmsg.Describe(ev))
		}
		*last = ev.Sequence
		return nil
	})
}

// watchAncestors cancels the wait (events stay unacknowledged) once the
// process that started the hook is gone: the parent (a shell) and its parent
// (Claude Code) are recorded, and a changed parent pid means one of them exited.
func watchAncestors(ctx context.Context, cancel context.CancelFunc, committing *atomic.Bool) {
	parent := os.Getppid()
	grand := parentOf(parent)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
		if os.Getppid() != parent || (grand > 1 && parentOf(parent) != grand) || (grand > 1 && syscall.Kill(grand, 0) != nil) {
			if !committing.Load() {
				cancel()
			}
			return
		}
	}
}

// parentOf reads the parent pid of pid from /proc (0 if unknown).
func parentOf(pid int) int {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// Fields after the command name, which is in parentheses and may hold spaces.
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0
	}
	f := strings.Fields(s[i+1:])
	if len(f) < 2 {
		return 0
	}
	ppid, _ := strconv.Atoi(f[1])
	return ppid
}

// replacePrevious stops the session's earlier waiter, if it is still running.
func replacePrevious(pidFile string) {
	b, err := os.ReadFile(pidFile)
	if err != nil {
		return
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid == os.Getpid() {
		return
	}
	cmdline, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil || !strings.Contains(string(cmdline), "claude-wait") {
		return // gone, or the pid now belongs to something else
	}
	_ = syscall.Kill(pid, syscall.SIGTERM)
	for i := 0; i < 50; i++ {
		if syscall.Kill(pid, 0) != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

// claudeSettings is passed with --settings: hooks that keep one event waiter
// armed for the session (started with the session, re-armed after every turn).
func claudeSettings(self string) ([]byte, error) {
	command := func(args string, async bool) map[string]any {
		h := map[string]any{"type": "command", "command": strconv.Quote(self) + " " + args}
		if async {
			h["asyncRewake"] = true
			h["timeout"] = int((waitBudget + time.Hour).Seconds())
		}
		return h
	}
	record := command("claude-schedule", false)
	wake := command("claude-schedule -wait", true)
	observe := []map[string]any{{"hooks": []any{record}}}
	arm := []map[string]any{{"hooks": []any{record, wake, command("claude-wait", true)}}}
	return json.Marshal(map[string]any{"hooks": map[string]any{
		"SessionStart": arm, "Stop": arm, "StopFailure": []map[string]any{{"hooks": []any{record, wake}}},
		"Interrupt":        []map[string]any{{"hooks": []any{record, wake}}},
		"UserPromptSubmit": observe, "SessionEnd": observe,
		"PreToolUse": []map[string]any{{"matcher": "^mcp__agentmgr__.*schedul", "hooks": []any{record}}},
	}})
}

func claudeSchedule(ctx context.Context, cfg config.Config, wait bool, stdin io.Reader, stdout io.Writer) error {
	var h turnsched.ClaudeHook
	if err := json.NewDecoder(stdin).Decode(&h); err != nil {
		return err
	}
	h.Launch = os.Getenv("AGENTMGR_CLAUDE_LAUNCH")
	if h.Launch == "" || h.AgentID != "" {
		return nil
	}
	s := turnsched.Sessions{Dir: controllerDir(), Agent: protocol.AgentClaude}
	c := manager.NewClient(cfg.ManagerSocket)
	if wait {
		ctx, cancel := context.WithTimeout(ctx, waitBudget)
		defer cancel()
		go watchAncestors(ctx, cancel, &atomic.Bool{})
		if marker := s.WaitClaude(ctx, c, h); marker != "" {
			fmt.Fprintln(os.Stderr, marker)
			os.Exit(exitRewake)
		}
		return nil
	}
	text, err := s.ObserveClaude(ctx, c, h)
	if err != nil || text == "" {
		return err
	}
	return json.NewEncoder(stdout).Encode(map[string]any{"hookSpecificOutput": map[string]string{
		"hookEventName": "UserPromptSubmit", "additionalContext": text,
	}})
}
