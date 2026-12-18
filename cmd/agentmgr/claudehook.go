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
	"github.com/koreychenko/agentmgr/internal/mcpserver"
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
//
// It also delivers the bounded notices of scheduled runs owned by its own
// session, only while this Claude process still shows that session (not
// after /clear or /resume switched it). The scheduled work itself never runs
// here: the daemon ran it as an isolated worker.
func claudeWait(ctx context.Context, cfg config.Config, stdin io.Reader) int {
	var hook struct {
		SessionID string `json:"session_id"`
		AgentID   string `json:"agent_id"`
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

	// A taken notice ends the event stream below and joins the wake-up.
	notice := make(chan string, 1)
	sctx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	if launch := strings.TrimSpace(os.Getenv("AGENTMGR_CLAUDE_LAUNCH")); launch != "" && hook.AgentID == "" && hook.SessionID != "" {
		s := turnsched.Sessions{Dir: controllerDir(cfg), Agent: protocol.AgentClaude}
		go func() {
			defer close(pollDone)
			pollClaudeNotices(ctx, stopPoll, s, client, launch, hook.SessionID, &committing, func(text string) {
				notice <- text
				stopStream()
			})
		}()
	} else {
		close(pollDone)
	}
	// finish waits for the notice poller, so a notice it has taken is shown,
	// and wakes the session if there is anything to show.
	finish := func(msgs []string, last int64) int {
		close(stopPoll)
		<-pollDone
		select {
		case n := <-notice:
			msgs = append(msgs, n)
		default:
		}
		if len(msgs) == 0 {
			return 0
		}
		committing.Store(true)
		fmt.Fprintln(os.Stderr, strings.Join(msgs, "\n\n"))
		if last > 0 {
			_ = client.Ack(context.Background(), last)
		}
		return exitRewake
	}

	var msgs []string
	var last int64
	var downSince time.Time
	for sctx.Err() == nil {
		err := client.Stream(sctx, -1, func(ev protocol.Event) error {
			downSince = time.Time{}
			if eventmsg.Significant[ev.Type] {
				msgs = append(msgs, eventmsg.Describe(ev))
			}
			last = ev.Sequence
			if len(msgs) == 0 {
				return client.Ack(sctx, last) // bookkeeping only: consume and keep waiting
			}
			return errBatch
		})
		if errors.Is(err, errBatch) {
			// Give closely following events a moment to join the same wake-up.
			committing.Store(true)
			drain(client, &msgs, &last)
			return finish(msgs, last)
		}
		if sctx.Err() != nil {
			break
		}
		if downSince.IsZero() {
			downSince = time.Now()
		}
		if time.Since(downSince) >= cfg.Timeouts.HostLoss.D() {
			return finish([]string{fmt.Sprintf("[agentmgr manager unreachable]\nThe agent manager has not been reachable since %s (%v). Background worker results and questions cannot be delivered until it is back.",
				downSince.UTC().Format(time.RFC3339), err)}, 0)
		}
		select {
		case <-sctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	return finish(nil, 0)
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
// armed for the session (started with the session, re-armed after every
// turn), and synchronous hooks that tell agentmgr which session this Claude
// process shows (SessionStart, also after /clear and /resume; SessionEnd) and
// which session made each scheduler tool call (PreToolUse, which Claude runs
// before the call reaches agentmgr's MCP server).
//
// A print launch (claude -p) gets no waiter: Claude's print mode waits for
// asyncRewake hooks before exiting, so a waiter armed at session start would
// keep it from ever finishing, and nothing would read a notice it took. The
// synchronous binding hooks stay, so its scheduler calls still work.
func claudeSettings(self string, printMode bool) ([]byte, error) {
	record := map[string]any{
		"type":    "command",
		"command": strconv.Quote(self) + " claude-hook",
		"timeout": 30,
	}
	hooks := map[string]any{
		"SessionStart": []map[string]any{{"hooks": []any{record}}},
		"SessionEnd":   []map[string]any{{"hooks": []any{record}}},
		"PreToolUse": []map[string]any{{
			"matcher": "^mcp__agentmgr__(" + strings.Join(mcpserver.SchedulerTools, "|") + ")$",
			"hooks":   []any{record},
		}},
	}
	if printMode {
		return json.Marshal(map[string]any{"hooks": hooks})
	}
	wait := map[string]any{
		"type":        "command",
		"command":     strconv.Quote(self) + " claude-wait",
		"asyncRewake": true,
		"timeout":     int((waitBudget + time.Hour).Seconds()),
	}
	hooks["SessionStart"] = []map[string]any{{"hooks": []any{record, wait}}}
	hooks["Stop"] = []map[string]any{{"hooks": []any{wait}}}
	return json.Marshal(map[string]any{"hooks": hooks})
}

// claudePrintMode reports whether Claude's arguments ask for print mode
// (-p/--print) before a "--" that ends its options.
func claudePrintMode(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if a == "-p" || a == "--print" {
			return true
		}
	}
	return false
}

// claudeSettingsFile is the settings file of one launch mode; print and
// interactive launches write separate files, so neither replaces the other's
// hooks while a launch of the other mode is starting or running.
func claudeSettingsFile(printMode bool) string {
	if printMode {
		return "claude-settings-print.json"
	}
	return "claude-settings.json"
}

// claudeHook handles one synchronous hook of a session started by `agentmgr
// claude`: it binds the session (and its project directory, as Claude gives
// it to hooks) to this Claude process and to scheduler tool calls. It prints
// nothing, so it never changes Claude's decisions.
func claudeHook(cfg config.Config, stdin io.Reader) error {
	launch := strings.TrimSpace(os.Getenv("AGENTMGR_CLAUDE_LAUNCH"))
	if launch == "" {
		return nil
	}
	h, err := turnsched.ReadClaudeHook(stdin)
	if err != nil {
		return err
	}
	s := turnsched.Sessions{Dir: controllerDir(cfg), Agent: protocol.AgentClaude}
	return s.ObserveClaude(h, launch, os.Getenv("CLAUDE_PROJECT_DIR"))
}

// pollClaudeNotices takes the session's scheduled-run notices while this
// Claude process shows the session. A taken notice is never dropped by the
// waiter: the take runs on its own deadline, committing is set before the
// notice is handed over, and the waiter waits for the poller before exiting.
func pollClaudeNotices(ctx context.Context, stop <-chan struct{}, s turnsched.Sessions, c *manager.Client, launch, session string, committing *atomic.Bool, found func(string)) {
	for {
		tctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var text string
		_ = s.ClaudeNotice(tctx, c, launch, session, func(t string) {
			committing.Store(true)
			text = t
		})
		cancel()
		if text != "" {
			found(text)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-time.After(2 * time.Second):
		}
	}
}
