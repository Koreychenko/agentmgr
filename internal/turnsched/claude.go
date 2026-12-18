package turnsched

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// ClaudeHook is the part of a Claude Code hook's stdin agentmgr reads.
type ClaudeHook struct {
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id"`
	Event     string `json:"hook_event_name"`
	ToolID    string `json:"tool_use_id"`
	Cwd       string `json:"cwd"`
}

// Claude's MCP server process outlives /clear and can serve several sessions
// over its life, and its environment names no session. So every scheduler
// call is bound individually: a synchronous PreToolUse hook (which Claude runs
// with the call's session_id and tool_use_id before the call) records
// tool_use_id -> session for this Claude process (launch), and the MCP server
// consumes that record using the tool_use_id Claude puts in the request _meta.
func (s Sessions) toolPath(launch, toolID string) (string, error) {
	if s.Agent != protocol.AgentClaude || s.Dir == "" || launch == "" || toolID == "" {
		return "", errors.New("missing Claude tool identity")
	}
	hash := sha256.Sum256([]byte(launch + "\x00" + toolID))
	return filepath.Join(s.Dir, "claude", "tools", hex.EncodeToString(hash[:])), nil
}

// launchPath holds the session a Claude process currently shows.
func (s Sessions) launchPath(launch string) (string, error) {
	if s.Agent != protocol.AgentClaude || s.Dir == "" || launch == "" {
		return "", errors.New("missing Claude launch identity")
	}
	hash := sha256.Sum256([]byte(launch))
	return filepath.Join(s.Dir, "claude", "launch", hex.EncodeToString(hash[:])), nil
}

// withLaunch runs fn under an exclusive lock with the launch's current
// session, and stores the session fn returns.
func (s Sessions) withLaunch(launch string, fn func(current string) string) error {
	path, err := s.launchPath(launch)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(f, 256))
	if err != nil {
		return err
	}
	cur := string(data)
	next := fn(cur)
	if next == cur {
		return nil
	}
	if err = f.Truncate(0); err != nil {
		return err
	}
	if _, err = f.WriteAt([]byte(next), 0); err != nil {
		return err
	}
	return f.Sync()
}

// ObserveClaude handles one synchronous hook of a Claude process started by
// `agentmgr claude` (launch). projectDir is CLAUDE_PROJECT_DIR as Claude set
// it for the hook. Subagent hooks bind nothing: only the top-level session
// owns schedules.
func (s Sessions) ObserveClaude(h ClaudeHook, launch, projectDir string) error {
	if launch == "" || h.AgentID != "" || protocol.ValidateResume(protocol.AgentClaude, h.SessionID) != nil || h.SessionID == "" {
		return nil
	}
	register := func() error {
		dir := projectDir
		if !filepath.IsAbs(dir) {
			dir = h.Cwd
		}
		if !filepath.IsAbs(dir) {
			return nil
		}
		return s.Register(h.SessionID, Registration{Cwd: dir})
	}
	switch h.Event {
	case "SessionStart":
		// Also after /clear, /resume and compaction: from now on this
		// process shows h.SessionID, and only its notices may wake it.
		if err := register(); err != nil {
			return err
		}
		return s.withLaunch(launch, func(string) string { return h.SessionID })
	case "SessionEnd":
		return s.withLaunch(launch, func(cur string) string {
			if cur == h.SessionID {
				return ""
			}
			return cur
		})
	case "PreToolUse":
		if err := register(); err != nil {
			return err
		}
		path, err := s.toolPath(launch, h.ToolID)
		if err != nil {
			return err
		}
		if err := publish(path, []byte(h.SessionID), false); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	return nil
}

// claudeCall consumes the PreToolUse record of one MCP call.
func (s Sessions) claudeCall(launch, toolID string) (string, error) {
	path, err := s.toolPath(launch, toolID)
	if err != nil {
		return "", errIdentity
	}
	data, err := os.ReadFile(path)
	if err != nil || os.Remove(path) != nil {
		return "", protocol.Errorf(protocol.ErrCapabilityUnsupported, "no matching agentmgr PreToolUse hook for this Claude tool call; scheduling works only in the top-level session of `agentmgr claude`")
	}
	return string(data), nil
}

// ClaudeNotice takes one notice for session, but only while the Claude
// process (launch) still shows that session: after /clear or /resume a
// waiter of the previous session must not wake the new one. deliver runs
// under the launch lock, so a concurrent SessionStart cannot switch the
// session between the check and the hand-over.
func (s Sessions) ClaudeNotice(ctx context.Context, c *manager.Client, launch, session string, deliver func(string)) error {
	var err error
	lerr := s.withLaunch(launch, func(cur string) string {
		if cur != session || session == "" {
			return cur
		}
		err = s.TakeNotice(ctx, c, session, func(n protocol.ScheduledResult) error {
			deliver(Notice(n))
			return nil
		})
		return cur
	})
	return errors.Join(lerr, err)
}

// claudeLaunch reads the launch id agentmgr gives a Claude process.
func claudeLaunch() string { return strings.TrimSpace(os.Getenv("AGENTMGR_CLAUDE_LAUNCH")) }

// ReadClaudeHook decodes a hook's stdin.
func ReadClaudeHook(r io.Reader) (ClaudeHook, error) {
	var h ClaudeHook
	err := json.NewDecoder(io.LimitReader(r, 1<<20)).Decode(&h)
	return h, err
}
