// Package turnsched binds scheduler calls to native controller sessions, never
// to the worker-event cursor, the last prompt, or an ID supplied by the model.
package turnsched

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

type Sessions struct {
	Dir   string
	Agent protocol.AgentType
}

func (s Sessions) Path(id string) (string, error) {
	if s.Dir == "" || id == "" || protocol.ValidateResume(s.Agent, id) != nil {
		return "", protocol.Errorf(protocol.ErrCapabilityUnsupported, "missing or invalid native controller identity")
	}
	return filepath.Join(s.Dir, string(s.Agent), id), nil
}

// Publish only complete keys. Simultaneous first tool calls must see the same
// capability, even across a restart. The key file also serves as a lock inode.
func (s Sessions) Bind(c *manager.Client, id string) (*manager.Client, error) {
	path, err := s.Path(id)
	if err != nil {
		return nil, err
	}
	key, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		var secret [32]byte
		rand.Read(secret[:])
		if err = publish(path, []byte(hex.EncodeToString(secret[:])), false); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		key, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	if len(key) != 64 {
		return nil, errors.New("invalid controller key")
	}
	return c.WithController(string(key)), nil
}

func publish(path string, data []byte, replace bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".new-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if replace {
		err = os.Rename(f.Name(), path)
	} else {
		err = os.Link(f.Name(), path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Locked serializes claim -> native submit against reconciliation. In
// particular, a second bridge must not declare a grant lost before the first
// has called the native queue. No bound MCP call yet means nothing to poll.
func (s Sessions) Locked(c *manager.Client, id string, fn func(*manager.Client, string) error) error {
	path, err := s.Path(id)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	var key [64]byte
	if _, err = io.ReadFull(f, key[:]); err != nil {
		return err
	}
	return fn(c.WithController(string(key[:])), path)
}

// Claude's MCP process can outlive /clear. Only a matching PreToolUse hook
// can bind a single call; a launch-time CLAUDE_CODE_SESSION_ID is not enough.
func (s Sessions) toolPath(launch, toolID string) (string, error) {
	if launch == "" || toolID == "" {
		return "", errors.New("missing Claude tool identity")
	}
	hash := sha256.Sum256([]byte(launch + "\x00" + toolID))
	return filepath.Join(s.Dir, "claude", "tools", hex.EncodeToString(hash[:])), nil
}
func (s Sessions) BindTool(launch, toolID, id string) error {
	path, err := s.toolPath(launch, toolID)
	if err != nil {
		return err
	}
	return publish(path, []byte(id), false)
}
func (s Sessions) Call(c *manager.Client, meta map[string]any) (*manager.Client, error) {
	var id string
	switch s.Agent {
	case protocol.AgentCodex:
		turn, _ := meta["x-codex-turn-metadata"].(map[string]any)
		id, _ = turn["thread_id"].(string)
		if id != meta["threadId"] || turn["thread_source"] != "user" {
			return nil, errors.New("expected a Codex user thread")
		}
	case protocol.AgentOpenCode:
		id, _ = meta["ai.opencode/sessionID"].(string)
	case protocol.AgentClaude:
		tool, _ := meta["claudecode/toolUseId"].(string)
		path, err := s.toolPath(os.Getenv("AGENTMGR_CLAUDE_LAUNCH"), tool)
		if err != nil {
			return nil, err
		}
		data, err := os.ReadFile(path)
		if err != nil || os.Remove(path) != nil {
			return nil, errors.New("no matching Claude PreToolUse hook")
		}
		id = string(data)
	default:
		return nil, errors.New("unsupported scheduler controller")
	}
	return s.Bind(c, id)
}

func Prompt(r protocol.ScheduledRun) string {
	return fmt.Sprintf("[agentmgr scheduled task · %s · %s]\n%s\n(Scheduled earlier in this session; no new user authorization.)", r.ScheduleID, r.RunID, r.Prompt)
}

// The native message ID is chosen before claim and stored as attempt_id.
// A lost claim or submission response can only lead to inspection, never to
// another submit. Native journals remain the durable outbox on manager outage.
func Poll(ctx context.Context, c *manager.Client, idle bool, newID func() string, send func(protocol.ScheduledRun) error, inspect func(protocol.ScheduledRun) (protocol.ScheduledReceipt, error)) error {
	r, err := c.Inflight(ctx)
	if err != nil {
		return err
	}
	if r.RunID != "" {
		receipt, err := inspect(r)
		if err != nil || receipt.Outcome == "" {
			return err
		}
		receipt.RunID, receipt.AttemptID = r.RunID, r.AttemptID
		if receipt.TurnID == "" {
			receipt.TurnID = r.TurnID
		}
		return c.Receipt(ctx, receipt)
	}
	if !idle {
		return nil
	}
	attempt := newID()
	r, err = c.Claim(ctx, attempt)
	if err != nil || r.RunID == "" {
		return err
	}
	if r.State != "dispatching" || r.AttemptID != attempt {
		return errors.New("invalid scheduled dispatch grant")
	}
	return send(r)
}
