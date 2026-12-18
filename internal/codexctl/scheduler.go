package codexctl

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

// schedules registers the project directory of every loaded top-level thread
// (so its first schedule_task can be bound) and delivers each thread's own
// scheduled-run notices into that thread, and only while it is loaded and
// idle. Scheduled work never runs here: the daemon ran it as an isolated Codex
// worker; a thread only receives a bounded notice of the stored result.
// Closed threads are never resumed to deliver: their notices wait until the
// user opens the thread again.
func (b *Bridge) schedules(ctx context.Context) {
	sessions := turnsched.Sessions{Dir: b.StateDir, Agent: protocol.AgentCodex}
	n := &notices{held: map[string]protocol.ScheduledResult{}, joined: map[string]bool{}}
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		if err := b.scheduleTick(ctx, sessions, n); err != nil && ctx.Err() == nil {
			b.Log.Debug("scheduled notices postponed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// notices holds the bridge's scheduler state. held are notices taken from the
// manager that Codex explicitly refused to start (never one whose start may
// have happened), by their own thread.
type notices struct {
	held   map[string]protocol.ScheduledResult
	joined map[string]bool
}

func (b *Bridge) scheduleTick(ctx context.Context, sessions turnsched.Sessions, n *notices) error {
	raw, err := b.call(ctx, "thread/loaded/list", map[string]any{})
	if err != nil {
		return err
	}
	var list struct {
		Data []string `json:"data"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return err
	}
	for _, id := range list.Data {
		t, err := b.readThread(ctx, id)
		if err != nil || !topLevel(t) {
			continue
		}
		if filepath.IsAbs(t.Cwd) {
			if err := sessions.Register(id, turnsched.Registration{Cwd: t.Cwd}); err != nil {
				b.Log.Debug("register thread", "thread", id, "err", err)
			}
		}
		if t.Status.Type != "idle" {
			continue
		}
		if held, ok := n.held[id]; ok {
			b.offerNotice(ctx, n, id, held)
			continue
		}
		err = sessions.TakeNotice(ctx, b.Manager, id, func(r protocol.ScheduledResult) error {
			b.offerNotice(ctx, n, id, r)
			return nil
		})
		if err != nil && ctx.Err() == nil {
			b.Log.Debug("take scheduled notice", "thread", id, "err", err)
		}
	}
	return nil
}

func (b *Bridge) readThread(ctx context.Context, id string) (threadInfo, error) {
	raw, err := b.call(ctx, "thread/read", map[string]any{"threadId": id})
	if err != nil {
		return threadInfo{}, err
	}
	var t struct {
		Thread threadInfo `json:"thread"`
	}
	if err := json.Unmarshal(raw, &t); err != nil {
		return threadInfo{}, err
	}
	if t.Thread.ID != id {
		return threadInfo{}, errors.New("thread/read returned another thread")
	}
	return t.Thread, nil
}

// topLevel is a persistent thread of the user, not a helper, review or
// subagent thread.
func topLevel(t threadInfo) bool {
	return t.ID != "" && !t.Ephemeral && t.ParentThreadID == "" && t.AttachedToThreadID == "" && t.AgentRole == ""
}

// offerNotice starts a turn with the notice in its own thread. A refusal by
// Codex keeps the notice for that thread; an unknown outcome (lost connection,
// timeout) does not, so a notice is never shown twice.
func (b *Bridge) offerNotice(ctx context.Context, n *notices, id string, r protocol.ScheduledResult) {
	err := b.startNotice(ctx, n, id, r)
	var refused *RPCError
	switch {
	case err == nil:
		delete(n.held, id)
		b.Log.Info("delivered scheduled notice", "thread", id, "run", r.RunID, "attempt", r.AttemptID)
	case errors.As(err, &refused):
		n.held[id] = r
		b.Log.Debug("scheduled notice refused, kept for its thread", "thread", id, "run", r.RunID, "err", err)
	default:
		delete(n.held, id)
		b.Log.Warn("scheduled notice may not have been shown; the result stays readable with get_scheduled_result", "thread", id, "run", r.RunID, "err", err)
	}
}

func (b *Bridge) startNotice(ctx context.Context, n *notices, id string, r protocol.ScheduledResult) error {
	b.turnMu.Lock()
	defer b.turnMu.Unlock()
	// Still idle: never start a notice turn over the user's own turn.
	t, err := b.readThread(ctx, id)
	if err != nil {
		return &RPCError{Method: "thread/read", Message: err.Error()}
	}
	if t.Status.Type != "idle" {
		return &RPCError{Method: "thread/read", Message: "thread is busy"}
	}
	b.mu.Lock()
	joined := n.joined[id] || b.thread == id
	b.mu.Unlock()
	if !joined {
		if _, err := b.call(ctx, "thread/resume", map[string]any{"threadId": id}); err != nil {
			return &RPCError{Method: "thread/resume", Message: err.Error()}
		}
		n.joined[id] = true
	}
	_, err = b.call(ctx, "turn/start", map[string]any{
		"threadId": id,
		"input":    []map[string]any{{"type": "text", "text": turnsched.Notice(r)}},
	})
	return err
}
