package opencodectl

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

// schedules delivers the scheduled-run notices of the root session the user
// works in through this TUI, to that session only. Scheduled work never runs
// here: the daemon ran it as an isolated OpenCode worker; the session only
// receives a bounded notice of the stored result, queued like the user's own
// input so it never interrupts a turn. A session the user is not in keeps
// its notices until they return to it.
func (b *Bridge) schedules(ctx context.Context) {
	sessions := b.sessions()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	registered := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		id := b.Target()
		if id == "" {
			continue
		}
		if !registered[id] {
			if b.registerSession(ctx, id) == nil {
				registered[id] = true
			}
		}
		err := sessions.TakeNotice(ctx, b.Manager, id, func(r protocol.ScheduledResult) error {
			b.postNotice(ctx, id, r)
			return nil
		})
		if err != nil && ctx.Err() == nil {
			b.Log.Debug("take scheduled notice", "session", id, "err", err)
		}
	}
}

func (b *Bridge) sessions() turnsched.Sessions {
	return turnsched.Sessions{Dir: b.StateDir, Agent: protocol.AgentOpenCode}
}

// registerSession records a root session's project directory, as the server
// reports it, so its schedule_task can be bound to it.
func (b *Bridge) registerSession(ctx context.Context, id string) error {
	var s struct {
		ID        string `json:"id"`
		ParentID  string `json:"parentID"`
		Directory string `json:"directory"`
	}
	if err := b.call(ctx, http.MethodGet, "/api/session/"+url.PathEscape(id), nil, &s); err != nil {
		return err
	}
	if s.ID != "" && s.ID != id {
		return errors.New("session lookup returned another session")
	}
	if s.ParentID != "" {
		return errors.New("not a root session")
	}
	dir := s.Directory
	if !filepath.IsAbs(dir) {
		dir = b.Dir
	}
	return b.sessions().Register(id, turnsched.Registration{Cwd: dir})
}

// postNotice queues the notice in its own session. Retries reuse one message
// id, so OpenCode stores it at most once; the notice is not taken again.
func (b *Bridge) postNotice(ctx context.Context, id string, r protocol.ScheduledResult) {
	body := map[string]any{
		"id":       NewMessageID(),
		"text":     turnsched.Notice(r),
		"delivery": "queue",
		"metadata": map[string]any{MetadataKey: map[string]any{"scheduled_run": r.RunID, "attempt": r.AttemptID}},
	}
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = b.call(ctx, http.MethodPost, "/api/session/"+url.PathEscape(id)+"/prompt", body, nil); err == nil {
			b.Log.Info("delivered scheduled notice", "session", id, "run", r.RunID, "attempt", r.AttemptID)
			return
		}
		var se *StatusError
		if errors.As(err, &se) && se.Status < 500 {
			break
		}
		select {
		case <-ctx.Done():
			attempt = 3
		case <-time.After(time.Second):
		}
	}
	b.Log.Warn("scheduled notice may not have been shown; the result stays readable with get_scheduled_result", "session", id, "run", r.RunID, "err", err)
}
