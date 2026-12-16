package opencodectl

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

func (b *Bridge) selection() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.selected
}

func (b *Bridge) schedules(ctx context.Context) {
	sessions := turnsched.Sessions{Dir: b.StateDir, Agent: protocol.AgentOpenCode}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		id := b.selection()
		if id == "" {
			continue
		}
		err := sessions.Locked(b.Manager, id, func(c *manager.Client, _ string) error {
			ctx, cancel := context.WithTimeout(ctx, callTimeout)
			defer cancel()
			path := "/api/session/" + url.PathEscape(id)
			var session struct {
				ID, ParentID string
				Time         struct{ Busy, Idle int64 }
			}
			if err := b.call(ctx, http.MethodGet, path, nil, &session); err != nil {
				return err
			}
			if session.ID != id || session.ParentID != "" || b.selection() != id {
				return nil
			}
			idle := session.Time.Idle >= session.Time.Busy
			return turnsched.Poll(ctx, c, idle, NewMessageID, func(r protocol.ScheduledRun) error {
				if b.selection() != id {
					return c.Receipt(ctx, protocol.ScheduledReceipt{RunID: r.RunID, AttemptID: r.AttemptID, Outcome: "deferred"})
				}
				// Never use the worker outbox: it can retry or change targets.
				return b.call(ctx, http.MethodPost, path+"/prompt", map[string]any{"id": r.AttemptID, "text": turnsched.Prompt(r), "delivery": "queue", "metadata": map[string]any{MetadataKey: map[string]any{"scheduled": true}}}, nil)
			}, func(r protocol.ScheduledRun) (protocol.ScheduledReceipt, error) {
				return b.scheduledResult(ctx, path, r, idle)
			})
		})
		if err != nil && ctx.Err() == nil {
			b.Log.Debug("scheduler postponed", "session", id, "err", err)
		}
	}
}

type journalMessage struct {
	ID, Type, Finish, Outcome string
	Time                      struct{ Completed int64 }
	Content                   []struct{ Type, Text string }
}

// OpenCode 2.x does not put a parent input ID on assistant messages. Walk
// newest first, retaining only the interval ending at the next user or idle.
// A tool step is not a final answer. Reject overlapping input on either side.
type interval struct {
	terminal              *journalMessage
	mixed, bounded, found bool
	outcome               string
}

func (w *interval) visit(m *journalMessage, input string) bool {
	if w.found {
		if m.Type != "idle" && !(m.Type == "assistant" && m.Finish == "stop" && m.Time.Completed != 0) {
			w.mixed = true
		}
		return true
	}
	switch m.Type {
	case "user", "idle":
		if m.Type == "user" && m.ID == input {
			w.found = true
			return false
		}
		*w = interval{bounded: true, outcome: m.Outcome}
	case "assistant":
		switch {
		case m.Time.Completed == 0:
			w.mixed = true
		case m.Finish == "stop":
			if w.terminal != nil || w.mixed {
				w.mixed = true
			}
			w.terminal = m
		case m.Finish != "tool-calls" || w.terminal == nil:
			w.mixed = true
		}
	default:
		w.mixed = true
	}
	return false
}

func (w interval) result(r protocol.ScheduledRun, idle bool) protocol.ScheduledReceipt {
	out := protocol.ScheduledReceipt{TurnID: r.TurnID}
	if w.found {
		out.TurnID = r.AttemptID
		if !w.bounded && !idle {
			if r.TurnID == "" {
				out.Outcome = "admitted"
			}
			return out
		}
		if w.outcome == "failed" || w.outcome == "interrupted" {
			out.Outcome = w.outcome
			return out
		}
		if !w.mixed && w.terminal != nil && (w.outcome == "" || w.outcome == "succeeded") {
			var text strings.Builder
			for _, part := range w.terminal.Content {
				if part.Type == "text" {
					text.WriteString(part.Text)
				}
			}
			out.Text = text.String()
			out.Outcome = "no_text"
			if out.Text != "" {
				out.Outcome = "replied"
			}
			return out
		}
	} else if !idle {
		return out
	}
	out.Outcome, out.Error = "ambiguous", "missing or overlapping OpenCode input or response"
	return out
}

func (b *Bridge) scheduledResult(ctx context.Context, path string, r protocol.ScheduledRun, idle bool) (protocol.ScheduledReceipt, error) {
	var pending []struct{ ID string }
	if err := b.call(ctx, http.MethodGet, path+"/inbox", nil, &pending); err != nil {
		return protocol.ScheduledReceipt{}, err
	}
	for _, p := range pending {
		if p.ID == r.AttemptID {
			return protocol.ScheduledReceipt{}, nil
		}
	}
	var w interval
	var cursor string
	for {
		var page struct {
			Data   []journalMessage
			Cursor struct{ Next string }
		}
		endpoint := path + "/message?limit=32"
		if cursor != "" {
			endpoint += "&cursor=" + url.QueryEscape(cursor)
		}
		if err := b.request(ctx, http.MethodGet, endpoint, nil, &page); err != nil {
			return protocol.ScheduledReceipt{}, err
		}
		for i := range page.Data {
			if w.visit(&page.Data[i], r.AttemptID) {
				return w.result(r, idle), nil
			}
		}
		if len(page.Data) == 0 || page.Cursor.Next == "" || (!idle && !w.found) {
			return w.result(r, idle), nil
		}
		if cursor == page.Cursor.Next {
			return protocol.ScheduledReceipt{}, errors.New("OpenCode history cursor did not advance")
		}
		cursor = page.Cursor.Next
	}
}
