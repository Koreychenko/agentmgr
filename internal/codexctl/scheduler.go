package codexctl

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

// Unlike worker events, schedules belong to a thread even when the TUI is
// showing another one. Never resume a closed thread to deliver a schedule.
func (b *Bridge) schedules(ctx context.Context) {
	sessions := turnsched.Sessions{Dir: b.StateDir, Agent: protocol.AgentCodex}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		raw, err := b.call(ctx, "thread/loaded/list", map[string]any{})
		if err != nil {
			continue
		}
		var list struct{ Data []string }
		if json.Unmarshal(raw, &list) != nil {
			continue
		}
		for _, id := range list.Data {
			err := sessions.Locked(b.Manager, id, func(c *manager.Client, _ string) error {
				ctx, cancel := context.WithTimeout(ctx, callTimeout)
				defer cancel()
				raw, err := b.call(ctx, "thread/read", map[string]any{"threadId": id})
				if err != nil {
					return err
				}
				var info struct{ Thread threadInfo }
				if err = json.Unmarshal(raw, &info); err != nil {
					return err
				}
				t := info.Thread
				if t.ID != id || t.Ephemeral || t.ParentThreadID != "" || t.AttachedToThreadID != "" || t.AgentRole != "" {
					return nil
				}
				idle := t.Status.Type == "idle"
				if !idle && t.Status.Type != "active" {
					return nil
				}
				return turnsched.Poll(ctx, c, idle, func() string { return protocol.NewID("input") }, func(r protocol.ScheduledRun) error {
					// turn/start can steer an ordinary turn that wins the idle race.
					// The native queue always assigns a distinct user input instead.
					_, err := b.call(ctx, "thread/queue/add", map[string]any{"threadId": id, "clientUserMessageId": r.AttemptID, "input": []map[string]string{{"type": "text", "text": turnsched.Prompt(r)}}})
					return err
				}, func(r protocol.ScheduledRun) (protocol.ScheduledReceipt, error) { return b.inspect(ctx, id, r, idle) })
			})
			if err != nil && ctx.Err() == nil {
				b.Log.Debug("scheduler postponed", "thread", id, "err", err)
			}
		}
	}
}

type nativeTurn struct {
	ID, Status, ItemsView string
	Items                 []struct{ Type, ClientID, Text, Phase string }
	Error                 *struct{ Message string }
}

func (t nativeTurn) result(r protocol.ScheduledRun) (protocol.ScheduledReceipt, bool) {
	var out protocol.ScheduledReceipt
	users := 0
	match := false
	for _, item := range t.Items {
		if item.Type == "userMessage" {
			users++
			match = match || item.ClientID == r.AttemptID
		}
	}
	if !match && (r.TurnID == "" || r.TurnID != t.ID) {
		return out, false
	}
	if t.ID == "" || !match || users != 1 || (r.TurnID != "" && r.TurnID != t.ID) {
		return protocol.ScheduledReceipt{TurnID: r.TurnID, Outcome: "ambiguous", Error: "Codex turn contains competing or mismatched input"}, true
	}
	out.TurnID = t.ID
	switch t.Status {
	case "inProgress":
		if r.TurnID == "" {
			out.Outcome = "admitted"
		}
	case "completed":
		out.Outcome = "no_text"
		// Commentary and intermediate tool steps are not the final answer.
		for i := len(t.Items) - 1; i >= 0; i-- {
			it := t.Items[i]
			if it.Type == "agentMessage" && it.Phase != "commentary" {
				if it.Text != "" {
					out.Outcome, out.Text = "replied", it.Text
				}
				break
			}
			if it.Type != "reasoning" && it.Type != "agentMessage" {
				break
			}
		}
	case "interrupted":
		out.Outcome = "interrupted"
	case "failed":
		out.Outcome = "failed"
		if t.Error != nil {
			out.Error = t.Error.Message
		}
	default:
		out.Outcome, out.Error = "ambiguous", "unknown Codex turn status"
	}
	return out, true
}

func (b *Bridge) inspect(ctx context.Context, id string, r protocol.ScheduledRun, idle bool) (protocol.ScheduledReceipt, error) {
	var none protocol.ScheduledReceipt
	// Check the queue first: a transition to history between the two reads is safe.
	params := map[string]any{"threadId": id}
	for {
		raw, err := b.call(ctx, "thread/queue/list", params)
		if err != nil {
			return none, err
		}
		var q struct {
			Data       []struct{ ClientUserMessageID string }
			NextCursor string
		}
		if err = json.Unmarshal(raw, &q); err != nil {
			return none, err
		}
		for _, item := range q.Data {
			if item.ClientUserMessageID == r.AttemptID {
				return none, nil
			}
		}
		if q.NextCursor == "" {
			break
		}
		params["cursor"] = q.NextCursor
	}
	params = map[string]any{"threadId": id, "itemsView": "full", "limit": 8}
	for {
		raw, err := b.call(ctx, "thread/turns/list", params)
		if err != nil {
			return none, err
		}
		var page struct {
			Data       []nativeTurn
			NextCursor string
		}
		if err = json.Unmarshal(raw, &page); err != nil {
			return none, err
		}
		for _, turn := range page.Data {
			if turn.ItemsView != "full" {
				return none, errors.New("Codex did not return full turn items")
			}
			if out, ok := turn.result(r); ok {
				return out, nil
			}
		}
		if page.NextCursor == "" || !idle {
			break
		}
		params["cursor"] = page.NextCursor
	}
	if !idle {
		return none, nil
	}
	return protocol.ScheduledReceipt{Outcome: "ambiguous", Error: "input absent from Codex queue and turn history"}, nil
}
