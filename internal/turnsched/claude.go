package turnsched

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

type ClaudeHook struct {
	Launch    string `json:"-"`
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id"`
	Event     string `json:"hook_event_name"`
	Source    string `json:"source"`
	PromptID  string `json:"prompt_id"`
	ToolID    string `json:"tool_use_id"`
	Prompt    string `json:"prompt"`
	Answer    string `json:"last_assistant_message"`
}

// A waiter can survive /clear. Never put the scheduled text in its stderr.
// A matching synchronous hook must consume the wake and record prompt_id
// before returning the text to Claude. Only that prompt's Stop owns the reply.
type claudeState struct {
	Launch, Busy, Marker, Context, Waiter string
	Receipt                               protocol.ScheduledReceipt
}

func readClaude(path string) (claudeState, error) {
	var state claudeState
	data, err := os.ReadFile(path + ".json")
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &state)
	}
	return state, err
}
func (a *claudeState) save(path string) error {
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return publish(path+".json", data, true)
}
func (a *claudeState) ambiguous() {
	if a.Receipt.RunID != "" && (a.Receipt.Outcome == "" || a.Receipt.Outcome == "admitted") {
		a.Receipt.Outcome = "ambiguous"
		a.Receipt.Error = "Claude wake or final prompt could not be verified"
	}
	a.Marker, a.Context = "", ""
}
func (a *claudeState) submit(h ClaudeHook) string {
	idle := a.Busy == ""
	a.Busy = h.PromptID
	if a.Receipt.Outcome == "admitted" && h.PromptID != a.Receipt.TurnID {
		a.ambiguous()
	}
	if a.Marker == "" {
		return ""
	}
	if !strings.HasPrefix(h.Prompt, "<task-notification>\n<summary>Stop hook feedback</summary>\n</task-notification>\n<system-reminder>\nStop hook blocking error from command ") || !strings.HasSuffix(h.Prompt, `": `+a.Marker+"\n\n</system-reminder>") {
		a.ambiguous()
		return ""
	}
	if !idle || h.PromptID == "" {
		a.ambiguous()
		return ""
	}
	text := a.Context
	a.Marker, a.Context = "", ""
	a.Receipt.TurnID, a.Receipt.Outcome = h.PromptID, "admitted"
	return text
}
func (a *claudeState) stop(h ClaudeHook) {
	if h.PromptID == "" || a.Busy != h.PromptID {
		return
	}
	a.Busy = ""
	if a.Receipt.Outcome != "admitted" || a.Receipt.TurnID != h.PromptID {
		return
	}
	switch {
	case h.Event == "Interrupt":
		a.Receipt.Outcome = "interrupted"
	case h.Event == "StopFailure":
		a.Receipt.Outcome = "failed"
	case h.Answer == "":
		a.Receipt.Outcome = "no_text"
	default:
		a.Receipt.Outcome, a.Receipt.Text = "replied", h.Answer
	}
}

// A failed manager POST leaves a durable receipt, never another dispatch.
func (a *claudeState) flush(ctx context.Context, c *manager.Client, path string) error {
	if a.Receipt.Outcome == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := c.Receipt(ctx, a.Receipt); err != nil {
		return err
	}
	if a.Receipt.Outcome == "admitted" {
		return nil
	}
	a.Receipt = protocol.ScheduledReceipt{}
	return a.save(path)
}

func (s Sessions) ObserveClaude(ctx context.Context, c *manager.Client, h ClaudeHook) (string, error) {
	if h.Event == "SessionStart" {
		if _, err := s.Bind(c, h.SessionID); err != nil {
			return "", err
		}
	}
	var text string
	err := s.Locked(c, h.SessionID, func(c *manager.Client, path string) error {
		a, err := readClaude(path)
		if err != nil {
			return err
		}
		if h.Event == "SessionStart" {
			if h.Source == "compact" && a.Launch == h.Launch {
				return nil
			}
			a.ambiguous()
			a.Launch, a.Busy = h.Launch, ""
		} else {
			if a.Launch != h.Launch {
				return nil
			}
			switch h.Event {
			case "PreToolUse":
				return s.BindTool(h.Launch, h.ToolID, h.SessionID)
			case "UserPromptSubmit":
				text = a.submit(h)
			case "Stop", "StopFailure", "Interrupt":
				a.stop(h)
			case "SessionEnd":
				a.ambiguous()
				a.Launch = ""
			default:
				return nil
			}
		}
		// Supersede any waiter that slept through a whole short turn.
		a.Waiter = ""
		if err := a.save(path); err != nil {
			return err
		}
		_ = a.flush(ctx, c, path)
		return nil
	})
	return text, err
}

func (s Sessions) WaitClaude(ctx context.Context, c *manager.Client, h ClaudeHook) string {
	// Sync and async hooks for the same event may start in either order.
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	waiter := protocol.NewID("waiter")
	armed := false
	for {
		select {
		case <-ctx.Done():
			return ""
		case <-ticker.C:
		}
		var marker string
		done := true
		err := s.Locked(c, h.SessionID, func(c *manager.Client, path string) error {
			a, err := readClaude(path)
			if err != nil {
				return err
			}
			if a.Launch != h.Launch || a.Busy != "" || a.Marker != "" {
				return nil
			}
			if !armed {
				a.Waiter = waiter
				if err := a.save(path); err != nil {
					return err
				}
				armed = true
			} else if a.Waiter != waiter {
				return nil
			}
			done = false
			ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			if err := a.flush(ctx, c, path); err != nil {
				return err
			}
			return Poll(ctx, c, true, func() string { return protocol.NewID("wake") }, func(r protocol.ScheduledRun) error {
				a.Marker = "[agentmgr scheduled turn] " + protocol.NewID("signal")
				a.Context = Prompt(r)
				a.Receipt = protocol.ScheduledReceipt{RunID: r.RunID, AttemptID: r.AttemptID}
				if err := a.save(path); err != nil {
					return err
				}
				marker = a.Marker
				return nil
			}, func(r protocol.ScheduledRun) (protocol.ScheduledReceipt, error) {
				// No corresponding local evidence: the grant reply was lost.
				return protocol.ScheduledReceipt{Outcome: "ambiguous", Error: "missing Claude wake record"}, nil
			})
		})
		if err == nil && (done || marker != "") {
			return marker
		}
	}
}
