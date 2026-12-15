// Package hermes drives Hermes Agent (Nous Research) through its ACP server,
// `hermes acp` (https://hermesagent.com/docs/user-guide/features/acp).
//
// Verified against hermes-agent 0.19.0 with agent-client-protocol 0.9.0:
//   - initialize: loadSession, sessionCapabilities {fork, list, resume}; the ACP
//     extra (`hermes-agent[acp]`) must be installed, and `hermes-agent[mcp]` for
//     session-scoped MCP servers;
//   - session/new registers mcpServers for the session, so the controller tools
//     come from agentmgr worker-tools (the hermes-acp toolset has no clarify tool);
//   - dangerous commands and file edits ask session/request_permission with
//     options allow_once / allow_session / allow_always / deny / deny_always
//     (edits: allow_once / deny); Hermes denies on its own after 60 s;
//   - PromptResponse.usage counts the whole session; session/cancel ends the
//     turn with stopReason cancelled, and Hermes prepends the cancelled prompt
//     to the next one;
//   - a provider failure ends the turn with end_turn and a message Hermes
//     writes itself ("API call failed after N retries: ..."), recognised here;
//   - steer is unsupported: `/steer` answers inside the running turn's message
//     stream and, racing the turn's end, queues the text inside Hermes.
//
// Approval policy stays with the user's Hermes configuration (approvals.mode in
// $HERMES_HOME/config.yaml); the adapter never selects an "always" option and
// drops HERMES_YOLO_MODE from the worker's environment.
package hermes

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/acp"
)

func profile() acp.Profile {
	return acp.Profile{
		Name:              "hermes",
		Args:              []string{"acp"},
		WorkerTools:       true,
		UsageCumulative:   true,
		PermissionTimeout: 60 * time.Second,
		FailureText:       isFailure,
		AuthHint:          "configure a provider for the supervisor's user with `hermes model` (or `hermes setup`)",
		Env:               withoutYOLO,
		// Hermes' session/resume silently creates a new session for an
		// unknown ID and session/load answers {} for one, so the loaded
		// session is confirmed from its provenance.
		Load:     true,
		LoadedID: loadedID,
	}
}

// failureText matches the final messages Hermes writes itself when the model
// provider fails (agent/conversation_loop.py); over ACP they arrive as an
// ordinary end_turn.
var failureText = regexp.MustCompile(`^(API call failed after \d+ retries: |Billing or credits exhausted: )`)

func isFailure(text string) bool { return failureText.MatchString(text) }

// withoutYOLO drops the environment switch that auto-approves every command.
func withoutYOLO(env []string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if !strings.HasPrefix(kv, "HERMES_YOLO_MODE=") {
			out = append(out, kv)
		}
	}
	return out
}

// Starter returns an adapter.Starter for the given hermes binary.
// loadedID is the ACP session Hermes reports in session/load's
// _meta.hermes.sessionProvenance.acpSessionId.
func loadedID(result []byte) string {
	var r struct {
		Meta struct {
			Hermes struct {
				SessionProvenance struct {
					ACPSessionID string `json:"acpSessionId"`
				} `json:"sessionProvenance"`
			} `json:"hermes"`
		} `json:"_meta"`
	}
	_ = json.Unmarshal(result, &r)
	return r.Meta.Hermes.SessionProvenance.ACPSessionID
}

func Starter(binary string) adapter.Starter {
	return acp.Starter(binary, profile())
}
