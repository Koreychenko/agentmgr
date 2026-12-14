// Package opencode drives OpenCode (https://opencode.ai) through its ACP
// server, `opencode acp` (https://opencode.ai/docs/acp).
//
// Verified against OpenCode 2.5.1 (official release, ACP SDK 1.6.0):
//   - `opencode acp` starts its own private ("standalone") OpenCode server as a
//     child process tied to it by a lease pipe; nothing is shared with the
//     user's background service, and the worker's process group ends both;
//   - initialize: loadSession, sessionCapabilities {close, delete, fork, list,
//     resume}, _meta.steering.supported; session/new honours stdio
//     mcpServers per session (agentmgr worker-tools: ask_controller,
//     report_task_complete);
//   - the native question tool asks through elicitation/create (form mode)
//     when the client advertises clientCapabilities.elicitation.form; the
//     adapter turns each form field into a controller question;
//   - permissions follow the user's OpenCode rules (`permissions` with
//     effect "ask"); requests offer once / always / reject (kinds allow_once,
//     allow_always, reject_once), and only once or reject is ever chosen.
//     Requests from subagents reach the client too. A denial ends OpenCode's
//     turn (stopReason cancelled; ACP cannot carry a reason that would let the
//     model continue), which is reported as a completed run with a note;
//   - subagents always run in the background and outlive the turn that started
//     them; with clientCapabilities._meta["opencode/child-session-updates"]
//     their status arrives as opencode/session/child_update. Their permission
//     requests and questions reach the client after the turn, and when they
//     finish OpenCode resumes the parent on its own, without a turn boundary
//     over ACP. The adapter keeps the run open until they finish and then
//     sends one agentmgr turn that joins the parent's continuation, so its
//     final answer and end are observed;
//   - session/prompt's usage counts the turn's own steps (not subagents);
//     inputTokens excludes cachedReadTokens;
//   - provider failures fail session/prompt with a JSON-RPC error (auth: -32000);
//   - _session/steering adds input to a running turn (steer);
//   - session/resume reattaches a stored session by its exact ID
//     (ses_ + 26 characters) in the same directory, without replaying it.
//
// Approval policy stays with the user's OpenCode configuration; the adapter
// passes no --auto flag and changes no OpenCode settings.
package opencode

import (
	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/acp"
)

func profile() acp.Profile {
	return acp.Profile{
		Name:                    "opencode",
		Args:                    []string{"acp"},
		WorkerTools:             true,
		UsagePerTurn:            true,
		UsageInputExcludesCache: true,
		Elicitation:             true,
		Resume:                  true,
		Steering:                true,
		DenialEndsTurn:          true,
		ChildSessions:           true,
		AuthHint:                "sign the supervisor's user in to a provider with `opencode auth login` (or configure one in its OpenCode config)",
	}
}

// Starter returns an adapter.Starter for the given opencode binary.
func Starter(binary string) adapter.Starter {
	return acp.Starter(binary, profile())
}
