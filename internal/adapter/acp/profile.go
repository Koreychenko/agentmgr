// Package acp drives one Agent Client Protocol (ACP v1, https://agentclientprotocol.com)
// session per worker process over stdio: newline-delimited JSON-RPC 2.0.
//
// The client side implemented here:
//   - initialize advertises no client capabilities (no fs/*, no terminal/*), so the
//     agent runs its own tools and asks for consent with session/request_permission;
//   - session/new creates the native session; with Profile.WorkerTools the agentmgr
//     worker-tools MCP server (ask_controller, report_task_complete) is passed in
//     mcpServers;
//   - every turn is one session/prompt request whose response carries stopReason;
//     session/update notifications stream text, tool calls and usage meanwhile;
//   - session/cancel interrupts the turn; pending permission requests are then
//     answered with the cancelled outcome, as the protocol requires.
//
// Permission requests are never decided by the adapter: only the controller's
// answer selects an option, and only an option of kind allow_once or reject_once.
package acp

import (
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

// Profile describes how one agent CLI speaks ACP.
type Profile struct {
	// Name is the agent's name in error messages ("cline", "hermes").
	Name string
	// Args start the ACP server, e.g. ["--acp"] or ["acp"].
	Args []string
	// WorkerTools passes agentmgr's worker-tools MCP server to session/new. Set
	// it only for agents that honour session-scoped mcpServers.
	WorkerTools bool
	// UsageCumulative means session/prompt's (unstable) usage field counts the
	// whole session rather than the turn.
	UsageCumulative bool
	// PermissionTimeout is how long the agent itself waits for a permission
	// answer before denying on its own (0: no known limit). After it the request
	// is reported withdrawn instead of staying open for the controller.
	PermissionTimeout time.Duration
	// SilentFailures means the agent ends a turn with end_turn but no output at
	// all when its model provider fails; such a turn is reported as failed.
	SilentFailures bool
	// FailureText recognises a turn that ended with end_turn but whose final
	// message is the agent's own report of a failure (e.g. provider errors).
	FailureText func(text string) bool
	// AuthHint explains how to authenticate when session/new reports auth_required.
	AuthHint string
	// Env adjusts the inherited environment (e.g. drops auto-approval switches).
	Env func([]string) []string
}

// Starter returns an adapter.Starter running binary with profile.
func Starter(binary string, profile Profile) adapter.Starter {
	return start(binary, profile)
}
