// Package cline drives the Cline CLI through its ACP mode, `cline --acp`
// (https://docs.cline.bot/usage/acp.md, https://docs.cline.bot/cli/cli-reference.md).
//
// Verified against cline 3.0.76:
//   - session/new needs credentials: those saved by `cline auth`, or CLINE_API_KEY
//     (with CLINE_PROVIDER to pick a provider other than Cline's own);
//     otherwise it fails with auth_required;
//   - session/new reports modes plan/act and the boolean config option
//     auto_approve (false by default; the adapter turns it off if it is on);
//   - tool calls ask session/request_permission with allow_once / allow_always /
//     reject_once; a rejected call is reported to the model as rejected;
//   - mcpServers passed to session/new are ignored (MCP servers live in Cline's
//     shared background hub), and Cline asks permission even for MCP tools, so
//     the controller tools are not attached: questions and explicit task
//     completion are unsupported, the turn's final message is the result;
//   - a model-provider failure ends the turn with end_turn and no output (the
//     error is only in Cline's session log), which the adapter reports as failed;
//   - no token usage is reported over ACP; session/cancel ends the turn.
package cline

import (
	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/acp"
)

func profile() acp.Profile {
	return acp.Profile{
		Name:           "cline",
		Args:           []string{"--acp"},
		SilentFailures: true,
		Load:           true, // Cline has no session/resume; unknown IDs fail with -32002
		AuthHint:       "authenticate the supervisor's user with `cline auth`, or set CLINE_API_KEY (and CLINE_PROVIDER) in its environment",
	}
}

// Starter returns an adapter.Starter for the given cline binary.
func Starter(binary string) adapter.Starter {
	return acp.Starter(binary, profile())
}
