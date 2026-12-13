package workertools

import (
	"context"
	"encoding/json"
	"io"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// hookInput is the part of Claude Code's PermissionRequest hook input that
// agentmgr uses.
type hookInput struct {
	HookEventName         string            `json:"hook_event_name"`
	ToolName              string            `json:"tool_name"`
	ToolInput             json.RawMessage   `json:"tool_input"`
	PermissionSuggestions []json.RawMessage `json:"permission_suggestions"`
}

// RunPermissionHook handles one PermissionRequest hook call: it reads the
// hook input, sends the request with Claude Code's own permission
// suggestions to the controller, waits for the decision and writes it as the
// hook's decision. Whatever goes wrong becomes an explicit deny; Claude Code
// also denies on its own if the hook fails, times out or prints nothing,
// because a headless worker has no other way to approve.
func RunPermissionHook(ctx context.Context, sessionID, socket string, stdin io.Reader, stdout io.Writer) error {
	var in hookInput
	if err := json.NewDecoder(stdin).Decode(&in); err != nil {
		return writeDecision(stdout, deny("agentmgr could not read the permission request: "+err.Error()))
	}
	call, closeFn, err := dial(ctx, sessionID, socket)
	if err != nil {
		return writeDecision(stdout, deny("permission request could not be resolved: "+err.Error()))
	}
	defer closeFn()
	return writeDecision(stdout, decide(ctx, call, in))
}

// decide routes one permission request to the controller and maps the reply
// to a hook decision.
func decide(ctx context.Context, call caller, in hookInput) map[string]any {
	if in.HookEventName != "PermissionRequest" {
		return deny("agentmgr permission hook called for " + in.HookEventName)
	}
	if in.ToolName == "" || len(in.ToolInput) == 0 || in.ToolInput[0] != '{' {
		return deny("agentmgr permission hook requires a tool name and input object")
	}
	req := link.WorkerRequest{Kind: "permission", Action: in.ToolName, Input: in.ToolInput}
	for _, s := range in.PermissionSuggestions {
		req.PermissionOptions = append(req.PermissionOptions, protocol.PermissionOption{Update: s})
	}
	r, err := call(ctx, req)
	switch {
	case err != nil:
		return deny("permission request could not be resolved: " + err.Error())
	case !r.Allow:
		msg := r.Message
		if msg == "" {
			msg = "denied by the controlling agent"
		}
		return deny(msg)
	}
	d := map[string]any{"behavior": "allow"}
	if len(r.UpdatedPermissions) > 0 {
		d["updatedPermissions"] = r.UpdatedPermissions
	}
	return d
}

func deny(msg string) map[string]any { return map[string]any{"behavior": "deny", "message": msg} }

func writeDecision(w io.Writer, decision map[string]any) error {
	return json.NewEncoder(w).Encode(map[string]any{"hookSpecificOutput": map[string]any{
		"hookEventName": "PermissionRequest",
		"decision":      decision,
	}})
}
