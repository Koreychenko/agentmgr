// Package workertools is the MCP server injected into Claude Code workers. It
// gives the worker explicit tools to ask the controller a question, to route
// permission prompts to the controller, and to report task completion; each
// call blocks on the host supervisor until the controller decides.
package workertools

import (
	"context"
	"encoding/json"
	"fmt"
	"net"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/mcpschema"

	"github.com/koreychenko/agentmgr/internal/link"
)

type askArgs struct {
	Question string   `json:"question" jsonschema:"the question for the controlling agent / user"`
	Options  []string `json:"options,omitempty" jsonschema:"optional suggested answers"`
}

type permArgs struct {
	ToolName  string          `json:"tool_name"`
	Input     json.RawMessage `json:"input"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
}

type completeArgs struct {
	Summary string `json:"summary"`
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

// Options select the tools served.
type Options struct {
	// NoPermissionPrompt omits permission_prompt, which only Claude Code calls;
	// ACP agents ask permission over the protocol itself.
	NoPermissionPrompt bool
}

// Run serves worker-tools over stdio for the given session.
func Run(ctx context.Context, sessionID, socket string, opts Options) error {
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return fmt.Errorf("connect supervisor: %w", err)
	}
	conn := link.NewConn(c, c, c)
	go func() { _ = conn.Serve(ctx, nil) }()
	defer conn.Close()

	call := func(ctx context.Context, req link.WorkerRequest) (link.WorkerReply, error) {
		req.SessionID = sessionID
		var out link.WorkerReply
		err := conn.Call(ctx, link.OpWorkerRequest, req, &out)
		return out, err
	}
	return newServer(call, opts).Run(ctx, &mcp.StdioTransport{})
}

type linkReq = link.WorkerRequest
type linkReply = link.WorkerReply

func newServer(call func(context.Context, link.WorkerRequest) (link.WorkerReply, error), opts Options) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "agentmgr-worker", Version: "dev"}, nil)
	mcp.AddTool(s, mcpschema.Tool[askArgs, any]("ask_controller", "Ask the controlling agent (and through it the user) a question and wait for the answer. Use this instead of asking in plain text whenever you need a decision or information."),
		func(ctx context.Context, _ *mcp.CallToolRequest, in askArgs) (*mcp.CallToolResult, any, error) {
			r, err := call(ctx, link.WorkerRequest{Kind: "question", Text: in.Question, Options: in.Options})
			if err != nil {
				return nil, nil, err
			}
			return text(r.Text), nil, nil
		})
	if !opts.NoPermissionPrompt {
		addPermissionPrompt(s, call)
	}
	mcp.AddTool(s, mcpschema.Tool[completeArgs, any]("report_task_complete", "Report that the whole delegated task is finished, with a short summary. Call once, at the very end."),
		func(ctx context.Context, _ *mcp.CallToolRequest, in completeArgs) (*mcp.CallToolResult, any, error) {
			if _, err := call(ctx, link.WorkerRequest{Kind: "task_complete", Text: in.Summary}); err != nil {
				return nil, nil, err
			}
			return text("recorded"), nil, nil
		})
	return s
}

func addPermissionPrompt(s *mcp.Server, call func(context.Context, link.WorkerRequest) (link.WorkerReply, error)) {
	mcp.AddTool(s, mcpschema.Tool[permArgs, any]("permission_prompt", "Permission prompt handler used by Claude Code; routes the request to the controlling agent."),
		func(ctx context.Context, _ *mcp.CallToolRequest, in permArgs) (*mcp.CallToolResult, any, error) {
			r, err := call(ctx, link.WorkerRequest{Kind: "permission", Action: in.ToolName, Input: in.Input})
			var decision map[string]any
			switch {
			case err != nil:
				decision = map[string]any{"behavior": "deny", "message": "permission request could not be resolved: " + err.Error()}
			case r.Allow:
				decision = map[string]any{"behavior": "allow", "updatedInput": in.Input}
			default:
				msg := r.Message
				if msg == "" {
					msg = "denied by the controlling agent"
				}
				decision = map[string]any{"behavior": "deny", "message": msg}
			}
			b, _ := json.Marshal(decision)
			return text(string(b)), nil, nil
		})
}
