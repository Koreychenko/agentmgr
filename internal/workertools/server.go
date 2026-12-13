// Package workertools is the MCP server injected into Claude Code workers. It
// gives the worker explicit tools to ask the controller a question and to
// report task completion; each call blocks on the host supervisor until the
// controller decides. Permission prompts reach the controller through Claude
// Code's PermissionRequest hook (see hook.go).
package workertools

import (
	"context"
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

type completeArgs struct {
	Summary string `json:"summary"`
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

// caller sends one blocking request to the host supervisor.
type caller = func(context.Context, link.WorkerRequest) (link.WorkerReply, error)

// dial connects to the host supervisor for the given session.
func dial(ctx context.Context, sessionID, socket string) (caller, func(), error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, nil, fmt.Errorf("connect supervisor: %w", err)
	}
	conn := link.NewConn(c, c, c)
	go func() { _ = conn.Serve(ctx, nil) }()
	call := func(ctx context.Context, req link.WorkerRequest) (link.WorkerReply, error) {
		req.SessionID = sessionID
		var out link.WorkerReply
		err := conn.Call(ctx, link.OpWorkerRequest, req, &out)
		return out, err
	}
	return call, func() { _ = conn.Close() }, nil
}

// Run serves worker-tools over stdio for the given session.
func Run(ctx context.Context, sessionID, socket string) error {
	call, closeFn, err := dial(ctx, sessionID, socket)
	if err != nil {
		return err
	}
	defer closeFn()
	return newServer(call).Run(ctx, &mcp.StdioTransport{})
}

func newServer(call caller) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "agentmgr-worker", Version: "dev"}, nil)
	mcp.AddTool(s, mcpschema.Tool[askArgs, any]("ask_controller", "Ask the controlling agent (and through it the user) a question and wait for the answer. Use this instead of asking in plain text whenever you need a decision or information."),
		func(ctx context.Context, _ *mcp.CallToolRequest, in askArgs) (*mcp.CallToolResult, any, error) {
			r, err := call(ctx, link.WorkerRequest{Kind: "question", Text: in.Question, Options: in.Options})
			if err != nil {
				return nil, nil, err
			}
			return text(r.Text), nil, nil
		})
	mcp.AddTool(s, mcpschema.Tool[completeArgs, any]("report_task_complete", "Report that the whole delegated task is finished, with a short summary. Call once, at the very end."),
		func(ctx context.Context, _ *mcp.CallToolRequest, in completeArgs) (*mcp.CallToolResult, any, error) {
			if _, err := call(ctx, link.WorkerRequest{Kind: "task_complete", Text: in.Summary}); err != nil {
				return nil, nil, err
			}
			return text("recorded"), nil, nil
		})
	return s
}
