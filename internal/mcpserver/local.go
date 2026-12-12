package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/manager"
)

// Local calls the controller tools in-process, without an MCP transport to the
// caller. It backs `agentmgr tools` / `agentmgr call`, which hosts that cannot
// be given an MCP server (an OMP session started by `agentmgr omp`) use instead.
type Local struct {
	cs *mcp.ClientSession
}

// NewLocal connects an in-memory MCP client to a fresh server.
func NewLocal(ctx context.Context, c *manager.Client) (*Local, error) {
	ct, st := mcp.NewInMemoryTransports()
	if _, err := New(c).Connect(ctx, st, nil); err != nil {
		return nil, err
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "agentmgr-local", Version: Version}, nil).Connect(ctx, ct, nil)
	if err != nil {
		return nil, err
	}
	return &Local{cs: cs}, nil
}

// Close ends the in-memory session.
func (l *Local) Close() error { return l.cs.Close() }

// ToolSpec is a tool definition in a host-neutral shape.
type ToolSpec struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	InputSchema any    `json:"inputSchema"`
}

// Tools lists the controller tools.
func (l *Local) Tools(ctx context.Context) ([]ToolSpec, error) {
	res, err := l.cs.ListTools(ctx, nil)
	if err != nil {
		return nil, err
	}
	out := make([]ToolSpec, 0, len(res.Tools))
	for _, t := range res.Tools {
		out = append(out, ToolSpec{Name: t.Name, Description: t.Description, InputSchema: t.InputSchema})
	}
	return out, nil
}

// Call invokes one tool with JSON arguments.
func (l *Local) Call(ctx context.Context, name string, args json.RawMessage) (*mcp.CallToolResult, error) {
	var a map[string]any
	if len(args) > 0 {
		if err := json.Unmarshal(args, &a); err != nil {
			return nil, fmt.Errorf("arguments: %w", err)
		}
	}
	return l.cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: a})
}
