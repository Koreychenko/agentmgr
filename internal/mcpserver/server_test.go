package mcpserver

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/manager"
)

func TestToolsListedAndManagerDownIsToolError(t *testing.T) {
	ctx := context.Background()
	srv := New(manager.NewClient(filepath.Join(t.TempDir(), "absent.sock")))
	st, ct := mcp.NewInMemoryTransports()
	if _, err := srv.Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	tools, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"start_session": true, "list_sessions": true, "get_session": true, "send_message": true,
		"answer_question": true, "resolve_permission": true, "interrupt_run": true, "close_session": true, "get_result": true, "get_events": true}
	for _, tl := range tools.Tools {
		delete(want, tl.Name)
	}
	if len(want) != 0 {
		t.Fatalf("missing tools: %v", want)
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "list_sessions", Arguments: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError || !strings.Contains(res.Content[0].(*mcp.TextContent).Text, "manager_unavailable") {
		t.Fatalf("expected manager_unavailable tool error, got %+v", res.Content)
	}
}
