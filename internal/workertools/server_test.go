package workertools

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/link"
)

func connect(t *testing.T, call func(context.Context, link.WorkerRequest) (link.WorkerReply, error)) *mcp.ClientSession {
	return connectWith(t, call, Options{})
}

func connectWith(t *testing.T, call func(context.Context, link.WorkerRequest) (link.WorkerReply, error), opts Options) *mcp.ClientSession {
	t.Helper()
	st, ct := mcp.NewInMemoryTransports()
	if _, err := newServer(call, opts).Connect(context.Background(), st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t"}, nil).Connect(context.Background(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func callText(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError {
		t.Fatalf("%s returned tool error: %+v", name, res.Content[0])
	}
	return res.Content[0].(*mcp.TextContent).Text
}

func TestAskControllerReturnsAnswer(t *testing.T) {
	var got link.WorkerRequest
	cs := connect(t, func(_ context.Context, r link.WorkerRequest) (link.WorkerReply, error) {
		got = r
		return link.WorkerReply{Text: "blue"}, nil
	})
	if txt := callText(t, cs, "ask_controller", map[string]any{"question": "color?", "options": []string{"red", "blue"}}); txt != "blue" {
		t.Fatalf("answer = %q", txt)
	}
	if got.Kind != "question" || got.Text != "color?" || len(got.Options) != 2 {
		t.Fatalf("unexpected request %+v", got)
	}
}

// Permission prompts go through the PermissionRequest hook only; a second
// channel would ask the controller twice for one tool call.
func TestToolsAreExactlyAskAndComplete(t *testing.T) {
	cs := connect(t, func(context.Context, link.WorkerRequest) (link.WorkerReply, error) { return link.WorkerReply{}, nil })
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, tl := range res.Tools {
		got[tl.Name] = true
	}
	if len(got) != 2 || !got["ask_controller"] || !got["report_task_complete"] {
		t.Fatalf("tools = %v, want exactly {ask_controller, report_task_complete}", got)
	}
}

func TestNoPermissionPromptOmitsTool(t *testing.T) {
	cs := connectWith(t, func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
		return link.WorkerReply{}, nil
	}, Options{NoPermissionPrompt: true})
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
	}
	if len(names) != 2 || names[0] == "permission_prompt" || names[1] == "permission_prompt" {
		t.Fatalf("tools = %v, want ask_controller and report_task_complete only", names)
	}
}
