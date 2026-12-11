package workertools

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/link"
)

func connect(t *testing.T, call func(context.Context, link.WorkerRequest) (link.WorkerReply, error)) *mcp.ClientSession {
	t.Helper()
	st, ct := mcp.NewInMemoryTransports()
	if _, err := newServer(call).Connect(context.Background(), st, nil); err != nil {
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

func TestPermissionPromptAcceptsObjectInputAndFormatsDecision(t *testing.T) {
	allow := true
	cs := connect(t, func(_ context.Context, r link.WorkerRequest) (link.WorkerReply, error) {
		return link.WorkerReply{Allow: allow, Message: "no"}, nil
	})
	args := map[string]any{"tool_name": "Bash", "input": map[string]any{"command": "ls"}}
	var d map[string]any
	_ = json.Unmarshal([]byte(callText(t, cs, "permission_prompt", args)), &d)
	if d["behavior"] != "allow" || d["updatedInput"].(map[string]any)["command"] != "ls" {
		t.Fatalf("allow decision = %v", d)
	}
	allow = false
	_ = json.Unmarshal([]byte(callText(t, cs, "permission_prompt", args)), &d)
	if d["behavior"] != "deny" || d["message"] != "no" {
		t.Fatalf("deny decision = %v", d)
	}
}
