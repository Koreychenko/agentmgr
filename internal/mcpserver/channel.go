package mcpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/channel"
	"github.com/koreychenko/agentmgr/internal/manager"
)

// channelMethod is the Claude Code channel notification (research preview).
const channelMethod = "notifications/claude/channel"

const channelInstructions = Instructions + " Events from background workers arrive as <channel source=\"agentmgr\" event_type=... session_id=... run_id=...> messages; " +
	"act on them with these tools (answer_question, resolve_permission, send_message, ...). There is no reply tool: the channel only delivers events."

// RunChannel serves the controller tools over stdio as a Claude Code channel:
// besides the tools, manager events are pushed into the session as
// notifications/claude/channel messages once the client has initialized.
func RunChannel(ctx context.Context, c *manager.Client, log *slog.Logger, outageAfter time.Duration) error {
	t := &pushTransport{inner: &mcp.StdioTransport{}}
	var once sync.Once
	opts := &mcp.ServerOptions{
		Instructions: channelInstructions,
		Capabilities: &mcp.ServerCapabilities{Experimental: map[string]any{"claude/channel": map[string]any{}}},
		// Claude Code does not register a channel server that negotiates 2026-07-28.
		SupportedProtocolVersions: slices.DeleteFunc(mcp.SupportedProtocolVersions(), func(v string) bool { return v >= "2026-07-28" }),
		InitializedHandler: func(context.Context, *mcp.InitializedRequest) {
			once.Do(func() {
				f := &channel.Follower{Client: c, Deliver: t.push, Log: log, OutageAfter: outageAfter}
				go f.Run(ctx)
			})
		},
	}
	return newServer(c, opts).Run(ctx, t)
}

// pushTransport is a stdio transport that can also write server-initiated
// notifications the SDK has no API for.
type pushTransport struct {
	inner mcp.Transport
	mu    sync.Mutex
	conn  mcp.Connection
}

func (t *pushTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.conn = conn
	t.mu.Unlock()
	return conn, nil
}

func (t *pushTransport) push(ctx context.Context, m channel.Message) error {
	t.mu.Lock()
	conn := t.conn
	t.mu.Unlock()
	params, err := json.Marshal(map[string]any{"content": m.Content, "meta": m.Meta})
	if err != nil {
		return err
	}
	return conn.Write(ctx, &jsonrpc.Request{Method: channelMethod, Params: params})
}
