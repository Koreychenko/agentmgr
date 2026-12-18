// Package codexctl delivers manager events into an interactive Codex session.
//
// `agentmgr codex` runs a private `codex app-server` and the normal Codex TUI
// connected to it (`codex --remote unix://...`). The Bridge is a second client
// of that app-server (JSON-RPC over WebSocket on the unix socket): it finds
// the TUI's thread and starts a turn carrying the events whenever the thread
// is idle. Turns and replies show up in the TUI; approval requests raised in
// those turns go to the TUI, i.e. to the user.
package codexctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/koreychenko/agentmgr/internal/eventmsg"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const callTimeout = 30 * time.Second

// Bridge connects the manager's event stream to the Codex TUI's thread.
type Bridge struct {
	Socket      string // app-server unix socket
	Manager     *manager.Client
	Log         *slog.Logger
	OutageAfter time.Duration
	// StateDir is the native controller registry (turnsched); when set, the
	// bridge registers each top-level thread's project directory and delivers
	// its scheduled-run notices into that thread only.
	StateDir string

	conn    *websocket.Conn
	turnMu  sync.Mutex // one bridge-started turn at a time
	mu      sync.Mutex
	nextID  int64
	pending map[int64]chan rpcMessage
	thread  string // thread events are delivered to
	idle    bool   // that thread has no active turn
	queue   []item // events waiting for delivery, in sequence order
	ackSeq  int64  // bookkeeping events after the queue's last item
	wake    chan struct{}
}

type item struct {
	text string
	seq  int64 // 0 for notices that are not manager events
}

type rpcMessage struct {
	ID     *int64          `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// Run connects (retrying until the app-server accepts) and delivers events
// until ctx is done or the connection is lost.
func (b *Bridge) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	b.pending = map[int64]chan rpcMessage{}
	b.wake = make(chan struct{}, 1)
	if err := b.dial(ctx); err != nil {
		return err
	}
	defer b.conn.CloseNow()
	readErr := make(chan error, 1)
	go func() { readErr <- b.read(ctx) }()
	if _, err := b.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]any{"name": "agentmgr", "version": "1"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}); err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if err := b.send(ctx, map[string]any{"method": "initialized"}); err != nil {
		return err
	}
	go b.follow(ctx)
	if b.StateDir != "" {
		go b.schedules(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErr:
			return err
		case <-b.wake:
		case <-time.After(5 * time.Second): // re-check: thread switched, missed notification
		}
		if err := b.deliver(ctx); err != nil && ctx.Err() == nil {
			b.Log.Debug("delivery postponed", "err", err)
		}
	}
}

func (b *Bridge) dial(ctx context.Context) error {
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", b.Socket)
	}}}
	var err error
	for i := 0; i < 150; i++ {
		b.conn, _, err = websocket.Dial(ctx, "ws://localhost/", &websocket.DialOptions{HTTPClient: hc})
		if err == nil {
			b.conn.SetReadLimit(64 << 20)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("connect to codex app-server: %w", err)
}

func (b *Bridge) signal() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *Bridge) send(ctx context.Context, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.conn.Write(ctx, websocket.MessageText, data)
}

func (b *Bridge) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	ch := make(chan rpcMessage, 1)
	b.pending[id] = ch
	b.mu.Unlock()
	defer func() { b.mu.Lock(); delete(b.pending, id); b.mu.Unlock() }()
	if err := b.send(ctx, map[string]any{"id": id, "method": method, "params": params}); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	select {
	case m := <-ch:
		if m.Error != nil {
			return nil, &RPCError{Method: method, Message: m.Error.Message}
		}
		return m.Result, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("%s: %w", method, ctx.Err())
	}
}

func (b *Bridge) read(ctx context.Context) error {
	for {
		_, data, err := b.conn.Read(ctx)
		if err != nil {
			return err
		}
		var m rpcMessage
		if json.Unmarshal(data, &m) != nil {
			continue
		}
		switch {
		case m.Method == "" && m.ID != nil:
			b.mu.Lock()
			ch := b.pending[*m.ID]
			b.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		case m.Method == "thread/status/changed":
			var p struct {
				ThreadID string `json:"threadId"`
				Status   struct {
					Type string `json:"type"`
				} `json:"status"`
			}
			_ = json.Unmarshal(m.Params, &p)
			b.mu.Lock()
			if p.ThreadID == b.thread {
				b.idle = p.Status.Type == "idle"
			}
			b.mu.Unlock()
			b.signal()
		case m.Method == "thread/started":
			b.signal() // the user may have opened a new thread (/new)
		}
	}
}

// RPCError is the app-server's explicit refusal of a request (as opposed to a
// lost connection or timeout, after which the outcome is unknown).
type RPCError struct {
	Method, Message string
}

func (e *RPCError) Error() string { return e.Method + ": " + e.Message }

type threadInfo struct {
	ID                 string `json:"id"`
	Cwd                string `json:"cwd"`
	Ephemeral          bool   `json:"ephemeral"`
	ParentThreadID     string `json:"parentThreadId"`
	AttachedToThreadID string `json:"attachedToThreadId"`
	AgentRole          string `json:"agentRole"`
	CreatedAt          int64  `json:"createdAt"`
	Status             struct {
		Type string `json:"type"`
	} `json:"status"`
}

// target returns the TUI's thread: the newest loaded top-level, persistent
// thread (helper threads such as approval reviews are ephemeral or children).
func (b *Bridge) target(ctx context.Context) (threadInfo, error) {
	res, err := b.call(ctx, "thread/loaded/list", map[string]any{})
	if err != nil {
		return threadInfo{}, err
	}
	var list struct {
		Data []string `json:"data"`
	}
	_ = json.Unmarshal(res, &list)
	var best threadInfo
	for _, id := range list.Data {
		r, err := b.call(ctx, "thread/read", map[string]any{"threadId": id})
		if err != nil {
			continue
		}
		var t struct {
			Thread threadInfo `json:"thread"`
		}
		if json.Unmarshal(r, &t) != nil || t.Thread.Ephemeral || t.Thread.ParentThreadID != "" ||
			t.Thread.AttachedToThreadID != "" || t.Thread.AgentRole != "" {
			continue
		}
		if best.ID == "" || t.Thread.CreatedAt >= best.CreatedAt {
			best = t.Thread
		}
	}
	if best.ID == "" {
		return best, errors.New("no codex thread yet")
	}
	return best, nil
}

// deliver starts one turn with everything queued, if the thread is idle.
func (b *Bridge) deliver(ctx context.Context) error {
	b.mu.Lock()
	empty := len(b.queue) == 0
	b.mu.Unlock()
	if empty {
		return nil
	}
	b.turnMu.Lock()
	defer b.turnMu.Unlock()
	t, err := b.target(ctx)
	if err != nil {
		return err
	}
	b.mu.Lock()
	switched := t.ID != b.thread
	b.mu.Unlock()
	if switched {
		// Join the thread to receive its status notifications.
		if _, err := b.call(ctx, "thread/resume", map[string]any{"threadId": t.ID}); err != nil {
			return err
		}
		b.mu.Lock()
		b.thread = t.ID
		b.mu.Unlock()
	}
	b.mu.Lock()
	b.idle = t.Status.Type == "idle" // fresh from thread/read; notifications only wake us
	if !b.idle {
		b.mu.Unlock()
		return errors.New("thread is busy")
	}
	batch := b.queue
	b.queue = nil
	ack := b.ackSeq
	b.ackSeq = 0
	b.mu.Unlock()

	texts := make([]string, len(batch))
	for i, it := range batch {
		texts[i] = it.text
		ack = max(ack, it.seq)
	}
	_, err = b.call(ctx, "turn/start", map[string]any{
		"threadId": t.ID,
		"input":    []map[string]any{{"type": "text", "text": strings.Join(texts, "\n\n")}},
	})
	if err != nil {
		// e.g. the user started a turn at the same moment: put the batch back.
		b.mu.Lock()
		b.queue = append(batch, b.queue...)
		b.ackSeq = max(b.ackSeq, ack)
		b.mu.Unlock()
		return err
	}
	if ack > 0 {
		if err := b.Manager.Ack(ctx, ack); err != nil {
			b.Log.Warn("ack failed", "sequence", ack, "err", err)
		}
	}
	return nil
}

func (b *Bridge) enqueue(it item) {
	b.mu.Lock()
	b.queue = append(b.queue, it)
	b.mu.Unlock()
	b.signal()
}

// follow reads the manager's event stream into the queue.
func (b *Bridge) follow(ctx context.Context) {
	cursor := int64(-1)
	var downSince time.Time
	reported := false
	for attempt := 0; ctx.Err() == nil; attempt++ {
		err := b.Manager.Stream(ctx, cursor, func(ev protocol.Event) error {
			if reported {
				b.enqueue(item{text: fmt.Sprintf("[agentmgr manager reachable again]\nThe manager was unreachable from %s to %s; events from that period are delivered now, but observation of workers may have been interrupted.",
					downSince.UTC().Format(time.RFC3339), time.Now().UTC().Format(time.RFC3339))})
			}
			downSince, reported, attempt = time.Time{}, false, 0
			if ev.Sequence <= cursor {
				return nil
			}
			cursor = ev.Sequence
			if eventmsg.Significant[ev.Type] {
				b.enqueue(item{text: eventmsg.Describe(ev), seq: ev.Sequence})
				return nil
			}
			b.mu.Lock()
			empty := len(b.queue) == 0
			if !empty {
				b.ackSeq = ev.Sequence // acknowledged together with the queued events
			}
			b.mu.Unlock()
			if empty {
				return b.Manager.Ack(ctx, ev.Sequence)
			}
			return nil
		})
		if ctx.Err() != nil {
			return
		}
		if downSince.IsZero() {
			downSince = time.Now()
		}
		if !reported && time.Since(downSince) >= b.OutageAfter {
			reported = true
			b.enqueue(item{text: fmt.Sprintf("[agentmgr manager unreachable]\nThe agent manager has not been reachable since %s (%v). Background worker results and questions cannot be delivered until it is back.",
				downSince.UTC().Format(time.RFC3339), err)})
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(min(attempt+1, 5)) * time.Second):
		}
	}
}
