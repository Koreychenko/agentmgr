// Package opencodectl delivers manager events into an interactive OpenCode
// (2.x) session.
//
// `agentmgr opencode` runs a private `opencode serve` on loopback with a
// random password and the normal OpenCode TUI connected to it
// (`opencode --server URL`). The Bridge is a second client of that server's
// HTTP API: it follows the server's event stream (GET /api/event, SSE) to
// learn which session the user works in, and posts each batch of events to
// that session as a user message with delivery "queue"
// (POST /api/session/:id/prompt). OpenCode itself holds a queued message
// until the agent has finished its current work and then starts a turn with
// it, so delivery never interrupts the user and needs no polling. The turn
// and its reply show up in the TUI; permission requests raised in it go to
// the TUI, i.e. to the user.
//
// OpenCode has no API that names the session a TUI shows. The server is
// private to one TUI, so the target is the root session the user last
// prompted, created or viewed through it; the session given with --session
// (or the one --continue resumes) is the target from the start.
package opencodectl

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/eventmsg"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

const callTimeout = 30 * time.Second

// MetadataKey marks the messages the bridge sends (stored on the message;
// the model does not see it).
const MetadataKey = "agentmgr"

// Bridge connects the manager's event stream to the OpenCode TUI's session.
type Bridge struct {
	URL         string // the private server, e.g. http://127.0.0.1:41234
	Password    string // its OPENCODE_PASSWORD
	Manager     *manager.Client
	Log         *slog.Logger
	OutageAfter time.Duration
	// Session is the session the TUI opens with, if known (--session).
	Session string
	// HTTP is the client for the server (default: a plain client).
	HTTP *http.Client

	mu       sync.Mutex
	target   string          // session events are delivered to
	roots    map[string]bool // session id -> is a root session (no parent)
	inflight string          // message id queued in OpenCode, not delivered yet
	pending  map[string]any  // its request body, re-sent (same id) to wake the session
	queue    []item          // events waiting for delivery, in sequence order
	ackSeq   int64           // bookkeeping events after the queue's last item
	wake     chan struct{}
}

type item struct {
	text string
	seq  int64 // 0 for notices that are not manager events
}

// Target returns the session events are currently delivered to.
func (b *Bridge) Target() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.target
}

// Run follows the server's events and the manager's, delivering until ctx is
// done; it returns early if the OpenCode server's event stream cannot be
// reached at all.
func (b *Bridge) Run(ctx context.Context) error {
	if b.HTTP == nil {
		b.HTTP = &http.Client{}
	}
	b.mu.Lock()
	b.roots = map[string]bool{}
	b.wake = make(chan struct{}, 1)
	b.target = b.Session
	b.mu.Unlock()
	connected := make(chan struct{})
	serverErr := make(chan error, 1)
	go func() { serverErr <- b.events(ctx, connected) }()
	select {
	case <-connected:
	case err := <-serverErr:
		return err
	case <-ctx.Done():
		return nil
	}
	go b.follow(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-serverErr:
			return err
		case <-b.wake:
		case <-time.After(30 * time.Second): // retry a failed delivery
		}
		if err := b.deliver(ctx); err != nil && ctx.Err() == nil {
			b.Log.Debug("delivery postponed", "err", err)
		}
	}
}

func (b *Bridge) signal() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *Bridge) auth(r *http.Request) {
	r.SetBasicAuth("opencode", b.Password)
}

// call performs one JSON request against the server and decodes {"data":…}.
func (b *Bridge) call(ctx context.Context, method, path string, body, out any) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.URL+path, rd)
	if err != nil {
		return err
	}
	b.auth(req)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if resp.StatusCode >= 300 {
		return &StatusError{Status: resp.StatusCode, Body: strings.TrimSpace(string(data))}
	}
	if out == nil || len(data) == 0 {
		return nil
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	return json.Unmarshal(env.Data, out)
}

// StatusError is a non-2xx answer of the OpenCode server.
type StatusError struct {
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("opencode server: HTTP %d: %s", e.Status, clip(e.Body, 300))
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

type serverEvent struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// events reads the server's SSE stream, reconnecting while the server lives.
func (b *Bridge) events(ctx context.Context, connected chan struct{}) error {
	once := sync.Once{}
	failures := 0
	for ctx.Err() == nil {
		err := b.stream(ctx, func() { once.Do(func() { close(connected) }) })
		if ctx.Err() != nil {
			return nil
		}
		failures++
		b.Log.Warn("opencode event stream ended", "err", err)
		if failures >= 30 {
			return fmt.Errorf("opencode event stream: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	return nil
}

func (b *Bridge) stream(ctx context.Context, connected func()) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.URL+"/api/event", nil)
	if err != nil {
		return err
	}
	b.auth(req)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := b.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return &StatusError{Status: resp.StatusCode}
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 32<<20)
	var data bytes.Buffer
	for sc.Scan() {
		line := sc.Bytes()
		switch {
		case len(line) == 0:
			if data.Len() > 0 {
				var ev serverEvent
				if json.Unmarshal(data.Bytes(), &ev) == nil {
					if ev.Type == "server.connected" {
						connected()
						b.signal()
					}
					b.observe(ctx, ev)
				}
				data.Reset()
			}
		case bytes.HasPrefix(line, []byte("data:")):
			data.Write(bytes.TrimPrefix(bytes.TrimPrefix(line, []byte("data:")), []byte(" ")))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.EOF
}

// observe follows the user's session from the server's events.
func (b *Bridge) observe(ctx context.Context, ev serverEvent) {
	var d struct {
		SessionID string `json:"sessionID"`
		ParentID  string `json:"parentID"`
		InboxID   string `json:"inboxID"`
		Item      struct {
			Type    string `json:"type"`
			Payload struct {
				Metadata map[string]any `json:"metadata"`
			} `json:"payload"`
		} `json:"item"`
	}
	_ = json.Unmarshal(ev.Data, &d)
	switch ev.Type {
	case "session.created":
		b.mu.Lock()
		b.roots[d.SessionID] = d.ParentID == ""
		b.mu.Unlock()
		if d.ParentID == "" {
			b.retarget(d.SessionID, "created")
		}
	case "session.forked": // a fork made in the TUI (e.g. --fork) is opened there
		if b.isRoot(ctx, d.SessionID) {
			b.retarget(d.SessionID, "forked")
		}
	case "session.viewed":
		if b.isRoot(ctx, d.SessionID) {
			b.retarget(d.SessionID, "viewed")
		}
	case "session.inbox.enqueued":
		if d.Item.Type != "user" || d.Item.Payload.Metadata[MetadataKey] != nil {
			return // our own message, or not the user's
		}
		if b.isRoot(ctx, d.SessionID) {
			b.retarget(d.SessionID, "prompted")
		}
	case "session.inbox.delivered", "session.inbox.cancelled":
		// cancelled: the user removed the queued message in the TUI; that is
		// their decision, the events are not offered again.
		b.mu.Lock()
		done := d.InboxID != "" && d.InboxID == b.inflight
		if done {
			b.inflight = ""
		}
		b.mu.Unlock()
		if done {
			if ev.Type == "session.inbox.cancelled" {
				b.Log.Info("queued message cancelled in OpenCode", "message", d.InboxID)
			}
			b.signal()
		}
	case "session.execution.interrupted", "session.execution.failed":
		// OpenCode keeps queued input pending when a turn is interrupted or
		// fails, until the session's next prompt. Posting the same message
		// again (same id, so no duplicate) wakes the session to deliver it.
		b.mu.Lock()
		body, target := b.pending, b.target
		wake := d.SessionID == target && b.inflight != "" && body != nil
		b.mu.Unlock()
		if wake {
			go b.rewake(ctx, target, body)
		}
	case "session.deleted":
		b.mu.Lock()
		if b.target == d.SessionID {
			b.target, b.inflight = "", ""
		}
		b.mu.Unlock()
	}
}

func (b *Bridge) retarget(id, why string) {
	if id == "" {
		return
	}
	b.mu.Lock()
	changed := b.target != id
	if changed {
		b.target = id
		b.inflight = "" // a message queued in another session waits there
	}
	b.mu.Unlock()
	if changed {
		b.Log.Info("delivering to session", "session", id, "because", why)
		b.signal()
	}
}

// rewake re-posts the pending message after the session settled.
func (b *Bridge) rewake(ctx context.Context, target string, body map[string]any) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(500 * time.Millisecond):
	}
	b.mu.Lock()
	still := b.target == target && b.inflight == body["id"]
	b.mu.Unlock()
	if !still {
		return
	}
	if err := b.call(ctx, http.MethodPost, "/api/session/"+url.PathEscape(target)+"/prompt", body, nil); err != nil {
		b.Log.Warn("could not wake the session for a queued message", "session", target, "err", err)
		return
	}
	b.Log.Info("woke the session for a queued message", "session", target, "message", body["id"])
}

// isRoot reports whether a session has no parent (subagent sessions do).
func (b *Bridge) isRoot(ctx context.Context, id string) bool {
	if id == "" {
		return false
	}
	b.mu.Lock()
	root, ok := b.roots[id]
	b.mu.Unlock()
	if ok {
		return root
	}
	var s struct {
		ParentID string `json:"parentID"`
	}
	if err := b.call(ctx, http.MethodGet, "/api/session/"+url.PathEscape(id), nil, &s); err != nil {
		b.Log.Debug("session lookup failed", "session", id, "err", err)
		return false
	}
	b.mu.Lock()
	b.roots[id] = s.ParentID == ""
	b.mu.Unlock()
	return s.ParentID == ""
}

// deliver posts everything queued as one message, unless an earlier one has
// not reached the agent yet (it then goes in the next batch).
func (b *Bridge) deliver(ctx context.Context) error {
	b.mu.Lock()
	if len(b.queue) == 0 {
		b.mu.Unlock()
		return nil
	}
	if b.target == "" {
		b.mu.Unlock()
		return errors.New("no OpenCode session yet")
	}
	if b.inflight != "" {
		b.mu.Unlock()
		return errors.New("an earlier message is still queued in OpenCode")
	}
	target := b.target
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
	id := NewMessageID()
	body := map[string]any{
		"id":       id,
		"text":     strings.Join(texts, "\n\n"),
		"delivery": "queue",
		"metadata": map[string]any{MetadataKey: map[string]any{"through_sequence": ack}},
	}
	var err error
	for attempt := 0; attempt < 3; attempt++ { // the same id makes retries safe
		if err = b.call(ctx, http.MethodPost, "/api/session/"+url.PathEscape(target)+"/prompt", body, nil); err == nil {
			break
		}
		var se *StatusError
		if errors.As(err, &se) && se.Status < 500 {
			break
		}
	}
	if err != nil {
		b.mu.Lock()
		b.queue = append(batch, b.queue...)
		b.ackSeq = max(b.ackSeq, ack)
		var se *StatusError
		if errors.As(err, &se) && se.Status == http.StatusNotFound && b.target == target {
			b.target = "" // the session is gone; wait for the user's next one
		}
		b.mu.Unlock()
		return err
	}
	b.mu.Lock()
	if b.target == target {
		b.inflight, b.pending = id, body
	}
	b.mu.Unlock()
	b.Log.Info("delivered", "session", target, "message", id, "events", len(batch), "through", ack)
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

const base62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

var idMu sync.Mutex
var idLast, idCounter int64

// LatestRoot returns the most recently updated root session in dir, the one
// OpenCode's --continue picks, or "" if there is none.
func (b *Bridge) LatestRoot(ctx context.Context, dir string) (string, error) {
	if b.HTTP == nil {
		b.HTTP = &http.Client{}
	}
	var list []struct {
		ID string `json:"id"`
	}
	q := url.Values{"directory": {dir}, "parentID": {"null"}, "order": {"desc"}, "limit": {"1"}}
	if err := b.call(ctx, http.MethodGet, "/api/session?"+q.Encode(), nil, &list); err != nil {
		return "", err
	}
	if len(list) == 0 {
		return "", nil
	}
	return list[0].ID, nil
}

// NewMessageID returns an OpenCode message ID in OpenCode's own ascending
// format: "msg_", 12 hex digits of (milliseconds·4096 + counter) and 14
// random base62 characters, so it sorts after the session's earlier messages.
func NewMessageID() string {
	idMu.Lock()
	now := time.Now().UnixMilli()
	if now != idLast {
		idLast, idCounter = now, 0
	}
	idCounter++
	v := now*0x1000 + idCounter
	idMu.Unlock()
	var rnd [14]byte
	_, _ = rand.Read(rnd[:])
	var b strings.Builder
	b.WriteString("msg_")
	fmt.Fprintf(&b, "%012x", v&0xffffffffffff)
	for _, c := range rnd {
		b.WriteByte(base62[int(c)%62])
	}
	return b.String()
}

// NewPassword returns a random server password.
func NewPassword() string {
	var b [32]byte
	_, _ = rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}
