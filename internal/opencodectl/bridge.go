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
	// StateDir is the native controller registry (turnsched); when set, the
	// bridge registers the project directory of the root session the user
	// works in and delivers that session's scheduled-run notices to it only.
	StateDir string
	// Dir is the absolute project directory the server was started in, used
	// when the server does not report a session's own directory.
	Dir string

	mu        sync.Mutex
	target    string             // session events are delivered to
	roots     map[string]bool    // session id -> is a root session (no parent)
	out       *outbox            // the message being posted or queued in OpenCode, not delivered yet
	reclaim   map[string]*outbox // messages withdrawn from a session the user left, by message id
	queue     []item             // events waiting for delivery, in sequence order
	ackSeq    int64              // bookkeeping events after the queue's last item
	connected bool               // the event stream has connected before
	wake      chan struct{}
}

// outbox is one message to OpenCode. It is registered before it is posted,
// so OpenCode's delivery event can never arrive before the bridge knows the
// id, and it keeps its id across retries, so a retry after an unclear failure
// (a timeout after OpenCode stored it) cannot duplicate it.
type outbox struct {
	id        string
	target    string
	body      map[string]any
	batch     []item
	ack       int64 // highest manager sequence covered, acknowledged once OpenCode accepted it
	posted    bool  // OpenCode accepted the POST
	delivered bool  // OpenCode delivered (or the user cancelled) it
	moved     bool  // the user moved to another session before it was accepted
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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if b.HTTP == nil {
		b.HTTP = &http.Client{}
	}
	b.mu.Lock()
	b.roots = map[string]bool{}
	b.reclaim = map[string]*outbox{}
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
	if b.StateDir != "" {
		go b.schedules(ctx)
	}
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
		err := b.stream(ctx, func() {
			failures = 0
			once.Do(func() { close(connected) })
		})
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
	// Only the events the bridge uses: fewer events, and OpenCode's
	// per-subscriber buffer cannot overflow with streamed output.
	q := url.Values{}
	for _, t := range observedEvents {
		q.Add("types", t)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.URL+"/api/event?"+q.Encode(), nil)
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
						b.mu.Lock()
						again := b.connected
						b.connected = true
						b.mu.Unlock()
						if again {
							// OpenCode does not replay events missed while the
							// stream was down: check the queued message.
							go b.recheck(ctx)
						}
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

// observedEvents are the server events the bridge reads.
var observedEvents = []string{"session.created", "session.forked", "session.viewed", "session.deleted",
	"session.inbox.enqueued", "session.inbox.delivered", "session.inbox.cancelled",
	"session.execution.interrupted", "session.execution.failed"}

// observe follows the user's session and the queued message from the
// server's events. Session lookups run off the stream's reader.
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
	follow := func(why string) {
		go func() {
			if b.isRoot(ctx, d.SessionID) {
				b.retarget(ctx, d.SessionID, why)
			}
		}()
	}
	switch ev.Type {
	case "session.created":
		b.mu.Lock()
		b.roots[d.SessionID] = d.ParentID == ""
		b.mu.Unlock()
		if d.ParentID == "" {
			b.retarget(ctx, d.SessionID, "created")
		}
	case "session.forked": // a fork made in the TUI (e.g. --fork) is opened there
		follow("forked")
	case "session.viewed":
		follow("viewed")
	case "session.inbox.enqueued":
		if d.Item.Type != "user" || d.Item.Payload.Metadata[MetadataKey] != nil {
			return // our own message, or not the user's
		}
		follow("prompted")
	case "session.inbox.delivered", "session.inbox.cancelled":
		b.settled(d.InboxID, ev.Type == "session.inbox.cancelled")
	case "session.execution.interrupted", "session.execution.failed":
		// OpenCode keeps queued input pending when a turn is interrupted or
		// fails, until the session's next prompt. Posting the same message
		// again (same id, so no duplicate) wakes the session to deliver it.
		b.mu.Lock()
		o := b.out
		wake := o != nil && o.posted && o.target == d.SessionID
		b.mu.Unlock()
		if wake {
			go b.rewake(ctx, o)
		}
	case "session.deleted":
		b.mu.Lock()
		if b.target == d.SessionID {
			b.target = ""
		}
		if o := b.out; o != nil && o.target == d.SessionID && o.posted {
			// Gone with its session: offered again in the next one.
			b.out = nil
			b.queue = append(append([]item{}, o.batch...), b.queue...)
		}
		b.mu.Unlock()
	}
}

// settled handles OpenCode's delivery or cancellation of a queued message.
func (b *Bridge) settled(id string, cancelled bool) {
	if id == "" {
		return
	}
	b.mu.Lock()
	if r := b.reclaim[id]; r != nil {
		delete(b.reclaim, id)
		if cancelled {
			// Withdrawn by us from a session the user left: offered again.
			b.queue = append(append([]item{}, r.batch...), b.queue...)
		}
		b.mu.Unlock()
		b.signal()
		return
	}
	o := b.out
	if o == nil || o.id != id {
		b.mu.Unlock()
		return
	}
	o.delivered = true
	b.out = nil
	b.mu.Unlock()
	if cancelled {
		// The user removed it from the queue in the UI: their decision.
		b.Log.Info("queued message cancelled in OpenCode", "message", id)
	}
	b.signal()
}

func (b *Bridge) retarget(ctx context.Context, id, why string) {
	if id == "" {
		return
	}
	b.mu.Lock()
	changed := b.target != id
	var withdraw *outbox
	if changed {
		b.target = id
		if o := b.out; o != nil && o.target != id {
			// Still queued in the session the user left: withdraw it there
			// and deliver its events here instead.
			b.out = nil
			if o.posted {
				b.reclaim[o.id] = o
				withdraw = o
			} else {
				o.moved = true // deliver() withdraws it once its POST settles
			}
		}
	}
	b.mu.Unlock()
	if withdraw != nil {
		go b.withdraw(ctx, withdraw)
	}
	if changed {
		b.Log.Info("delivering to session", "session", id, "because", why)
		b.signal()
		if b.StateDir != "" {
			// Before the user's first schedule_task in it.
			go b.registerSession(ctx, id)
		}
	}
}

// withdraw cancels a queued message in its session. OpenCode answers with
// session.inbox.cancelled if it was still queued (its events are then
// requeued, see settled) and does nothing if it was delivered meanwhile.
func (b *Bridge) withdraw(ctx context.Context, o *outbox) {
	err := b.call(ctx, http.MethodDelete, "/api/session/"+url.PathEscape(o.target)+"/inbox/"+url.PathEscape(o.id), nil, nil)
	if err == nil {
		return
	}
	var se *StatusError
	if errors.As(err, &se) && se.Status == http.StatusNotFound {
		// The session is gone, and the message with it.
		b.mu.Lock()
		if b.reclaim[o.id] == o {
			delete(b.reclaim, o.id)
			b.queue = append(append([]item{}, o.batch...), b.queue...)
		}
		b.mu.Unlock()
		b.signal()
		return
	}
	b.Log.Warn("could not withdraw a queued message from the session left", "session", o.target, "message", o.id, "err", err)
}

// recheck runs after the event stream reconnected: a message OpenCode no
// longer lists as pending was delivered (or cancelled) while the bridge was
// not listening.
func (b *Bridge) recheck(ctx context.Context) {
	b.mu.Lock()
	o := b.out
	b.mu.Unlock()
	if o == nil || !o.posted {
		return
	}
	var pending []struct {
		ID string `json:"id"`
	}
	if err := b.call(ctx, http.MethodGet, "/api/session/"+url.PathEscape(o.target)+"/inbox", nil, &pending); err != nil {
		var se *StatusError
		if !errors.As(err, &se) || se.Status != http.StatusNotFound {
			b.Log.Warn("could not check the queued message after reconnecting", "err", err)
			return
		}
	}
	for _, p := range pending {
		if p.ID == o.id {
			return
		}
	}
	b.settled(o.id, false)
}

// rewake re-posts the pending message after the session settled.
func (b *Bridge) rewake(ctx context.Context, o *outbox) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(500 * time.Millisecond):
	}
	b.mu.Lock()
	still := b.out == o
	b.mu.Unlock()
	if !still {
		return
	}
	if err := b.call(ctx, http.MethodPost, "/api/session/"+url.PathEscape(o.target)+"/prompt", o.body, nil); err != nil {
		b.Log.Warn("could not wake the session for a queued message", "session", o.target, "err", err)
		return
	}
	b.Log.Info("woke the session for a queued message", "session", o.target, "message", o.id)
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
// not reached the agent yet (it then goes in the next batch). A message whose
// POST failed is posted again with the same id first.
func (b *Bridge) deliver(ctx context.Context) error {
	b.mu.Lock()
	o := b.out
	switch {
	case o != nil && o.posted:
		b.mu.Unlock()
		return errors.New("an earlier message is still queued in OpenCode")
	case o != nil: // a failed POST, retried as it was
	case len(b.queue) == 0:
		b.mu.Unlock()
		return nil
	case b.target == "":
		b.mu.Unlock()
		return errors.New("no OpenCode session yet")
	default:
		o = &outbox{id: NewMessageID(), target: b.target, batch: b.queue, ack: b.ackSeq}
		b.queue, b.ackSeq = nil, 0
		texts := make([]string, len(o.batch))
		for i, it := range o.batch {
			texts[i] = it.text
			o.ack = max(o.ack, it.seq)
		}
		o.body = map[string]any{
			"id":       o.id,
			"text":     strings.Join(texts, "\n\n"),
			"delivery": "queue",
			"metadata": map[string]any{MetadataKey: map[string]any{"through_sequence": o.ack}},
		}
		b.out = o
	}
	b.mu.Unlock()

	var err error
	for attempt := 0; attempt < 3; attempt++ { // the same id makes retries safe
		if err = b.call(ctx, http.MethodPost, "/api/session/"+url.PathEscape(o.target)+"/prompt", o.body, nil); err == nil {
			break
		}
		var se *StatusError
		if errors.As(err, &se) && se.Status < 500 {
			break
		}
	}
	b.mu.Lock()
	if err != nil && o.delivered {
		err = nil // OpenCode delivered it, so it was stored; the error was the answer's
	}
	if err != nil {
		var se *StatusError
		gone := errors.As(err, &se) && se.Status == http.StatusNotFound
		if b.out == o && (gone || o.moved) {
			// The session is gone or was left: the events wait for the
			// current one (a moved message may still have been stored; it
			// is withdrawn below if so).
			b.out = nil
			b.queue = append(append([]item{}, o.batch...), b.queue...)
			if gone && b.target == o.target {
				b.target = ""
			}
		}
		moved := o.moved && !gone
		b.mu.Unlock()
		if moved {
			b.reclaimMoved(ctx, o)
		}
		return err
	}
	o.posted = true
	ack := o.ack
	moved := o.moved && !o.delivered
	if moved {
		b.reclaim[o.id] = o
	}
	b.mu.Unlock()
	b.Log.Info("delivered", "session", o.target, "message", o.id, "events", len(o.batch), "through", ack)
	if ack > 0 {
		if err := b.Manager.Ack(ctx, ack); err != nil {
			b.Log.Warn("ack failed", "sequence", ack, "err", err)
		}
	}
	if moved {
		go b.withdraw(ctx, o)
	}
	return nil
}

// reclaimMoved withdraws a message whose POST failed after the user moved to
// another session, in case OpenCode stored it anyway; its events were
// requeued already, so a cancellation needs no requeue.
func (b *Bridge) reclaimMoved(ctx context.Context, o *outbox) {
	_ = b.call(ctx, http.MethodDelete, "/api/session/"+url.PathEscape(o.target)+"/inbox/"+url.PathEscape(o.id), nil, nil)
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
			var later bool
			switch {
			case len(b.queue) > 0:
				b.ackSeq = ev.Sequence // acknowledged together with the queued events
				later = true
			case b.out != nil && !b.out.posted:
				// Not past a message OpenCode has not accepted yet.
				b.out.ack = max(b.out.ack, ev.Sequence)
				later = true
			}
			b.mu.Unlock()
			if !later {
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
