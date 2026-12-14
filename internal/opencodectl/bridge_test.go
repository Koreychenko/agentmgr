package opencodectl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// fakeManager serves the manager's event stream and acknowledgements on a
// unix socket.
type fakeManager struct {
	events chan protocol.Event
	mu     sync.Mutex
	acks   []int64
}

func newFakeManager(t *testing.T) (*fakeManager, *manager.Client) {
	m := &fakeManager{events: make(chan protocol.Event, 64)}
	sock := filepath.Join(t.TempDir(), "m.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case ev := <-m.events:
				b, _ := json.Marshal(ev)
				fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Sequence, b)
				w.(http.Flusher).Flush()
			}
		}
	})
	mux.HandleFunc("POST /v1/ack", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Sequence int64 `json:"sequence"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		m.mu.Lock()
		m.acks = append(m.acks, in.Sequence)
		m.mu.Unlock()
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return m, manager.NewClient(sock)
}

func (m *fakeManager) lastAck() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.acks) == 0 {
		return 0
	}
	return m.acks[len(m.acks)-1]
}

// fakeOpenCode imitates the parts of the OpenCode 2.x server API the bridge
// uses: the event stream, session lookup and queued prompts.
type fakeOpenCode struct {
	t       *testing.T
	srv     *httptest.Server
	events  chan string
	mu      sync.Mutex
	parents map[string]string
	prompts []prompt
	missing map[string]bool
	// fail answers this many prompt POSTs with HTTP 500 (after storing them).
	fail int
	// beforeReply runs after a prompt is stored, before the answer.
	beforeReply func(p prompt)
	inbox       map[string]string // pending message id -> session
	deletes     []string
	kick        chan struct{} // closes the open event stream
	types       []string      // the types filter of the last event subscription
}

type prompt struct {
	Session  string
	ID       string         `json:"id"`
	Text     string         `json:"text"`
	Delivery string         `json:"delivery"`
	Metadata map[string]any `json:"metadata"`
}

func newFakeOpenCode(t *testing.T) *fakeOpenCode {
	f := &fakeOpenCode{t: t, events: make(chan string, 64), parents: map[string]string{}, missing: map[string]bool{},
		inbox: map[string]string{}, kick: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	auth := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if u, p, ok := r.BasicAuth(); !ok || u != "opencode" || p != "secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("GET /api/event", auth(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.types = r.URL.Query()["types"]
		f.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"id\":\"evt_0\",\"type\":\"server.connected\",\"data\":{}}\n\n: heartbeat\n\n")
		w.(http.Flusher).Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-f.kick:
				return
			case ev := <-f.events:
				fmt.Fprintf(w, "data: %s\n\n", ev)
				w.(http.Flusher).Flush()
			}
		}
	}))
	mux.HandleFunc("GET /api/session/{id}", auth(func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		f.mu.Lock()
		parent, ok := f.parents[id]
		f.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		out := map[string]any{"id": id}
		if parent != "" {
			out["parentID"] = parent
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": out})
	}))
	mux.HandleFunc("GET /api/session", auth(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("parentID") != "null" || q.Get("order") != "desc" || q.Get("directory") == "" {
			t.Errorf("unexpected session list query %v", q)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]any{"id": "ses_latest"}}})
	}))
	mux.HandleFunc("POST /api/session/{id}/prompt", auth(func(w http.ResponseWriter, r *http.Request) {
		var p prompt
		_ = json.NewDecoder(r.Body).Decode(&p)
		p.Session = r.PathValue("id")
		f.mu.Lock()
		gone := f.missing[p.Session]
		if !gone {
			f.prompts = append(f.prompts, p)
			f.inbox[p.ID] = p.Session
		}
		failNow := f.fail > 0
		if failNow {
			f.fail--
		}
		before := f.beforeReply
		f.mu.Unlock()
		if gone {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"_tag":"SessionNotFoundError"}`)
			return
		}
		if before != nil {
			before(p)
		}
		if failNow {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": p.ID}})
	}))
	mux.HandleFunc("GET /api/session/{id}/inbox", auth(func(w http.ResponseWriter, r *http.Request) {
		var data []any
		f.mu.Lock()
		for id, sess := range f.inbox {
			if sess == r.PathValue("id") {
				data = append(data, map[string]any{"id": id})
			}
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	mux.HandleFunc("DELETE /api/session/{id}/inbox/{msg}", auth(func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("msg")
		f.mu.Lock()
		f.deletes = append(f.deletes, id)
		_, pending := f.inbox[id]
		delete(f.inbox, id)
		f.mu.Unlock()
		if pending {
			f.emit("session.inbox.cancelled", map[string]any{"sessionID": r.PathValue("id"), "inboxID": id})
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeOpenCode) emit(typ string, data map[string]any) {
	b, _ := json.Marshal(map[string]any{"id": "evt_x", "type": typ, "data": data})
	f.events <- string(b)
}

// deliverMsg imitates OpenCode delivering a queued message.
func (f *fakeOpenCode) deliverMsg(session, id string) {
	f.mu.Lock()
	delete(f.inbox, id)
	f.mu.Unlock()
	f.emit("session.inbox.delivered", map[string]any{"sessionID": session, "inboxID": id})
}

func (f *fakeOpenCode) created(id, parent string) {
	f.mu.Lock()
	f.parents[id] = parent
	f.mu.Unlock()
	d := map[string]any{"sessionID": id}
	if parent != "" {
		d["parentID"] = parent
	}
	f.emit("session.created", d)
}

func (f *fakeOpenCode) waitPrompts(n int) []prompt {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.mu.Lock()
		got := append([]prompt(nil), f.prompts...)
		f.mu.Unlock()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("got %d prompts, want %d: %+v", len(got), n, got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *fakeOpenCode) promptCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.prompts)
}

func question(seq int64, text string) protocol.Event {
	p, _ := json.Marshal(map[string]any{"question_id": fmt.Sprintf("q%d", seq), "text": text})
	return protocol.Event{EventID: fmt.Sprintf("evt_%d", seq), Sequence: seq, SessionID: "ses_w", Type: protocol.EvInputRequired, Payload: p}
}

func start(t *testing.T, session string) (*fakeOpenCode, *fakeManager, *Bridge) {
	oc := newFakeOpenCode(t)
	m, client := newFakeManager(t)
	b := &Bridge{URL: oc.srv.URL, Password: "secret", Manager: client, Session: session,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), OutageAfter: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("bridge did not stop")
		}
	})
	return oc, m, b
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDeliversQueuedIntoTheUsersSession(t *testing.T) {
	oc, m, b := start(t, "")
	m.events <- question(1, "first?")
	time.Sleep(100 * time.Millisecond)
	if oc.promptCount() != 0 || m.lastAck() != 0 {
		t.Fatal("delivered or acknowledged before there was a session")
	}
	oc.created("ses_child", "ses_other") // a subagent session is never the target
	oc.created("ses_root", "")
	p := oc.waitPrompts(1)[0]
	if p.Session != "ses_root" || p.Delivery != "queue" || !strings.Contains(p.Text, "Question q1: first?") {
		t.Fatalf("prompt %+v", p)
	}
	if p.Metadata[MetadataKey] == nil || !regexp.MustCompile(`^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$`).MatchString(p.ID) {
		t.Fatalf("prompt id/metadata %+v", p)
	}
	eventually(t, "ack 1", func() bool { return m.lastAck() == 1 })

	// While that message waits in OpenCode's queue, new events are held and
	// then sent together once OpenCode has delivered it.
	m.events <- question(2, "second?")
	m.events <- protocol.Event{EventID: "evt_3", Sequence: 3, Type: protocol.EvSessionReady} // bookkeeping
	m.events <- question(4, "fourth?")
	time.Sleep(150 * time.Millisecond)
	if oc.promptCount() != 1 {
		t.Fatal("sent a second message before the first was delivered")
	}
	oc.deliverMsg("ses_root", p.ID)
	p2 := oc.waitPrompts(2)[1]
	if !strings.Contains(p2.Text, "second?") || !strings.Contains(p2.Text, "fourth?") || p2.ID <= p.ID {
		t.Fatalf("second batch %+v (first id %s)", p2, p.ID)
	}
	eventually(t, "ack 4", func() bool { return m.lastAck() == 4 })
	if b.Target() != "ses_root" {
		t.Fatal(b.Target())
	}
}

func TestFollowsTheSessionTheUserPrompts(t *testing.T) {
	oc, m, b := start(t, "ses_a")
	oc.created("ses_b", "")
	eventually(t, "retarget to the new session", func() bool { return b.Target() == "ses_b" })
	// Our own message (metadata) does not move the target; the user's does.
	oc.emit("session.inbox.enqueued", map[string]any{"sessionID": "ses_a", "inboxID": "msg_1",
		"item": map[string]any{"type": "user", "payload": map[string]any{"text": "x", "metadata": map[string]any{MetadataKey: map[string]any{}}}}})
	time.Sleep(100 * time.Millisecond)
	if b.Target() != "ses_b" {
		t.Fatal("followed agentmgr's own message")
	}
	oc.mu.Lock()
	oc.parents["ses_a"] = ""
	oc.mu.Unlock()
	oc.emit("session.inbox.enqueued", map[string]any{"sessionID": "ses_a", "inboxID": "msg_2",
		"item": map[string]any{"type": "user", "payload": map[string]any{"text": "hello"}}})
	eventually(t, "retarget to the prompted session", func() bool { return b.Target() == "ses_a" })
	m.events <- question(1, "where?")
	if p := oc.waitPrompts(1)[0]; p.Session != "ses_a" {
		t.Fatalf("delivered to %s", p.Session)
	}
}

func TestWakesTheSessionAfterAnInterrupt(t *testing.T) {
	oc, m, _ := start(t, "ses_a")
	m.events <- question(1, "q?")
	p := oc.waitPrompts(1)[0]
	oc.emit("session.execution.interrupted", map[string]any{"sessionID": "ses_a"})
	again := oc.waitPrompts(2)[1]
	if again.ID != p.ID || again.Text != p.Text {
		t.Fatalf("re-sent %+v, want the same message %+v", again, p)
	}
	// Once delivered, an interrupt does not re-send it.
	oc.deliverMsg("ses_a", p.ID)
	oc.emit("session.execution.interrupted", map[string]any{"sessionID": "ses_a"})
	time.Sleep(800 * time.Millisecond)
	if oc.promptCount() != 2 {
		t.Fatal("re-sent a delivered message")
	}
}

func TestGoneSessionKeepsEventsForTheNextOne(t *testing.T) {
	oc, m, b := start(t, "ses_gone")
	oc.mu.Lock()
	oc.missing["ses_gone"] = true
	oc.mu.Unlock()
	m.events <- question(1, "kept?")
	eventually(t, "target dropped", func() bool { return b.Target() == "" })
	if m.lastAck() != 0 {
		t.Fatal("acknowledged an event that was not delivered")
	}
	oc.created("ses_new", "")
	if p := oc.waitPrompts(1)[0]; p.Session != "ses_new" || !strings.Contains(p.Text, "kept?") {
		t.Fatalf("prompt %+v", p)
	}
	eventually(t, "ack", func() bool { return m.lastAck() == 1 })
}

func TestLatestRoot(t *testing.T) {
	oc := newFakeOpenCode(t)
	b := &Bridge{URL: oc.srv.URL, Password: "secret"}
	id, err := b.LatestRoot(context.Background(), "/work")
	if err != nil || id != "ses_latest" {
		t.Fatal(id, err)
	}
	b.Password = "wrong"
	if _, err := b.LatestRoot(context.Background(), "/work"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatal(err)
	}
}

func TestNewMessageIDAscends(t *testing.T) {
	re := regexp.MustCompile(`^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$`)
	prev := ""
	for i := 0; i < 2000; i++ {
		id := NewMessageID()
		if !re.MatchString(id) || id[:16] <= prev {
			t.Fatalf("id %q after %q", id, prev)
		}
		prev = id[:16]
	}
	if NewPassword() == NewPassword() || len(NewPassword()) < 40 {
		t.Fatal("weak password")
	}
}

// OpenCode can deliver a message to an idle session before the POST that
// queued it has been answered; the bridge must still see it as delivered.
func TestDeliveredBeforeThePostIsAnswered(t *testing.T) {
	oc, m, _ := start(t, "ses_a")
	delivered := make(chan struct{})
	oc.beforeReply = func(p prompt) {
		oc.deliverMsg(p.Session, p.ID)
		time.Sleep(100 * time.Millisecond) // the event is read before the answer
		select {
		case <-delivered:
		default:
			close(delivered)
		}
	}
	m.events <- question(1, "one")
	oc.waitPrompts(1)
	<-delivered
	m.events <- question(2, "two")
	if p := oc.waitPrompts(2)[1]; !strings.Contains(p.Text, "two") {
		t.Fatalf("second prompt %+v", p)
	}
	eventually(t, "ack 2", func() bool { return m.lastAck() == 2 })
}

// A failed POST is retried with the same id (OpenCode may have stored it),
// and bookkeeping events do not acknowledge past it meanwhile.
func TestFailedPostKeepsItsIDAndHoldsAcks(t *testing.T) {
	oc, m, _ := start(t, "ses_a")
	oc.fail = 3 // the bridge's three attempts of the first delivery
	m.events <- question(1, "one")
	oc.waitPrompts(3)
	m.events <- protocol.Event{EventID: "evt_2", Sequence: 2, Type: protocol.EvSessionReady}
	time.Sleep(200 * time.Millisecond)
	if a := m.lastAck(); a != 0 {
		t.Fatalf("acknowledged %d before OpenCode accepted the message", a)
	}
	b := oc.waitPrompts(3)
	m.events <- question(3, "three") // wakes the bridge, which retries first
	got := oc.waitPrompts(4)
	if got[3].ID != b[0].ID || got[3].Text != b[0].Text {
		t.Fatalf("retry %+v, want the same message as %+v", got[3], b[0])
	}
	eventually(t, "ack 2", func() bool { return m.lastAck() == 2 })
	oc.deliverMsg("ses_a", got[3].ID)
	if p := oc.waitPrompts(5)[4]; !strings.Contains(p.Text, "three") || p.ID == got[3].ID {
		t.Fatalf("next prompt %+v", p)
	}
}

// When the user moves to another session while a message is still queued in
// the old one, it is withdrawn there and its events go to the new session.
func TestMessageFollowsTheUserToAnotherSession(t *testing.T) {
	oc, m, b := start(t, "ses_a")
	m.events <- question(1, "follow me")
	first := oc.waitPrompts(1)[0]
	eventually(t, "ack", func() bool { return m.lastAck() == 1 })
	oc.created("ses_b", "")
	eventually(t, "retarget", func() bool { return b.Target() == "ses_b" })
	p := oc.waitPrompts(2)[1]
	if p.Session != "ses_b" || !strings.Contains(p.Text, "follow me") {
		t.Fatalf("redelivered %+v", p)
	}
	oc.mu.Lock()
	deletes := append([]string(nil), oc.deletes...)
	oc.mu.Unlock()
	if len(deletes) != 1 || deletes[0] != first.ID {
		t.Fatalf("withdrawn %v", deletes)
	}
	// Already delivered in the old session: nothing is withdrawn or repeated.
	oc.deliverMsg("ses_b", p.ID)
	m.events <- question(2, "second")
	p2 := oc.waitPrompts(3)[2]
	oc.deliverMsg("ses_b", p2.ID)
	oc.created("ses_c", "")
	eventually(t, "retarget c", func() bool { return b.Target() == "ses_c" })
	time.Sleep(200 * time.Millisecond)
	if oc.promptCount() != 3 {
		t.Fatal("re-sent a delivered message")
	}
}

// After the event stream reconnects (OpenCode does not replay), a message
// delivered meanwhile is found through the session's inbox.
func TestReconnectRechecksTheQueuedMessage(t *testing.T) {
	oc, m, _ := start(t, "ses_a")
	m.events <- question(1, "one")
	p := oc.waitPrompts(1)[0]
	oc.mu.Lock()
	delete(oc.inbox, p.ID) // delivered while the stream is down: no event
	types := oc.types
	oc.mu.Unlock()
	if !slicesContain(types, "session.inbox.delivered") || slicesContain(types, "session.text.delta") {
		t.Fatalf("subscribed to %v", types)
	}
	oc.kick <- struct{}{}
	m.events <- question(2, "two")
	if p2 := oc.waitPrompts(2)[1]; !strings.Contains(p2.Text, "two") {
		t.Fatalf("second prompt %+v", p2)
	}
}

func slicesContain(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// A bookkeeping event arriving while a batch is being posted is not
// acknowledged before OpenCode accepted the batch.
func TestNoAckWhileABatchIsInTransit(t *testing.T) {
	oc, m, _ := start(t, "ses_a")
	seen := make(chan int64, 1)
	oc.beforeReply = func(p prompt) {
		m.events <- protocol.Event{EventID: "evt_2", Sequence: 2, Type: protocol.EvSessionReady}
		time.Sleep(200 * time.Millisecond)
		seen <- m.lastAck()
	}
	m.events <- question(1, "one")
	if a := <-seen; a != 0 {
		t.Fatalf("acknowledged %d while the batch was in transit", a)
	}
	eventually(t, "ack 2", func() bool { return m.lastAck() == 2 })
}
