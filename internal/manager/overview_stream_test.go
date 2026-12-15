package manager

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

type streamItem struct {
	snap *protocol.Overview
	beat time.Time
}

func shortenOverviewTimers(svc *Service) {
	svc.overviewTiming = overviewTiming{recheck: 50 * time.Millisecond, heartbeat: 300 * time.Millisecond, coalesce: 10 * time.Millisecond}
}

func TestOverviewStream(t *testing.T) {
	ctx := t.Context()
	svc, _ := newTestService(t)
	shortenOverviewTimers(svc)
	socket := filepath.Join(t.TempDir(), "api.sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: NewHandler(svc, svc.log)}
	go srv.Serve(l)
	t.Cleanup(func() { _ = srv.Close() })
	client := NewClient(socket)

	a := start(t, svc, "first", "/private")
	items := make(chan streamItem, 64)
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.OverviewStream(sctx, func(v protocol.Overview) error {
			items <- streamItem{snap: &v}
			return nil
		}, func(at time.Time) error {
			items <- streamItem{beat: at}
			return nil
		})
	}()
	next := func(within time.Duration) streamItem {
		t.Helper()
		select {
		case it := <-items:
			return it
		case <-time.After(within):
			t.Fatalf("nothing on the overview stream within %s", within)
			return streamItem{}
		}
	}
	nextSnapshot := func(within time.Duration) protocol.OverviewSession {
		t.Helper()
		it := next(within)
		if it.snap == nil || len(it.snap.Sessions) != 1 {
			t.Fatalf("expected a one-session snapshot, got %+v", it)
		}
		return it.snap.Sessions[0]
	}

	if s := nextSnapshot(time.Second); s.SessionID != a.SessionID || s.Health != protocol.HealthStarting {
		t.Fatalf("first snapshot: %+v", s)
	}
	// A change is pushed immediately, well before the recheck/heartbeat would.
	began := time.Now()
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, nil)
	if s := nextSnapshot(time.Second); s.Health != protocol.HealthResponsive {
		t.Fatalf("after ready: %+v", s)
	}
	if d := time.Since(began); d > 250*time.Millisecond {
		t.Fatalf("update took %s", d)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q", Text: "private"})
	if s := nextSnapshot(time.Second); len(s.Attention) != 1 || s.Attention[0] != "input" {
		t.Fatalf("after question: %+v", s)
	}
	// Noise: usage bookkeeping only nudges last_contact_at. No new snapshot;
	// the next item is the idle heartbeat.
	for range 5 {
		hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvUsageUpdated, protocol.Usage{Model: "private"})
	}
	if it := next(time.Second); it.snap != nil || it.beat.IsZero() {
		t.Fatalf("noise produced %+v, want a heartbeat", it)
	}
	// A new turn records no journal event but must still be pushed.
	if _, err := svc.SendMessage(ctx, protocol.SendMessageRequest{CommandID: "next", SessionID: a.SessionID, Text: "private", PublicTitle: "Second turn"}); err != nil {
		t.Fatal(err)
	}
	for {
		it := next(time.Second)
		if it.snap == nil {
			continue // a heartbeat may land first
		}
		if s := it.snap.Sessions[0]; s.Title != "Second turn" {
			t.Fatalf("new turn: %+v", s)
		}
		break
	}
	// The raw stream body carries only the sanitized contract.
	resp, err := client.http.Get("http://agentmgr/v1/overview/stream")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64<<10)
	n, _ := resp.Body.Read(buf)
	resp.Body.Close()
	body := string(buf[:n])
	if !strings.HasPrefix(body, "event: snapshot\ndata: {") {
		t.Fatalf("stream body: %q", body)
	}
	for _, key := range []string{"private", "cwd", "payload", "question_id", "sequence", "acked"} {
		if strings.Contains(body, key) {
			t.Fatalf("leaked %q in %s", key, body)
		}
	}
	// Watching never consumes or acknowledges the journal.
	snap, err := client.Snapshot(ctx)
	if err != nil || snap.Acked != 0 {
		t.Fatalf("overview stream moved the controller cursor: %+v %v", snap, err)
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("stream ended without error")
	}
}

func TestOverviewStreamHostLinkChange(t *testing.T) {
	svc, _ := newTestService(t)
	shortenOverviewTimers(svc)
	remote := &statusHost{}
	svc.AddHost("devbox", remote)
	a, err := svc.StartSession(t.Context(), protocol.StartSessionRequest{CommandID: "s", Host: "devbox", AgentType: protocol.AgentOMP, Cwd: "/x", Prompt: "p"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(nil)
	_ = svc.ApplyHostEvent(t.Context(), "devbox", "i", link.HostEvent{HostSeq: 1, SessionID: a.SessionID, RunID: a.RunID, Generation: 1, Type: protocol.EvSessionReady, ObservedAt: time.Now(), Payload: raw})
	remote.connected = true
	snaps := make(chan protocol.Overview, 8)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go svc.WatchOverview(ctx, func(v protocol.Overview) error { snaps <- v; return nil }, func(time.Time) error { return nil })
	if v := <-snaps; v.Sessions[0].Health != protocol.HealthResponsive {
		t.Fatalf("first: %+v", v.Sessions[0])
	}
	remote.set(false)
	svc.stateChanged() // what HostConn does when its link drops
	select {
	case v := <-snaps:
		if v.Sessions[0].Health != protocol.HealthUnreachable || !v.Sessions[0].Stale {
			t.Fatalf("after link loss: %+v", v.Sessions[0])
		}
	case <-time.After(time.Second):
		t.Fatal("link loss not pushed")
	}
}

type statusHost struct {
	fakeHost
	connected bool
}

func (h *statusHost) set(v bool) {
	h.mu.Lock()
	h.connected = v
	h.mu.Unlock()
}

func (h *statusHost) Status() protocol.HostView {
	h.mu.Lock()
	defer h.mu.Unlock()
	return protocol.HostView{Name: "devbox", Connected: h.connected}
}

func TestSameOverview(t *testing.T) {
	at := time.Now()
	later := at.Add(10 * time.Second)
	much := at.Add(time.Minute)
	base := protocol.Overview{SnapshotAt: at, Sessions: []protocol.OverviewSession{{SessionID: "s", Attention: []string{}, LastContactAt: &at}}}
	same := protocol.Overview{SnapshotAt: much, Sessions: []protocol.OverviewSession{{SessionID: "s", Attention: []string{}, LastContactAt: &later}}}
	if !protocol.SameOverview(base, same) {
		t.Fatal("timestamp-only change counted as new")
	}
	moved := protocol.Overview{Sessions: []protocol.OverviewSession{{SessionID: "s", Attention: []string{}, LastContactAt: &much}}}
	attention := protocol.Overview{Sessions: []protocol.OverviewSession{{SessionID: "s", Attention: []string{"input"}, LastContactAt: &at}}}
	for _, v := range []protocol.Overview{moved, attention, {Sessions: nil}} {
		if protocol.SameOverview(base, v) {
			t.Fatalf("change missed: %+v", v)
		}
	}
}
