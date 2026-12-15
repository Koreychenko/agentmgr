package overview

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// fakeSource is a manager whose stream the test drives: each OverviewStream
// call takes the next connection from conns and serves its items until the
// channel closes (a dropped connection).
type fakeSource struct {
	mu          sync.Mutex
	conns       chan chan any
	unsupported bool
	polls       int
}

func (f *fakeSource) Overview(context.Context) (protocol.Overview, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	return snapshotOf("polled"), nil
}

func (f *fakeSource) OverviewStream(ctx context.Context, snap func(protocol.Overview) error, beat func(time.Time) error) error {
	if f.unsupported {
		return protocol.ErrOverviewStreamUnsupported
	}
	var conn chan any
	select {
	case conn = <-f.conns:
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case it, ok := <-conn:
			if !ok {
				return io.ErrUnexpectedEOF
			}
			switch v := it.(type) {
			case protocol.Overview:
				_ = snap(v)
			case time.Time:
				_ = beat(v)
			}
		}
	}
}

func snapshotOf(title string) protocol.Overview {
	return protocol.Overview{SnapshotAt: time.Now().UTC(), Sessions: []protocol.OverviewSession{{SessionID: "ses_1", Title: title, Attention: []string{}}}}
}

type sseEvent struct {
	name string
	data string
}

// readEvents parses SSE events from r into a channel.
func readEvents(r io.Reader) <-chan sseEvent {
	out := make(chan sseEvent, 64)
	go func() {
		defer close(out)
		sc := bufio.NewScanner(r)
		var ev sseEvent
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == "":
				if ev.name != "" {
					out <- ev
				}
				ev = sseEvent{}
			case strings.HasPrefix(line, "event: "):
				ev.name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				ev.data = strings.TrimPrefix(line, "data: ")
			}
		}
	}()
	return out
}

func expect(t *testing.T, events <-chan sseEvent, name string) sseEvent {
	t.Helper()
	select {
	case ev, ok := <-events:
		if !ok {
			t.Fatalf("stream closed, want %s", name)
		}
		if ev.name != name {
			t.Fatalf("got %s %s, want %s", ev.name, ev.data, name)
		}
		return ev
	case <-time.After(2 * time.Second):
		t.Fatalf("no %s event", name)
	}
	return sseEvent{}
}

// waitStatus skips events until a status satisfying ok arrives.
func waitStatus(t *testing.T, events <-chan sseEvent, ok func(Status) bool) Status {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev, open := <-events:
			if !open {
				t.Fatal("stream closed")
			}
			if ev.name == "status" {
				if s := status(t, ev); ok(s) {
					return s
				}
			}
		case <-deadline:
			t.Fatal("expected status never arrived")
		}
	}
}

// nextSnapshot skips status events until a snapshot arrives.
func nextSnapshot(t *testing.T, events <-chan sseEvent) sseEvent {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev, open := <-events:
			if !open {
				t.Fatal("stream closed")
			}
			if ev.name == "snapshot" {
				return ev
			}
		case <-deadline:
			t.Fatal("no snapshot")
		}
	}
}

func status(t *testing.T, ev sseEvent) Status {
	t.Helper()
	var s Status
	if err := json.Unmarshal([]byte(ev.data), &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func title(t *testing.T, ev sseEvent) string {
	t.Helper()
	var v protocol.Overview
	if err := json.Unmarshal([]byte(ev.data), &v); err != nil || len(v.Sessions) != 1 {
		t.Fatalf("snapshot %s: %v", ev.data, err)
	}
	return v.Sessions[0].Title
}

func TestHubLiveUpdatesAndReconnect(t *testing.T) {
	src := &fakeSource{conns: make(chan chan any)}
	hub := NewHub()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go hub.Run(ctx, src)

	srv := httptest.NewServer(handler("", src.Overview, hub))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/overview/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("stream response: %d %v", resp.StatusCode, resp.Header)
	}
	events := readEvents(resp.Body)
	if s := status(t, expect(t, events, "status")); s.Connected {
		t.Fatalf("connected before any snapshot: %+v", s)
	}

	conn := make(chan any)
	src.conns <- conn
	conn <- snapshotOf("first")
	if title(t, expect(t, events, "snapshot")) != "first" {
		t.Fatal("first snapshot")
	}
	if s := status(t, expect(t, events, "status")); !s.Connected || !s.Live {
		t.Fatalf("after snapshot: %+v", s)
	}
	// An immediate change reaches the viewer without polling.
	conn <- snapshotOf("second")
	if title(t, expect(t, events, "snapshot")) != "second" {
		t.Fatal("update")
	}
	expect(t, events, "status")
	beat := time.Now().UTC().Add(time.Second)
	conn <- beat
	if s := status(t, expect(t, events, "status")); !s.Connected || !s.ConfirmedAt.Equal(beat) {
		t.Fatalf("heartbeat: %+v", s)
	}

	// The manager connection drops: the viewer keeps the snapshot (no new
	// snapshot event) and learns it is no longer current.
	close(conn)
	if s := status(t, expect(t, events, "status")); s.Connected {
		t.Fatalf("after drop: %+v", s)
	}
	// A viewer joining mid-outage gets the old snapshot marked stale.
	late, err := http.Get(srv.URL + "/api/overview/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer late.Body.Close()
	lateEvents := readEvents(late.Body)
	if title(t, expect(t, lateEvents, "snapshot")) != "second" {
		t.Fatal("late viewer snapshot")
	}
	if s := status(t, expect(t, lateEvents, "status")); s.Connected {
		t.Fatalf("late viewer told stale data is current: %+v", s)
	}
	// Reconnected: a heartbeat before the fresh snapshot does not make the
	// old snapshot current again.
	conn = make(chan any)
	src.conns <- conn
	conn <- time.Now()
	conn <- snapshotOf("fresh")
	if title(t, expect(t, events, "snapshot")) != "fresh" {
		t.Fatal("fresh snapshot")
	}
	if s := status(t, expect(t, events, "status")); !s.Connected {
		t.Fatalf("after reconnect: %+v", s)
	}
	if title(t, expect(t, lateEvents, "snapshot")) != "fresh" || !status(t, expect(t, lateEvents, "status")).Connected {
		t.Fatal("late viewer after reconnect")
	}
}

func TestHubSilentManagerIsLost(t *testing.T) {
	src := &fakeSource{conns: make(chan chan any, 1)}
	conn := make(chan any, 1)
	src.conns <- conn
	conn <- snapshotOf("first")
	hub := NewHub()
	hub.upstreamSilence = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go hub.Run(ctx, src)
	pr, pw := io.Pipe()
	go hub.WriteStream(ctx, pw, func() error { return nil })
	events := readEvents(pr)
	nextSnapshot(t, events)
	waitStatus(t, events, func(s Status) bool { return s.Connected })
	// No heartbeat arrives: the stream is abandoned and the snapshot marked stale.
	waitStatus(t, events, func(s Status) bool { return !s.Connected })
	cancel()
	_ = pr.Close()
}

func TestHubPollsOlderManager(t *testing.T) {
	src := &fakeSource{unsupported: true}
	hub := NewHub()
	hub.pollInterval = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go hub.Run(ctx, src)
	pr, pw := io.Pipe()
	go hub.WriteStream(ctx, pw, func() error { return nil })
	events := readEvents(pr)
	if title(t, nextSnapshot(t, events)) != "polled" {
		t.Fatal("poll snapshot")
	}
	if s := status(t, expect(t, events, "status")); !s.Connected || s.Live {
		t.Fatalf("polling status: %+v", s)
	}
	// Later polls show nothing new: only a confirmation, no repeated snapshot.
	for range 2 {
		if s := status(t, expect(t, events, "status")); !s.Connected {
			t.Fatalf("repeat poll: %+v", s)
		}
	}
	if now := hub.ServerNow(); time.Since(now).Abs() > time.Second {
		t.Fatalf("server time estimate %v", now)
	}
	cancel()
	_ = pr.Close()
}

// A panel on another machine follows the web overview through a tunnel: the
// remote snapshot is fresh only while the overview's own manager link is.
func TestRemoteFollowsTunnelledOverview(t *testing.T) {
	src := &fakeSource{conns: make(chan chan any)}
	upstream := NewHub()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go upstream.Run(ctx, src)
	srv := httptest.NewServer(handler("", src.Overview, upstream))
	defer srv.Close()
	defer cancel() // end the streams before the server waits for them

	remote, err := NewRemote(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	local := NewHub()
	local.reconnectMax = 50 * time.Millisecond
	go local.Run(ctx, remote)
	pr, pw := io.Pipe()
	go local.WriteStream(ctx, pw, func() error { return nil })
	events := readEvents(pr)

	conn := make(chan any)
	src.conns <- conn
	conn <- snapshotOf("remote")
	if title(t, nextSnapshot(t, events)) != "remote" {
		t.Fatal("remote snapshot")
	}
	waitStatus(t, events, func(s Status) bool { return s.Connected })
	conn <- snapshotOf("changed")
	if title(t, nextSnapshot(t, events)) != "changed" {
		t.Fatal("remote update")
	}
	close(conn) // the overview loses its manager
	waitStatus(t, events, func(s Status) bool { return !s.Connected })
	conn = make(chan any)
	src.conns <- conn
	conn <- snapshotOf("back")
	if title(t, nextSnapshot(t, events)) != "back" {
		t.Fatal("after recovery")
	}
	waitStatus(t, events, func(s Status) bool { return s.Connected })
	_ = pr.Close()
}

func TestNewRemoteRejectsNonBaseURLs(t *testing.T) {
	for _, bad := range []string{"", "127.0.0.1:8787", "ftp://x", "http://u:p@127.0.0.1:8787", "http://127.0.0.1:8787/api", "http://h/?a=1", "unix:///run/agentmgr.sock"} {
		if _, err := NewRemote(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// A remote overview that polls an older manager is not shown as live.
func TestRemoteRelaysPolling(t *testing.T) {
	src := &fakeSource{unsupported: true}
	upstream := NewHub()
	upstream.pollInterval = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go upstream.Run(ctx, src)
	srv := httptest.NewServer(handler("", src.Overview, upstream))
	defer srv.Close()
	defer cancel()
	remote, err := NewRemote(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	local := NewHub()
	go local.Run(ctx, remote)
	pr, pw := io.Pipe()
	go local.WriteStream(ctx, pw, func() error { return nil })
	events := readEvents(pr)
	if s := waitStatus(t, events, func(s Status) bool { return s.Connected }); s.Live {
		t.Fatalf("polling upstream shown live: %+v", s)
	}
	_ = pr.Close()
}
