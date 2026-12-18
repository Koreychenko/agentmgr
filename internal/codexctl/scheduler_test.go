package codexctl

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/turnsched"
)

const (
	mainThread = "0b6c9a52-0d8e-4f0f-9b38-1b0c8f6f2a11"
	subThread  = "11111111-2222-4333-8444-555555555555"
)

type fakeCodex struct {
	mu        sync.Mutex
	status    map[string]string
	turns     map[string][]string // thread -> started turn texts
	refuse    bool
	resumed   []string
	listening string
}

func (f *fakeCodex) serve(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			_, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(data, &req) != nil || req.ID == nil {
				continue
			}
			var p struct {
				ThreadID string `json:"threadId"`
				Input    []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(req.Params, &p)
			var result any = map[string]any{}
			var rpcErr any
			f.mu.Lock()
			switch req.Method {
			case "thread/loaded/list":
				result = map[string]any{"data": []string{mainThread, subThread}}
			case "thread/read":
				th := map[string]any{"id": p.ThreadID, "cwd": "/work/" + p.ThreadID, "status": map[string]string{"type": f.status[p.ThreadID]}}
				if p.ThreadID == subThread {
					th["parentThreadId"] = mainThread
				}
				result = map[string]any{"thread": th}
			case "thread/resume":
				f.resumed = append(f.resumed, p.ThreadID)
			case "turn/start":
				if f.refuse {
					rpcErr = map[string]any{"code": -32000, "message": "busy"}
				} else {
					f.turns[p.ThreadID] = append(f.turns[p.ThreadID], p.Input[0].Text)
				}
			}
			f.mu.Unlock()
			msg := map[string]any{"id": *req.ID, "result": result}
			if rpcErr != nil {
				msg = map[string]any{"id": *req.ID, "error": rpcErr}
			}
			out, _ := json.Marshal(msg)
			if c.Write(r.Context(), websocket.MessageText, out) != nil {
				return
			}
		}
	}
}

func listenUnix(t *testing.T, h http.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cx")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return path
}

func TestNoticesGoOnlyToTheirIdleThread(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := t.TempDir()
	sessions := turnsched.Sessions{Dir: state, Agent: protocol.AgentCodex}

	var mmu sync.Mutex
	takes := 0
	queued := []protocol.ScheduledResult{{RunID: "run_1", AttemptID: "attempt_1", ScheduleID: "schedule_1", WorkerSessionID: subThread, Outcome: "replied", Text: "done"}}
	managerSock := listenUnix(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		mmu.Lock()
		defer mmu.Unlock()
		if r.URL.Path != "/v1/scheduler/take_notice" {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		takes++
		var out protocol.ScheduledResult
		if len(queued) > 0 {
			out, queued = queued[0], queued[1:]
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	taken := func() int {
		mmu.Lock()
		defer mmu.Unlock()
		return takes
	}
	mc := manager.NewClient(managerSock)
	// Only the main thread ever scheduled something.
	if _, err := sessions.Owner(mc, mainThread); err != nil {
		t.Fatal(err)
	}

	codex := &fakeCodex{status: map[string]string{mainThread: "active", subThread: "idle"}, turns: map[string][]string{}}
	b := &Bridge{Socket: listenUnix(t, codex.serve(t)), Manager: mc, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), StateDir: state}
	b.pending = map[int64]chan rpcMessage{}
	if err := b.dial(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.conn.CloseNow()
	go func() { _ = b.read(ctx) }()
	n := &notices{held: map[string]protocol.ScheduledResult{}, joined: map[string]bool{}}

	tick := func() {
		t.Helper()
		if err := b.scheduleTick(ctx, sessions, n); err != nil {
			t.Fatal(err)
		}
	}
	// Busy: registered, but nothing taken or started.
	tick()
	if r, err := sessions.Registration(mainThread); err != nil || r.Cwd != "/work/"+mainThread {
		t.Fatalf("main thread not registered: %+v %v", r, err)
	}
	if _, err := sessions.Registration(subThread); err == nil {
		t.Fatal("subagent thread registered as a controller")
	}
	if taken() != 0 {
		t.Fatal("notice taken while the thread was busy")
	}

	// Idle but Codex refuses the turn: kept for the same thread, not taken again.
	codex.mu.Lock()
	codex.status[mainThread], codex.refuse = "idle", true
	codex.mu.Unlock()
	tick()
	tick()
	if taken() != 1 || len(n.held) != 1 {
		t.Fatalf("takes=%d held=%v", taken(), n.held)
	}
	codex.mu.Lock()
	codex.refuse = false
	codex.mu.Unlock()
	tick()
	got := taken()
	codex.mu.Lock()
	defer codex.mu.Unlock()
	if got != 1 || len(n.held) != 0 || len(codex.turns[mainThread]) != 1 || len(codex.turns[subThread]) != 0 {
		t.Fatalf("takes=%d turns=%v", got, codex.turns)
	}
	text := codex.turns[mainThread][0]
	if !strings.HasPrefix(text, "[agentmgr scheduled result · run run_1 · attempt attempt_1]") || !strings.Contains(text, "get_scheduled_result") {
		t.Fatalf("notice %q", text)
	}
	if len(codex.resumed) != 1 || codex.resumed[0] != mainThread {
		t.Fatalf("resumed %v", codex.resumed)
	}
}
