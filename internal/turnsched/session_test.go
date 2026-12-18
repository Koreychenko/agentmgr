package turnsched

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// fakeManager records scheduler requests and serves one queued notice per owner.
type fakeManager struct {
	mu       sync.Mutex
	calls    []fakeCall
	notices  map[string][]protocol.ScheduledResult // by bearer
	socket   string
	failBind bool
}

type fakeCall struct {
	Path, Bearer string
	Body         json.RawMessage
}

func newFakeManager(t *testing.T) (*fakeManager, *manager.Client) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ts")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	f := &fakeManager{notices: map[string][]protocol.ScheduledResult{}, socket: filepath.Join(dir, "m.sock")}
	ln, err := net.Listen("unix", f.socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(f.serve)}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return f, manager.NewClient(f.socket)
}

func (f *fakeManager) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{Path: r.URL.Path, Bearer: bearer, Body: body})
	switch r.URL.Path {
	case "/v1/scheduler/bind":
		if f.failBind {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_argument","message":"no"}}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	case "/v1/scheduler/take_notice":
		var out protocol.ScheduledResult
		if q := f.notices[bearer]; len(q) > 0 {
			out, f.notices[bearer] = q[0], q[1:]
		}
		_ = json.NewEncoder(w).Encode(out)
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

func (f *fakeManager) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.Path == path {
			n++
		}
	}
	return n
}

const (
	claudeA = "0b6c9a52-0d8e-4f0f-9b38-1b0c8f6f2a11"
	claudeB = "11111111-2222-4333-8444-555555555555"
)

func TestPathRejectsForeignAndInvalidIdentities(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		agent protocol.AgentType
		id    string
	}{
		{protocol.AgentClaude, "../../etc/passwd"},
		{protocol.AgentClaude, ""},
		{protocol.AgentClaude, "not-a-uuid"},
		{protocol.AgentOpenCode, claudeA},
		{protocol.AgentOMP, claudeA}, // OMP owners come from its receiver, not this registry
		{protocol.AgentCline, "1797330136026_hbSyZ_cli"},
	} {
		if _, err := (Sessions{Dir: dir, Agent: tc.agent}).Path(tc.id); err == nil {
			t.Errorf("%s %q accepted", tc.agent, tc.id)
		}
	}
	if p, err := (Sessions{Dir: dir, Agent: protocol.AgentCodex}).Path(claudeA); err != nil || p != filepath.Join(dir, "codex", claudeA) {
		t.Fatal(p, err)
	}
}

func TestOwnerKeyIsPrivateStableAndPerSession(t *testing.T) {
	dir := t.TempDir()
	s := Sessions{Dir: filepath.Join(dir, "controllers"), Agent: protocol.AgentClaude}
	keys := make(chan string, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k, err := s.key(claudeA, true)
			if err != nil {
				t.Error(err)
			}
			keys <- k
		}()
	}
	wg.Wait()
	close(keys)
	first := ""
	for k := range keys {
		if len(k) != 64 || (first != "" && k != first) {
			t.Fatalf("racing first calls disagree: %q %q", first, k)
		}
		first = k
	}
	other, err := s.key(claudeB, true)
	if err != nil || other == first {
		t.Fatal("sessions share a capability")
	}
	path, _ := s.Path(claudeA)
	for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700} {
		if info, err := os.Stat(p); err != nil || info.Mode().Perm() != want {
			t.Fatalf("%s mode %v (%v)", p, info.Mode().Perm(), err)
		}
	}
	if _, err := s.key("33333333-2222-4333-8444-555555555555", false); err == nil {
		t.Fatal("key created without create")
	}
}

func TestBindNeedsTrustedRegistration(t *testing.T) {
	f, c := newFakeManager(t)
	s := Sessions{Dir: t.TempDir(), Agent: protocol.AgentCodex}
	ctx := context.Background()
	if _, err := s.Bind(ctx, c, claudeA); err == nil || f.count("/v1/scheduler/bind") != 0 {
		t.Fatal("bound a session without a registered project directory")
	}
	if err := s.Register(claudeA, Registration{Cwd: "relative/dir"}); err == nil {
		t.Fatal("relative cwd registered")
	}
	if err := s.Register(claudeA, Registration{Cwd: "/work/project/../project"}); err != nil {
		t.Fatal(err)
	}
	owner, err := s.Bind(ctx, c, claudeA)
	if err != nil || owner == nil {
		t.Fatal(err)
	}
	key, _ := s.key(claudeA, false)
	f.mu.Lock()
	call := f.calls[len(f.calls)-1]
	f.mu.Unlock()
	var b protocol.ScheduleBinding
	if err := json.Unmarshal(call.Body, &b); err != nil || call.Path != "/v1/scheduler/bind" || call.Bearer != key ||
		b.Agent != protocol.AgentCodex || b.Cwd != "/work/project" || strings.Contains(string(call.Body), key) {
		t.Fatalf("bind %+v %s (%v)", call, call.Body, err)
	}
	f.mu.Lock()
	f.failBind = true
	f.mu.Unlock()
	if _, err := s.Bind(ctx, c, claudeA); err == nil {
		t.Fatal("a refused binding was ignored")
	}
}

func TestResolveUsesOnlyHarnessMetadata(t *testing.T) {
	dir := t.TempDir()
	codex := Sessions{Dir: dir, Agent: protocol.AgentCodex}
	user := map[string]any{"threadId": claudeA, "x-codex-turn-metadata": map[string]any{"thread_id": claudeA, "thread_source": "user"}}
	if id, err := codex.Resolve(user, ""); err != nil || id != claudeA {
		t.Fatal(id, err)
	}
	for _, meta := range []map[string]any{
		nil,
		{"threadId": claudeA},
		{"threadId": claudeB, "x-codex-turn-metadata": map[string]any{"thread_id": claudeA, "thread_source": "user"}},
		{"threadId": claudeA, "x-codex-turn-metadata": map[string]any{"thread_id": claudeA, "thread_source": "subagent"}},
		{"threadId": "../x", "x-codex-turn-metadata": map[string]any{"thread_id": "../x", "thread_source": "user"}},
	} {
		if _, err := codex.Resolve(meta, ""); err == nil {
			t.Errorf("codex accepted %v", meta)
		}
	}
	oc := Sessions{Dir: dir, Agent: protocol.AgentOpenCode}
	const ses = "ses_0123456789abcdefABCDEFGHIJ"
	if id, err := oc.Resolve(map[string]any{"ai.opencode/sessionID": ses}, ""); err != nil || id != ses {
		t.Fatal(id, err)
	}
	if _, err := oc.Resolve(map[string]any{"session_id": ses}, ""); err == nil {
		t.Fatal("opencode accepted a foreign field")
	}
}

func TestClaudeToolCallBinding(t *testing.T) {
	s := Sessions{Dir: t.TempDir(), Agent: protocol.AgentClaude}
	const launch, other = "launch_1", "launch_2"
	meta := map[string]any{"claudecode/toolUseId": "toolu_1"}
	if _, err := s.Resolve(meta, launch); err == nil {
		t.Fatal("call without its PreToolUse hook accepted")
	}
	// A subagent's hook binds nothing.
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeA, AgentID: "agent", Event: "PreToolUse", ToolID: "toolu_1", Cwd: "/p"}, launch, "/p"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Resolve(meta, launch); err == nil {
		t.Fatal("subagent call bound to the session")
	}
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeA, Event: "PreToolUse", ToolID: "toolu_1", Cwd: "/p/sub"}, launch, "/p"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Resolve(meta, other); err == nil {
		t.Fatal("another Claude process consumed the binding")
	}
	if id, err := s.Resolve(meta, launch); err != nil || id != claudeA {
		t.Fatal(id, err)
	}
	if _, err := s.Resolve(meta, launch); err == nil {
		t.Fatal("binding reused")
	}
	if r, err := s.Registration(claudeA); err != nil || r.Cwd != "/p" {
		t.Fatalf("project dir %+v (%v)", r, err)
	}
	// /clear: the same process now shows session B; its calls bind to B.
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeB, Event: "SessionStart", Cwd: "/q"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeB, Event: "PreToolUse", ToolID: "toolu_2", Cwd: "/q"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	if id, err := s.Resolve(map[string]any{"claudecode/toolUseId": "toolu_2"}, launch); err != nil || id != claudeB {
		t.Fatal(id, err)
	}
}

func TestClaudeNoticeOnlyForTheShownSession(t *testing.T) {
	f, c := newFakeManager(t)
	s := Sessions{Dir: t.TempDir(), Agent: protocol.AgentClaude}
	ctx := context.Background()
	const launch = "launch_1"
	keyA, _ := s.key(claudeA, true)
	keyB, _ := s.key(claudeB, true)
	f.mu.Lock()
	f.notices[keyA] = []protocol.ScheduledResult{{RunID: "run_a", AttemptID: "att_a", ScheduleID: "sch", WorkerSessionID: claudeB, Outcome: "replied", Text: "done"}}
	f.mu.Unlock()
	var got []string
	deliver := func(text string) { got = append(got, text) }
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeA, Event: "SessionStart", Cwd: "/p"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	// /clear before the notice is taken: session A's waiter must not wake B.
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeB, Event: "SessionStart", Cwd: "/p"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.ClaudeNotice(ctx, c, launch, claudeA, deliver); err != nil || len(got) != 0 || f.count("/v1/scheduler/take_notice") != 0 {
		t.Fatalf("notice taken for a session the process no longer shows: %v %v", got, err)
	}
	if err := s.ClaudeNotice(ctx, c, launch, claudeB, deliver); err != nil || len(got) != 0 {
		t.Fatal("B received A's notice", got, err)
	}
	f.mu.Lock()
	last := f.calls[len(f.calls)-1]
	f.mu.Unlock()
	if last.Bearer != keyB {
		t.Fatal("take_notice not authenticated as the shown session")
	}
	// /resume A: now its notice is delivered, once.
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeA, Event: "SessionStart", Cwd: "/p"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.ClaudeNotice(ctx, c, launch, claudeA, deliver); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 1 || !strings.Contains(got[0], "run_a") || !strings.Contains(got[0], "get_scheduled_result") {
		t.Fatalf("notices %q", got)
	}
	if err := s.ObserveClaude(ClaudeHook{SessionID: claudeA, Event: "SessionEnd"}, launch, ""); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.notices[keyA] = []protocol.ScheduledResult{{RunID: "run_late"}}
	f.mu.Unlock()
	if err := s.ClaudeNotice(ctx, c, launch, claudeA, deliver); err != nil || len(got) != 1 {
		t.Fatal("notice delivered after the session ended")
	}
}

func TestTakeNoticeWithoutKeyCallsNothing(t *testing.T) {
	f, c := newFakeManager(t)
	s := Sessions{Dir: t.TempDir(), Agent: protocol.AgentOpenCode}
	called := false
	if err := s.TakeNotice(context.Background(), c, "ses_0123456789abcdefABCDEFGHIJ", func(protocol.ScheduledResult) error { called = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if called || f.count("/v1/scheduler/take_notice") != 0 {
		t.Fatal("a session that never scheduled asked for notices")
	}
}

func TestNoticeIsBoundedAndReferencesTheResult(t *testing.T) {
	r := protocol.ScheduledResult{RunID: "run_1", AttemptID: "attempt_1", ScheduleID: "schedule_1", WorkerSessionID: claudeB,
		Outcome: "replied", Text: strings.Repeat("é", NoticeTextLimit)}
	n := Notice(r)
	for _, want := range []string{"run_1", "attempt_1", "schedule_1", claudeB, "replied", `get_scheduled_result with run_id "run_1"`, "[… truncated]", "not in this conversation"} {
		if !strings.Contains(n, want) {
			t.Errorf("notice lacks %q", want)
		}
	}
	if len(n) > NoticeTextLimit+2048 || !strings.HasPrefix(n, "[agentmgr scheduled result") || strings.ContainsRune(n, '�') {
		t.Fatalf("unbounded or broken notice: %d bytes", len(n))
	}
}
