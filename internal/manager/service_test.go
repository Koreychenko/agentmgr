package manager

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

type fakeHost struct {
	mu     sync.Mutex
	calls  []string
	bodies []any
	fail   error
}

func (f *fakeHost) Call(_ context.Context, op string, in, _ any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, op)
	f.bodies = append(f.bodies, in)
	return f.fail
}

func (f *fakeHost) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == op {
			n++
		}
	}
	return n
}

func newTestService(t *testing.T) (*Service, *fakeHost) {
	t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := config.Default()
	cfg.ResultInline = 16
	svc := New(st, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	fh := &fakeHost{}
	svc.SetHosts(map[string]HostLink{"local": fh})
	return svc, fh
}

func start(t *testing.T, svc *Service, cmdID, cwd string) protocol.StartSessionResponse {
	t.Helper()
	resp, err := svc.StartSession(context.Background(), protocol.StartSessionRequest{CommandID: cmdID, AgentType: protocol.AgentOMP, Host: "local", Cwd: cwd, Prompt: "do it"})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

var seq atomic.Int64

func hostEvent(t *testing.T, svc *Service, ses, run string, typ protocol.EventType, payload any) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	if err := svc.ApplyHostEvent(context.Background(), "local", "inst", link.HostEvent{HostSeq: seq.Add(1), SessionID: ses, RunID: run, Generation: 1, Type: typ, ObservedAt: time.Now(), Payload: raw}); err != nil {
		t.Fatal(err)
	}
}

func TestStartSessionIdempotentAndConflict(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/tmp/x")
	b := start(t, svc, "c1", "/tmp/x")
	if a != b {
		t.Fatalf("replay returned different ids: %+v vs %+v", a, b)
	}
	if fh.count(link.OpStart) != 1 {
		t.Fatalf("worker started %d times", fh.count(link.OpStart))
	}
	_, err := svc.StartSession(context.Background(), protocol.StartSessionRequest{CommandID: "c1", AgentType: protocol.AgentOMP, Host: "local", Cwd: "/tmp/y", Prompt: "do it"})
	if protocol.CodeOf(err) != protocol.ErrCommandConflict {
		t.Fatalf("want command_conflict, got %v", err)
	}
}

func TestResumeDoesNotReplayAcrossHistories(t *testing.T) {
	svc, host := newTestService(t)
	req := protocol.StartSessionRequest{CommandID: "resume", AgentType: protocol.AgentClaude, Host: "local",
		Cwd: "/a", Prompt: "continue", ResumeSessionID: "bf93b17c-f870-4822-a59e-fdb58daaa208"}
	first, err := svc.StartSession(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.StartSession(t.Context(), req)
	if err != nil || second != first || host.count(link.OpResumeWorker) != 1 || host.bodies[0].(link.StartWorker).ResumeSessionID != req.ResumeSessionID {
		t.Fatalf("resume retry: %+v, %v, calls=%v", second, err, host.calls)
	}
	req.ResumeSessionID = "bf93b17c-f870-4822-a59e-fdb58daaa209"
	if _, err := svc.StartSession(t.Context(), req); protocol.CodeOf(err) != protocol.ErrCommandConflict {
		t.Fatalf("different history: %v", err)
	}
}

func TestStartSessionValidation(t *testing.T) {
	svc, fh := newTestService(t)
	for _, req := range []protocol.StartSessionRequest{
		{CommandID: "v1", AgentType: protocol.AgentOMP, Host: "local", Cwd: "rel", Prompt: "p"},
		{CommandID: "v2", AgentType: protocol.AgentOMP, Host: "nope", Cwd: "/a", Prompt: "p"},
		{CommandID: "v3", AgentType: "gpt", Host: "local", Cwd: "/a", Prompt: "p"},
		{CommandID: "v4", AgentType: protocol.AgentOMP, Host: "local", Cwd: "/a", Prompt: "p", ResumeSessionID: "../session.jsonl"},
		{CommandID: "v5", AgentType: protocol.AgentClaude, Host: "local", Cwd: "/a", Prompt: "p", ResumeSessionID: "ses_123"},
		{CommandID: "v6", AgentType: protocol.AgentHermes, Host: "local", Cwd: "/a", Prompt: "p", ResumeSessionID: "1797330136026_hbSyZ_cli"},
		{CommandID: "v7", AgentType: protocol.AgentCline, Host: "local", Cwd: "/a", Prompt: "p", ResumeSessionID: "bf93b17c-f870-4822-a59e-fdb58daaa208"},
	} {
		if _, err := svc.StartSession(context.Background(), req); err == nil {
			t.Fatalf("%s: expected error", req.CommandID)
		}
	}
	list, _ := svc.ListSessions(context.Background(), true)
	if len(list) != 0 || fh.count(link.OpStart) != 0 {
		t.Fatalf("invalid requests left state behind: %d sessions", len(list))
	}
}

func TestSeveralSessionsShareCwd(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/w")
	b := start(t, svc, "c2", "/w")
	if a.SessionID == b.SessionID {
		t.Fatal("two starts in one cwd must create two sessions")
	}
	if n := fh.count(link.OpStart); n != 2 {
		t.Fatalf("want 2 host starts, got %d", n)
	}
	list, _ := svc.ListSessions(context.Background(), false)
	if len(list) != 2 {
		t.Fatalf("want 2 open sessions, got %d", len(list))
	}
}

func TestQuestionAnsweredOnce(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/w")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q_1", Text: "color?"})
	v, _ := svc.GetSession(context.Background(), a.SessionID)
	if v.Run != protocol.RunWaitingInput || len(v.OpenQuestions) != 1 {
		t.Fatalf("unexpected view %+v", v)
	}
	if _, err := svc.AnswerQuestion(context.Background(), protocol.AnswerQuestionRequest{CommandID: "a1", QuestionID: "q_1", Answer: "blue"}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.AnswerQuestion(context.Background(), protocol.AnswerQuestionRequest{CommandID: "a2", QuestionID: "q_1", Answer: "red"})
	if protocol.CodeOf(err) != protocol.ErrQuestionClosed {
		t.Fatalf("want question_closed, got %v", err)
	}
	if fh.count(link.OpAnswer) != 1 {
		t.Fatalf("answer forwarded %d times", fh.count(link.OpAnswer))
	}
}

func TestPermissionOptionValidatedBeforeResolving(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/w")
	opts := []protocol.PermissionOption{
		{ID: "s1", Update: json.RawMessage(`{"type":"addDirectories","directories":["/w"],"destination":"session"}`)},
		{ID: "s2", Update: json.RawMessage(`{"type":"addRules","rules":[{"toolName":"WebFetch","ruleContent":"domain:example.com"}],"behavior":"allow","destination":"localSettings"}`)},
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvPermissionRequired, protocol.PermissionPayload{PermissionID: "perm_1", Action: "Bash", Options: opts})
	v, _ := svc.GetSession(context.Background(), a.SessionID)
	if len(v.OpenPermissions) != 1 || len(v.OpenPermissions[0].Options) != 2 || string(v.OpenPermissions[0].Options[1].Update) != string(opts[1].Update) {
		t.Fatalf("native options not shown verbatim: %+v", v.OpenPermissions)
	}
	for _, bad := range []protocol.ResolvePermissionRequest{
		{CommandID: "r1", PermissionID: "perm_1", Allow: true, Option: "s9"},      // not offered
		{CommandID: "r2", PermissionID: "perm_1", Allow: false, Option: "s1"},     // deny is one-time
		{CommandID: "r3", PermissionID: "perm_1", Allow: true, Option: "session"}, // no invented scopes
	} {
		if _, err := svc.ResolvePermission(context.Background(), bad); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
			t.Fatalf("%s: want invalid_argument, got %v", bad.CommandID, err)
		}
	}
	if fh.count(link.OpPermission) != 0 {
		t.Fatal("an invalid decision was forwarded")
	}
	// The request is still open: a corrected decision goes through, once.
	if _, err := svc.ResolvePermission(context.Background(), protocol.ResolvePermissionRequest{CommandID: "r4", PermissionID: "perm_1", Allow: true, Option: "s2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ResolvePermission(context.Background(), protocol.ResolvePermissionRequest{CommandID: "r5", PermissionID: "perm_1", Allow: true}); protocol.CodeOf(err) != protocol.ErrPermissionClosed {
		t.Fatalf("want permission_closed, got %v", err)
	}
	if fh.count(link.OpPermission) != 1 {
		t.Fatalf("decision forwarded %d times", fh.count(link.OpPermission))
	}
	in := fh.bodies[len(fh.bodies)-1].(link.PermissionInput)
	if !in.Allow || in.Option != "s2" || in.PermissionID != "perm_1" {
		t.Fatalf("forwarded %+v", in)
	}
}

func TestPermissionWithoutOptionsIsOneTimeOnly(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/w")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvPermissionRequired, protocol.PermissionPayload{PermissionID: "perm_1", Action: "Bash"})
	if _, err := svc.ResolvePermission(context.Background(), protocol.ResolvePermissionRequest{CommandID: "r1", PermissionID: "perm_1", Allow: true, Option: "s1"}); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
		t.Fatalf("want invalid_argument, got %v", err)
	}
	if _, err := svc.ResolvePermission(context.Background(), protocol.ResolvePermissionRequest{CommandID: "r2", PermissionID: "perm_1", Allow: false, Message: "no"}); err != nil {
		t.Fatal(err)
	}
	in := fh.bodies[len(fh.bodies)-1].(link.PermissionInput)
	if in.Allow || in.Option != "" || in.Message != "no" {
		t.Fatalf("forwarded %+v", in)
	}
}

func TestAnswerAfterWorkerWithdrewQuestion(t *testing.T) {
	svc, fh := newTestService(t)
	a := start(t, svc, "c1", "/w")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q_1", Text: "?"})
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputResolved, protocol.ResolvedPayload{ID: "q_1", Resolution: "cancelled", By: "worker"})
	_, err := svc.AnswerQuestion(context.Background(), protocol.AnswerQuestionRequest{CommandID: "a1", QuestionID: "q_1", Answer: "x"})
	if protocol.CodeOf(err) != protocol.ErrQuestionClosed || fh.count(link.OpAnswer) != 0 {
		t.Fatalf("stale answer leaked: err=%v forwarded=%d", err, fh.count(link.OpAnswer))
	}
}

func TestAnswerVsWithdrawRace(t *testing.T) {
	for i := 0; i < 20; i++ {
		svc, fh := newTestService(t)
		a := start(t, svc, "c1", "/w")
		hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q_1", Text: "?"})
		var wg sync.WaitGroup
		var answerErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, answerErr = svc.AnswerQuestion(context.Background(), protocol.AnswerQuestionRequest{CommandID: "a1", QuestionID: "q_1", Answer: "x"})
		}()
		go func() {
			defer wg.Done()
			hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputResolved, protocol.ResolvedPayload{ID: "q_1", Resolution: "cancelled", By: "worker"})
		}()
		wg.Wait()
		forwarded := fh.count(link.OpAnswer)
		if (answerErr == nil) != (forwarded == 1) {
			t.Fatalf("iteration %d: answerErr=%v forwarded=%d", i, answerErr, forwarded)
		}
	}
}

func TestReplayedHostEventIgnoredAndResultTruncated(t *testing.T) {
	svc, _ := newTestService(t)
	a := start(t, svc, "c1", "/w")
	raw, _ := json.Marshal(protocol.RunResultPayload{Result: strings.Repeat("x", 40)})
	ev := link.HostEvent{HostSeq: 1000, SessionID: a.SessionID, RunID: a.RunID, Generation: 1, Type: protocol.EvRunCompleted, ObservedAt: time.Now(), Payload: raw}
	for range 2 {
		if err := svc.ApplyHostEvent(context.Background(), "local", "inst", ev); err != nil {
			t.Fatal(err)
		}
	}
	evs, _ := svc.Events(context.Background(), 0, 100)
	n := 0
	for _, e := range evs {
		if e.Type == protocol.EvRunCompleted {
			n++
			var p protocol.RunResultPayload
			_ = json.Unmarshal(e.Payload, &p)
			if len(p.Result) != 16 || !p.ResultTruncated || p.ResultRef != a.RunID {
				t.Fatalf("bad truncation: %+v", p)
			}
		}
	}
	if n != 1 {
		t.Fatalf("run.completed appended %d times", n)
	}
	res, _ := svc.GetResult(context.Background(), a.RunID)
	if len(res.Result) != 40 {
		t.Fatalf("full result not stored: %d", len(res.Result))
	}
	v, _ := svc.GetSession(context.Background(), a.SessionID)
	if v.Outcome != protocol.OutcomeUnknown {
		t.Fatalf("run completion must not imply task completion, got %s", v.Outcome)
	}
}

func TestCrashClosesSessionAndRequests(t *testing.T) {
	svc, _ := newTestService(t)
	a := start(t, svc, "c1", "/w")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "q_1", Text: "?"})
	hostEvent(t, svc, a.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{Stage: "run"})
	v, _ := svc.GetSession(context.Background(), a.SessionID)
	if !v.Closed || v.Health != protocol.HealthCrashed || len(v.OpenQuestions) != 0 {
		t.Fatalf("unexpected view after crash: %+v", v)
	}
}

func TestSSEStreamResumesFromLastEventID(t *testing.T) {
	svc, _ := newTestService(t)
	start(t, svc, "c1", "/a")
	start(t, svc, "c2", "/b")
	srv := httptest.NewServer(NewHandler(svc, svc.log))
	defer srv.Close()

	read := func(lastID string, n int) []protocol.Event {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream", nil)
		if lastID != "" {
			req.Header.Set("Last-Event-ID", lastID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out []protocol.Event
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() && len(out) < n {
			if data, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				var e protocol.Event
				_ = json.Unmarshal([]byte(data), &e)
				out = append(out, e)
			}
		}
		return out
	}
	all := read("0", 2)
	if len(all) != 2 || all[0].Sequence != 1 || all[1].Sequence != 2 {
		t.Fatalf("unexpected first read: %+v", all)
	}
	start(t, svc, "c3", "/c")
	rest := read("2", 1)
	if len(rest) != 1 || rest[0].Sequence != 3 {
		t.Fatalf("resume did not continue after 2: %+v", rest)
	}
}

func TestUsageShownButNotJournaled(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()
	r := start(t, svc, "c-usage", "/w")
	_, before, _ := svc.st.SequenceBounds(ctx)
	hostEvent(t, svc, r.SessionID, r.RunID, protocol.EvUsageUpdated, protocol.Usage{Model: "m",
		Total:     protocol.Tokens{Total: 30},
		Models:    []protocol.ModelUsage{{Model: "m", Tokens: protocol.Tokens{Input: 10, Total: 20}}, {Model: "s", Tokens: protocol.Tokens{Total: 10}}},
		Subagents: []protocol.SubagentUsage{{ID: "a", Type: "scout", Model: "s", Status: "completed", Tokens: 10}}})
	if _, after, _ := svc.st.SequenceBounds(ctx); after != before {
		t.Fatalf("usage was journaled: last sequence %d -> %d", before, after)
	}
	list, err := svc.ListSessions(ctx, false)
	if err != nil || len(list) != 1 || list[0].Usage == nil {
		t.Fatalf("list = %+v, %v", list, err)
	}
	u := list[0].Usage
	if u.Model != "m" || u.Total.Total != 30 || len(u.Models) != 2 || u.Subagents[0].Type != "scout" {
		t.Fatalf("usage = %+v", u)
	}
	hostEvent(t, svc, r.SessionID, r.RunID, protocol.EvUsageUpdated, protocol.Usage{Model: "m", Total: protocol.Tokens{Total: 50}})
	if v, _ := svc.GetSession(ctx, r.SessionID); v.Usage == nil || v.Usage.Total.Total != 50 {
		t.Fatalf("latest snapshot not kept: %+v", v.Usage)
	}
}

func TestHostsListedAndAdded(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()
	if !svc.AddHost("devbox", &fakeHost{}) || svc.AddHost("devbox", &fakeHost{}) {
		t.Fatal("AddHost must add a new name once")
	}
	hosts, err := svc.Hosts(ctx)
	if err != nil || len(hosts.Hosts) != 2 || hosts.Hosts[0].Name != "devbox" || hosts.Hosts[1].Name != "local" {
		t.Fatalf("hosts = %+v, %v", hosts, err)
	}
	if _, err := svc.StartSession(ctx, protocol.StartSessionRequest{CommandID: "c-dev", AgentType: protocol.AgentOMP, Host: "devbox", Cwd: "/w", Prompt: "x"}); err != nil {
		t.Fatalf("start on added host: %v", err)
	}
	if _, err := svc.Quota(ctx, "nope"); protocol.CodeOf(err) != protocol.ErrHostUnknown {
		t.Fatalf("quota for unknown host: %v", err)
	}
}
