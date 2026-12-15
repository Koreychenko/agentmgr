package manager

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

func oneSession(t *testing.T, svc *Service) protocol.OverviewSession {
	t.Helper()
	v, err := svc.Overview(t.Context())
	if err != nil || len(v.Sessions) != 1 || v.SnapshotAt.IsZero() {
		t.Fatalf("overview: %+v, %v", v, err)
	}
	return v.Sessions[0]
}

func TestOverviewRunScope(t *testing.T) {
	ctx := t.Context()
	svc, host := newTestService(t)
	req := protocol.StartSessionRequest{CommandID: "start", Host: "local", AgentType: protocol.AgentCodex,
		Cwd: "/private", Prompt: "private instructions", PublicTitle: "Check navigation"}
	a, err := svc.StartSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if s := oneSession(t, svc); s.Title != req.PublicTitle || s.LastContactAt != nil || s.Milestone != nil {
		t.Fatalf("dispatch is not a worker observation: %+v", s)
	}
	req.PublicTitle = "Different label"
	if _, err := svc.StartSession(ctx, req); protocol.CodeOf(err) != protocol.ErrCommandConflict {
		t.Fatalf("relabelled retry: %v", err)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: "private"})
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunCompleted, protocol.RunResultPayload{Result: "private result"})
	if s := oneSession(t, svc); s.Run != protocol.RunCompleted || s.Milestone != nil || len(s.Attention) != 0 {
		t.Fatalf("a completed turn is not task completion: %+v", s)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvTaskCompleted, protocol.TaskCompletedPayload{Summary: "private summary"})
	first := oneSession(t, svc)
	if m := first.Milestone; m == nil || m.RunID != a.RunID || m.Source != "worker" || m.At.IsZero() || m.Text != "Task reported complete" {
		t.Fatalf("explicit report: %+v", m)
	}
	host.fail = errors.New("private rejection")
	if _, err := svc.SendMessage(ctx, protocol.SendMessageRequest{SessionID: a.SessionID, CommandID: "rejected", Text: "private", PublicTitle: "Rejected"}); err == nil {
		t.Fatal("expected dispatch rejection")
	}
	if s := oneSession(t, svc); s.Title != first.Title || s.RunID != a.RunID {
		t.Fatalf("rejected follow-up replaced current turn: %+v", s)
	}
	host.fail = nil
	for _, title := range []string{"", "Verify keyboard shortcuts"} {
		b, err := svc.SendMessage(ctx, protocol.SendMessageRequest{SessionID: a.SessionID, CommandID: "next" + title, Text: "private follow-up", PublicTitle: title})
		if err != nil {
			t.Fatal(err)
		}
		hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvTaskCompleted, protocol.TaskCompletedPayload{Summary: "private late report"})
		s := oneSession(t, svc)
		if s.SessionID != a.SessionID || s.RunID != b.RunID || s.Title != title || s.Milestone != nil || s.Run != protocol.RunRunning {
			t.Fatalf("new turn inherited state: %+v", s)
		}
	}
}

func TestOverviewUnixProjection(t *testing.T) {
	ctx := t.Context()
	svc, _ := newTestService(t)
	remote := &fakeHost{}
	svc.AddHost("devbox", remote)
	socket := filepath.Join(t.TempDir(), "api.sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: NewHandler(svc, svc.log)}
	go srv.Serve(l)
	t.Cleanup(func() { _ = srv.Close() })
	client := NewClient(socket)
	a, err := client.StartSession(ctx, protocol.StartSessionRequest{CommandID: "private-command", Host: "devbox", AgentType: protocol.AgentClaude,
		Cwd: "/private/path", Prompt: "private prompt", PublicTitle: "Check dashboard"})
	if err != nil {
		t.Fatal(err)
	}
	event := func(typ protocol.EventType, payload any) {
		t.Helper()
		raw, _ := json.Marshal(payload)
		if err := svc.ApplyHostEvent(ctx, "devbox", "ssh", link.HostEvent{HostSeq: seq.Add(1), SessionID: a.SessionID, RunID: a.RunID,
			Generation: 1, ObservedAt: time.Now(), Type: typ, Reason: "private reason", Payload: raw}); err != nil {
			t.Fatal(err)
		}
	}
	event(protocol.EvSessionReady, protocol.ReadyPayload{NativeSessionID: "private-native"})
	event(protocol.EvUsageUpdated, protocol.Usage{Model: "private-model"})
	event(protocol.EvInputRequired, protocol.QuestionPayload{QuestionID: "private-q", Text: "private question", Options: []string{"private option"}})
	event(protocol.EvPermissionRequired, protocol.PermissionPayload{PermissionID: "private-p", Action: "private action", Input: json.RawMessage(`{"path":"/private"}`)})
	if err := svc.Ack(ctx, 1); err != nil {
		t.Fatal(err)
	}
	before, err := client.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.Overview(ctx)
	if err != nil || len(snapshot.Sessions) != 1 {
		t.Fatalf("overview: %+v %v", snapshot, err)
	}
	s := snapshot.Sessions[0]
	if s.Host != "devbox" || s.AgentType != protocol.AgentClaude || s.Title != "Check dashboard" || s.LastContactAt == nil ||
		!slices.Equal(s.Attention, []string{"input", "permission"}) || s.Stale {
		t.Fatalf("remote session: %+v", s)
	}
	var raw json.RawMessage
	if err := client.do(ctx, "GET", "/v1/overview", nil, &raw); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"private", "cwd", "payload", "native_session_id", "question_id", "permission_id", "usage", "actions", "acked", "sequence"} {
		if strings.Contains(string(raw), key) {
			t.Fatalf("leaked %q in %s", key, raw)
		}
	}
	after, err := client.Snapshot(ctx)
	if err != nil || after.Acked != before.Acked || after.LastSequence != before.LastSequence || len(remote.calls) != 1 ||
		len(after.Sessions[0].OpenQuestions) != 1 || len(after.Sessions[0].OpenPermissions) != 1 {
		t.Fatalf("overview mutated controller state: %+v %v", after, err)
	}
	if _, err := client.AnswerQuestion(ctx, protocol.AnswerQuestionRequest{CommandID: "answer", QuestionID: "private-q", Answer: "private answer"}); err != nil {
		t.Fatal(err)
	}
	s = oneSession(t, svc)
	if !slices.Equal(s.Attention, []string{"permission"}) || s.Milestone == nil || s.Milestone.Source != "controller" || s.Milestone.Text != "Answer recorded" {
		t.Fatalf("remaining request: %+v", s)
	}
	if _, err := client.ResolvePermission(ctx, protocol.ResolvePermissionRequest{CommandID: "resolve", PermissionID: "private-p"}); err != nil {
		t.Fatal(err)
	}
	if s = oneSession(t, svc); len(s.Attention) != 0 || s.Milestone == nil || s.Milestone.Text != "Decision recorded" {
		t.Fatalf("decision: %+v", s)
	}
}

func TestOverviewQuietUnreachableFailed(t *testing.T) {
	ctx := t.Context()
	svc, _ := newTestService(t)
	a := start(t, svc, "first", "/private")
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvSessionReady, nil)
	old := time.Now().Add(-time.Hour)
	if err := svc.st.InTx(ctx, func(tx *store.Tx) error {
		s, err := tx.GetSession(a.SessionID)
		if err != nil {
			return err
		}
		s.LastContactAt = old
		return tx.SaveSession(s)
	}); err != nil {
		t.Fatal(err)
	}
	// Quiet is not stale: the host link is up, so the state shown is current.
	if s := oneSession(t, svc); s.Stale || !s.Quiet || s.Health != protocol.HealthResponsive || len(s.Attention) != 0 || !s.LastContactAt.Equal(old) {
		t.Fatalf("quiet session: %+v", s)
	}
	if err := svc.HostLost(ctx, "local", old); err != nil {
		t.Fatal(err)
	}
	if s := oneSession(t, svc); !s.Stale || s.Quiet || s.Health != protocol.HealthUnreachable || s.Closed || !slices.Contains(s.Attention, "unreachable") {
		t.Fatalf("lost link: %+v", s)
	}
	if err := svc.HostRestored(ctx, "local", link.Snapshot{Workers: []link.WorkerSnapshot{{SessionID: a.SessionID}}}, true); err != nil {
		t.Fatal(err)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunStalled, protocol.FailurePayload{Detail: "private detail"})
	if s := oneSession(t, svc); s.Stale || !slices.Equal(s.Attention, []string{"stalled"}) {
		t.Fatalf("stalled: %+v", s)
	}
	hostEvent(t, svc, a.SessionID, a.RunID, protocol.EvRunFailed, protocol.RunResultPayload{Error: "private failure"})
	hostEvent(t, svc, a.SessionID, "", protocol.EvAgentCrashed, protocol.FailurePayload{Detail: "private crash"})
	if s := oneSession(t, svc); !s.Closed || s.Run != protocol.RunFailed || !slices.Equal(s.Attention, []string{"crashed", "failed"}) || s.Milestone != nil {
		t.Fatalf("crash: %+v", s)
	}
}

func TestOverviewLaunchFailureAndTitleLimits(t *testing.T) {
	svc, host := newTestService(t)
	host.fail = errors.New("private launch failure")
	req := protocol.StartSessionRequest{CommandID: "start", Host: "local", AgentType: protocol.AgentOMP, Cwd: "/private", Prompt: "private"}
	for _, bad := range []string{"  ", "path /private", `C:\private`, "line\nbreak", "\u202eabc", strings.Repeat("界", 81)} {
		req.PublicTitle = bad
		if _, err := svc.StartSession(t.Context(), req); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
			t.Fatalf("accepted public title %q: %v", bad, err)
		}
	}
	req.PublicTitle = strings.Repeat("界", 80)
	if _, err := svc.StartSession(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if s := oneSession(t, svc); !s.Closed || s.Title != req.PublicTitle || s.LastContactAt != nil || !slices.Equal(s.Attention, []string{"failed"}) {
		t.Fatalf("failed dispatch: %+v", s)
	}
}
