package supervisor

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

func testSupervisor(t *testing.T) (*Supervisor, *wstate) {
	t.Helper()
	s := New(config.Default(), nil, "", slog.New(slog.NewTextHandler(io.Discard, nil)))
	ws := &wstate{sessionID: "ses_1", generation: 1, runID: "run_1", run: protocol.RunRunning, pending: map[string]*pendingReq{}}
	s.workers[ws.sessionID] = ws
	return s, ws
}

func TestResumeReservesNativeSessionDuringStartup(t *testing.T) {
	s, _ := testSupervisor(t)
	release := make(chan struct{})
	defer close(release)
	s.starters = map[protocol.AgentType]adapter.Starter{
		protocol.AgentClaude: func(context.Context, adapter.StartSpec) (adapter.Worker, error) {
			<-release
			return nil, context.Canceled
		},
	}
	in := link.StartWorker{SessionID: "ses_a", AgentType: protocol.AgentClaude, Prompt: "p", ResumeSessionID: "bf93b17c-f870-4822-a59e-fdb58daaa208"}
	if err := s.start(in); err != nil {
		t.Fatal(err)
	}
	in.SessionID = "ses_b"
	if err := s.start(in); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("duplicate writer: %v", err)
	}
}

// waitPermission waits for the permission.required event and returns its payload.
func waitPermission(t *testing.T, s *Supervisor) protocol.PermissionPayload {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		for _, ev := range s.journal {
			if ev.Type == protocol.EvPermissionRequired {
				s.mu.Unlock()
				var p protocol.PermissionPayload
				_ = json.Unmarshal(ev.Payload, &p)
				return p
			}
		}
		s.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no permission.required event")
	return protocol.PermissionPayload{}
}

type result struct {
	reply link.WorkerReply
	err   error
}

func request(s *Supervisor, req link.WorkerRequest) chan result {
	ch := make(chan result, 1)
	go func() {
		r, err := s.workerRequest(context.Background(), req)
		out, _ := r.(link.WorkerReply)
		ch <- result{out, err}
	}()
	return ch
}

const (
	dirUpdate  = `{"type":"addDirectories","directories":["/w"],"destination":"session"}`
	modeUpdate = `{"type":"setMode","mode":"acceptEdits","destination":"session"}`
)

func TestPermissionOptionsNumberedAndChosenUpdateReturnedVerbatim(t *testing.T) {
	s, _ := testSupervisor(t)
	done := request(s, link.WorkerRequest{SessionID: "ses_1", Kind: "permission", Action: "Bash", Input: json.RawMessage(`{"command":"touch a.txt"}`),
		PermissionOptions: []protocol.PermissionOption{
			{ID: "evil", Update: json.RawMessage(dirUpdate)},
			{Update: json.RawMessage(`"not an object"`)},
			{Update: json.RawMessage(modeUpdate)},
		}})
	p := waitPermission(t, s)
	if len(p.Options) != 2 || p.Options[0].ID != "s1" || p.Options[1].ID != "s2" ||
		string(p.Options[0].Update) != dirUpdate || string(p.Options[1].Update) != modeUpdate {
		t.Fatalf("options = %+v", p.Options)
	}
	// Invalid choices are rejected and leave the request open.
	for _, in := range []link.PermissionInput{
		{SessionID: "ses_1", PermissionID: p.PermissionID, Allow: true, Option: "evil"},
		{SessionID: "ses_1", PermissionID: p.PermissionID, Allow: false, Option: "s1"},
	} {
		if err := s.resolvePermission(in); protocol.CodeOf(err) != protocol.ErrInvalidArgument {
			t.Fatalf("%+v: want invalid_argument, got %v", in, err)
		}
	}
	if err := s.resolvePermission(link.PermissionInput{SessionID: "ses_1", PermissionID: p.PermissionID, Allow: true, Option: "s2"}); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || !r.reply.Allow || string(r.reply.UpdatedPermissions) != "["+modeUpdate+"]" {
		t.Fatalf("reply = %+v, err = %v", r.reply, r.err)
	}
}

func TestPermissionOneTimeAllowAndDenyCarryNoUpdates(t *testing.T) {
	for _, allow := range []bool{true, false} {
		s, _ := testSupervisor(t)
		done := request(s, link.WorkerRequest{SessionID: "ses_1", Kind: "permission", Action: "Write",
			PermissionOptions: []protocol.PermissionOption{{Update: json.RawMessage(modeUpdate)}}})
		p := waitPermission(t, s)
		if err := s.resolvePermission(link.PermissionInput{SessionID: "ses_1", PermissionID: p.PermissionID, Allow: allow, Message: "m"}); err != nil {
			t.Fatal(err)
		}
		r := <-done
		if r.err != nil || r.reply.Allow != allow || len(r.reply.UpdatedPermissions) != 0 {
			t.Fatalf("allow=%v: reply = %+v, err = %v", allow, r.reply, r.err)
		}
	}
}

func TestQuestionIgnoresPermissionOptions(t *testing.T) {
	s, ws := testSupervisor(t)
	done := request(s, link.WorkerRequest{SessionID: "ses_1", Kind: "question", Text: "?",
		PermissionOptions: []protocol.PermissionOption{{Update: json.RawMessage(modeUpdate)}}})
	var id string
	for id == "" {
		ws.mu.Lock()
		for k := range ws.pending {
			id = k
		}
		ws.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	if err := s.resolve("ses_1", id, adapter.Reply{Text: "ok"}, ""); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.reply.Text != "ok" || len(r.reply.UpdatedPermissions) != 0 {
		t.Fatalf("reply = %+v, err = %v", r.reply, r.err)
	}
}
