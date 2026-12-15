package supervisor

import (
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// closeIdle stops only an idle worker, checked together with stopping it.
func TestCloseIdleRefusesWork(t *testing.T) {
	s, ws := testSupervisor(t)
	ws.agentType = protocol.AgentCline // no takeover path: irrelevant here
	if err := s.closeIdle("ses_1"); protocol.CodeOf(err) != protocol.ErrBusy {
		t.Fatalf("starting worker: %v", err)
	}
	ws.w, ws.ready = &stubWorker{}, true
	for name, setup := range map[string]func(){
		"running":    func() { ws.run = protocol.RunRunning },
		"stalled":    func() { ws.run = protocol.RunStalled },
		"question":   func() { ws.run = protocol.RunCompleted; ws.pending["q"] = &pendingReq{kind: "question"} },
		"background": func() { ws.background = protocol.BackgroundPayload{State: protocol.BackgroundRunning} },
		"unknown":    func() { ws.background = protocol.BackgroundPayload{State: protocol.BackgroundUnknown} },
		"own turn":   func() { ws.selfTurn = true },
	} {
		ws.run, ws.pending, ws.background, ws.selfTurn = protocol.RunCompleted, map[string]*pendingReq{}, protocol.BackgroundPayload{}, false
		setup()
		if err := s.closeIdle("ses_1"); protocol.CodeOf(err) != protocol.ErrBusy || ws.closing {
			t.Fatalf("%s: %v (closing %v)", name, err, ws.closing)
		}
	}
	ws.run, ws.pending, ws.background, ws.selfTurn = protocol.RunCompleted, map[string]*pendingReq{}, protocol.BackgroundPayload{}, false
	if err := s.closeIdle("ses_1"); err != nil || !ws.closing || ws.handoff {
		t.Fatalf("idle: %v closing=%v handoff=%v", err, ws.closing, ws.handoff)
	}
	if err := s.closeIdle("ses_1"); err != nil {
		t.Fatalf("repeated: %v", err)
	}
	if err := s.release("ses_1"); protocol.CodeOf(err) == "" || err == nil {
		t.Fatalf("release of a closing worker: %v", err)
	}
	if err := s.closeIdle("ses_none"); protocol.CodeOf(err) != protocol.ErrSessionNotFound {
		t.Fatalf("unknown session: %v", err)
	}
}
