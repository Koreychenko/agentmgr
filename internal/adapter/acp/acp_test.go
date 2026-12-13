package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestMain(m *testing.M) {
	if os.Getenv("ACP_FAKE_AGENT") == "1" {
		fakeAgent()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type harness struct {
	t   *testing.T
	w   *worker
	log string
}

func launch(t *testing.T, prof Profile, mode, prompt string) (*harness, error) {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "agent.log")
	t.Setenv("ACP_FAKE_AGENT", "1")
	t.Setenv("ACP_FAKE_MODE", mode)
	t.Setenv("ACP_FAKE_LOG", logPath)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	prof.Args = []string{"-test.run=^$"}
	if prof.Name == "" {
		prof.Name = "fake"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w, err := startWorker(ctx, self, prof, adapter.StartSpec{SessionID: "s1", Cwd: dir, Prompt: prompt,
		SelfBinary: "/opt/agentmgr", SupervisorSocket: "/run/sup.sock"})
	if err != nil {
		return nil, err
	}
	h := &harness{t: t, w: w, log: logPath}
	t.Cleanup(func() {
		w.Kill(syscall.SIGKILL)
		for range w.Events() {
		}
	})
	return h, nil
}

func mustLaunch(t *testing.T, prof Profile, mode, prompt string) *harness {
	t.Helper()
	h, err := launch(t, prof, mode, prompt)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// next returns the next event of one of kinds, skipping others.
func (h *harness) next(kinds ...adapter.Kind) adapter.Event {
	h.t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case ev, ok := <-h.w.Events():
			if !ok {
				h.t.Fatalf("events closed while waiting for %v", kinds)
			}
			for _, k := range kinds {
				if ev.Kind == k {
					return ev
				}
			}
		case <-timeout:
			h.t.Fatalf("timeout waiting for %v", kinds)
		}
	}
}

// sent returns the messages the adapter wrote with the given method.
func (h *harness) sent(method string) []map[string]any {
	h.t.Helper()
	f, err := os.Open(h.log)
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	var out []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil && (method == "" || m["method"] == method) {
			out = append(out, m)
		}
	}
	return out
}

func promptText(m map[string]any) string {
	p := m["params"].(map[string]any)["prompt"].([]any)
	return p[0].(map[string]any)["text"].(string)
}

func TestHandshakeAttachesWorkerToolsAndInstructions(t *testing.T) {
	h := mustLaunch(t, Profile{WorkerTools: true}, "", "HELLO")
	if ev := h.next(adapter.Ready); ev.NativeSessionID != "fake-session" {
		t.Fatalf("ready = %+v", ev)
	}
	h.next(adapter.RunCompleted)
	ini := h.sent("initialize")[0]["params"].(map[string]any)
	if ini["protocolVersion"].(float64) != 1 {
		t.Fatalf("initialize = %v", ini)
	}
	caps := ini["clientCapabilities"].(map[string]any)
	if caps["terminal"] != false || caps["fs"].(map[string]any)["writeTextFile"] != false {
		t.Fatalf("client capabilities must not offer fs/terminal: %v", caps)
	}
	servers := h.sent("session/new")[0]["params"].(map[string]any)["mcpServers"].([]any)
	if len(servers) != 1 {
		t.Fatalf("mcpServers = %v", servers)
	}
	s := servers[0].(map[string]any)
	args, _ := json.Marshal(s["args"])
	if s["name"] != MCPServerName || s["command"] != "/opt/agentmgr" ||
		string(args) != `["worker-tools","--session","s1","--socket","/run/sup.sock","--no-permission-prompt"]` {
		t.Fatalf("worker-tools server = %v", s)
	}
	text := promptText(h.sent("session/prompt")[0])
	if !strings.HasPrefix(text, instructionsWithTools) || !strings.HasSuffix(text, "HELLO") {
		t.Fatalf("first prompt = %q", text)
	}
	caps2 := h.w.Capabilities()
	if caps2["questions"] != protocol.CapSupported || caps2["task_completion"] != protocol.CapSupported || caps2["probe"] != protocol.CapUnsupported {
		t.Fatalf("capabilities = %v", caps2)
	}
}

func TestWithoutWorkerToolsQuestionsAreUnsupported(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "HELLO")
	h.next(adapter.RunCompleted)
	if servers := h.sent("session/new")[0]["params"].(map[string]any)["mcpServers"].([]any); len(servers) != 0 {
		t.Fatalf("mcpServers = %v", servers)
	}
	if text := promptText(h.sent("session/prompt")[0]); !strings.HasPrefix(text, instructionsWithoutTools) {
		t.Fatalf("first prompt = %q", text)
	}
	c := h.w.Capabilities()
	if c["questions"] != protocol.CapUnsupported || c["task_completion"] != protocol.CapUnsupported || c["steer"] != protocol.CapUnsupported || c["usage"] != protocol.CapUnsupported {
		t.Fatalf("capabilities = %v", c)
	}
}

func TestTurnTextToolsAndCumulativeUsage(t *testing.T) {
	h := mustLaunch(t, Profile{UsageCumulative: true}, "", "HELLO")
	h.next(adapter.ToolStart)
	h.next(adapter.ToolEnd)
	u := h.next(adapter.UsageUpdated).Usage
	if u.Model != "fake:model" || u.Total.Input != 80 || u.Total.CacheRead != 20 || u.Total.Output != 10 || u.Total.Reasoning != 5 || u.Total.Total != 115 {
		t.Fatalf("usage = %+v", u)
	}
	if ev := h.next(adapter.RunCompleted); ev.Text != "world" {
		t.Fatalf("result = %q, want the final message after the tool call", ev.Text)
	}
	// Continuation: a new turn in the same session; usage is replaced, not added.
	if err := h.w.Send(context.Background(), "HELLO again", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	if u := h.next(adapter.UsageUpdated).Usage; u.Total.Total != 115 {
		t.Fatalf("cumulative usage was added up: %+v", u.Total)
	}
	h.next(adapter.RunCompleted)
	prompts := h.sent("session/prompt")
	if len(prompts) != 2 || promptText(prompts[1]) != "HELLO again" {
		t.Fatalf("prompts = %v", prompts)
	}
}

func TestPerTurnUsageIsNotReported(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "HELLO")
	for {
		ev := h.next(adapter.UsageUpdated, adapter.RunCompleted)
		if ev.Kind == adapter.UsageUpdated {
			t.Fatal("usage of unverified semantics must not be reported")
		}
		return
	}
}

func outcomeOf(t *testing.T, text string) map[string]any {
	t.Helper()
	var r struct {
		Outcome map[string]any `json:"outcome"`
	}
	if err := json.Unmarshal([]byte(text), &r); err != nil {
		t.Fatalf("result %q: %v", text, err)
	}
	return r.Outcome
}

func TestPermissionAllowSelectsOnlyAllowOnce(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "PERM")
	ev := h.next(adapter.Permission)
	if ev.Action != "execute: rm -rf x" || !strings.Contains(string(ev.Input), "rm -rf x") || len(ev.Options) != 4 {
		t.Fatalf("permission = %+v", ev)
	}
	if err := ev.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatal(err)
	}
	if o := outcomeOf(t, h.next(adapter.RunCompleted).Text); o["outcome"] != "selected" || o["optionId"] != "ao" {
		t.Fatalf("outcome = %v", o)
	}
	if err := ev.Respond(adapter.Reply{Allow: true}); protocol.CodeOf(err) != protocol.ErrQuestionClosed {
		t.Fatalf("second answer err = %v", err)
	}
}

func TestPermissionDenySelectsRejectOnce(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "PERM")
	ev := h.next(adapter.Permission)
	if err := ev.Respond(adapter.Reply{Allow: false, Message: "no"}); err != nil {
		t.Fatal(err)
	}
	if o := outcomeOf(t, h.next(adapter.RunCompleted).Text); o["outcome"] != "selected" || o["optionId"] != "ro" {
		t.Fatalf("outcome = %v", o)
	}
}

func TestPermissionWithoutOneTimeOptionsIsCancelled(t *testing.T) {
	for _, allow := range []bool{true, false} {
		h := mustLaunch(t, Profile{}, "", "PERMNOONCE")
		ev := h.next(adapter.Permission)
		err := ev.Respond(adapter.Reply{Allow: allow})
		if allow && err == nil {
			t.Fatal("allow without an allow_once option must report an error")
		}
		if !allow && err != nil {
			t.Fatal(err)
		}
		if o := outcomeOf(t, h.next(adapter.RunCompleted).Text); o["outcome"] != "cancelled" {
			t.Fatalf("allow=%v: outcome = %v, want cancelled (never an always option)", allow, o)
		}
	}
}

func TestPermissionTimeoutWithdrawsRequest(t *testing.T) {
	h := mustLaunch(t, Profile{PermissionTimeout: 100 * time.Millisecond}, "", "PERM")
	ev := h.next(adapter.Permission)
	if c := h.next(adapter.PermissionCancelled); c.NativeID != ev.NativeID {
		t.Fatalf("cancelled %q, want %q", c.NativeID, ev.NativeID)
	}
	if err := ev.Respond(adapter.Reply{Allow: true}); protocol.CodeOf(err) != protocol.ErrQuestionClosed {
		t.Fatalf("late answer err = %v", err)
	}
	if o := outcomeOf(t, h.next(adapter.RunCompleted).Text); o["outcome"] != "cancelled" {
		t.Fatalf("the agent must get the cancelled outcome on timeout: %v", o)
	}
}

func TestPermissionAfterInterruptIsCancelledWithoutAsking(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "LATEASK")
	h.next(adapter.Ready)
	time.Sleep(100 * time.Millisecond)
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	ev := h.next(adapter.Permission, adapter.RunCancelled, adapter.RunCompleted)
	if ev.Kind != adapter.RunCancelled {
		t.Fatalf("a permission requested after the interrupt reached the controller: %+v", ev)
	}
	if o := outcomeOf(t, ev.Text); o["outcome"] != "cancelled" {
		t.Fatalf("outcome = %v", o)
	}
}

func TestSendAfterInterruptRuns(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "SLOW")
	h.next(adapter.Ready)
	time.Sleep(100 * time.Millisecond)
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := h.w.Send(context.Background(), "do Y instead", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	if ev := h.next(adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled); ev.Kind != adapter.RunCompleted || ev.Text != "echo:do Y instead" {
		t.Fatalf("event = %v %q", ev.Kind, ev.Text)
	}
}

func TestQueuedMessagesAfterFailureAreReported(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "HOLDREFUSE")
	h.next(adapter.Ready)
	if err := h.w.Send(context.Background(), "next", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	ev := h.next(adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled)
	if ev.Kind != adapter.RunFailed || !strings.Contains(ev.Text, "1 queued message(s) were not delivered") {
		t.Fatalf("event = %v %q", ev.Kind, ev.Text)
	}
}

func TestInterruptCancelsPendingPermissionAndTurn(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "PERM")
	ev := h.next(adapter.Permission)
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c := h.next(adapter.PermissionCancelled); c.NativeID != ev.NativeID {
		t.Fatalf("cancelled %q", c.NativeID)
	}
	done := h.next(adapter.RunCancelled)
	if o := outcomeOf(t, done.Text); o["outcome"] != "cancelled" {
		t.Fatalf("permission outcome after interrupt = %v", o)
	}
	if len(h.sent("session/cancel")) != 1 {
		t.Fatal("session/cancel not sent")
	}
}

func TestInterruptSlowTurn(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "SLOW")
	h.next(adapter.Ready)
	time.Sleep(100 * time.Millisecond)
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ev := h.next(adapter.RunCancelled, adapter.RunCompleted); ev.Kind != adapter.RunCancelled || ev.Text != "working" {
		t.Fatalf("event = %+v", ev)
	}
	// Idle interrupt is a no-op.
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFollowUpsQueueIntoOneRun(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "HOLD")
	h.next(adapter.Ready)
	for _, s := range []string{"second", "third"} {
		if err := h.w.Send(context.Background(), s, protocol.DeliverQueue); err != nil {
			t.Fatal(err)
		}
	}
	if ev := h.next(adapter.RunCompleted, adapter.RunFailed); ev.Text != "echo:second\n\nthird" {
		t.Fatalf("event = %+v", ev)
	}
	if n := len(h.sent("session/prompt")); n != 2 {
		t.Fatalf("prompts = %d, want 2", n)
	}
}

func TestSteer(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "SLOW")
	h.next(adapter.Ready)
	if err := h.w.Send(context.Background(), "x", protocol.DeliverSteer); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
		t.Fatalf("steer err = %v", err)
	}
	if n := len(h.sent("session/prompt")); n != 1 {
		t.Fatalf("a refused steer must not reach the agent: %d prompts", n)
	}
	if c := h.w.Capabilities()["steer"]; c != protocol.CapUnsupported {
		t.Fatalf("steer capability = %v", c)
	}
}

func TestFailures(t *testing.T) {
	cases := []struct {
		prof   Profile
		prompt string
		want   adapter.Kind
		text   string
	}{
		{Profile{}, "REFUSE", adapter.RunFailed, "turn stopped: refusal\nno"},
		{Profile{}, "ERROR", adapter.RunFailed, "session/prompt: Internal error: provider exploded (code -32603)"},
		{Profile{SilentFailures: true}, "SILENT", adapter.RunFailed, "fake ended the turn without any output"},
		{Profile{}, "SILENT", adapter.RunCompleted, ""},
		{Profile{FailureText: func(s string) bool { return strings.HasPrefix(s, "echo:") }}, "BOOM", adapter.RunFailed, "echo:"},
		{Profile{FailureText: func(s string) bool { return strings.HasPrefix(s, "API failed") }}, "FAILLATE", adapter.RunFailed, "API failed: 500"},
	}
	for _, c := range cases {
		h := mustLaunch(t, c.prof, "", c.prompt)
		ev := h.next(adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled)
		if ev.Kind != c.want || !strings.HasPrefix(ev.Text, c.text) {
			t.Errorf("%s: event = %v %q", c.prompt, ev.Kind, ev.Text)
		}
	}
}

func TestAgentExitClosesEvents(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "EXIT")
	for range h.w.Events() {
	}
	if st := h.w.Exit(); st.Code == nil || *st.Code != 3 {
		t.Fatalf("exit = %+v", st)
	}
}

func TestClientMethodsAreRefused(t *testing.T) {
	h := mustLaunch(t, Profile{}, "", "FS")
	ev := h.next(adapter.RunCompleted)
	if !strings.Contains(ev.Text, "-32601") {
		t.Fatalf("fs/read_text_file reply = %q", ev.Text)
	}
}

func TestStartErrors(t *testing.T) {
	_, err := launch(t, Profile{AuthHint: "run login"}, "auth", "x")
	if err == nil || !strings.Contains(err.Error(), "Authentication required") || !strings.Contains(err.Error(), "run login") {
		t.Fatalf("auth err = %v", err)
	}
	var ce *callError
	if !errors.As(err, &ce) || ce.rpc == nil || ce.rpc.Code != codeAuthRequired {
		t.Fatalf("auth err does not keep the rpc error: %v", err)
	}
	if _, err := launch(t, Profile{}, "v2", "x"); err == nil || !strings.Contains(err.Error(), "protocol version") {
		t.Fatalf("v2 err = %v", err)
	}
}

func TestAutoApproveIsTurnedOff(t *testing.T) {
	h := mustLaunch(t, Profile{}, "autoapprove", "HELLO")
	h.next(adapter.RunCompleted)
	set := h.sent("session/set_config_option")
	if len(set) != 1 {
		t.Fatalf("set_config_option sent %d times", len(set))
	}
	p := set[0]["params"].(map[string]any)
	if p["configId"] != "auto_approve" || p["value"] != false {
		t.Fatalf("set_config_option = %v", p)
	}
}

func TestDecide(t *testing.T) {
	opts := []permOption{{"aa", "Always", "allow_always"}, {"ao", "Once", "allow_once"}, {"ro", "Reject", "reject_once"}}
	if o, _ := decide(adapter.Reply{Cancel: true, Allow: true}, opts); o["outcome"] != "cancelled" {
		t.Fatalf("cancel = %v", o)
	}
	if o, _ := decide(adapter.Reply{Allow: true}, opts); o["optionId"] != "ao" {
		t.Fatalf("allow = %v", o)
	}
	if o, _ := decide(adapter.Reply{}, opts); o["optionId"] != "ro" {
		t.Fatalf("deny = %v", o)
	}
	if o, _ := decide(adapter.Reply{}, opts[:2]); o["outcome"] != "cancelled" {
		t.Fatalf("deny without reject_once = %v", o)
	}
}
