package acp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// ocProfile mirrors the OpenCode profile's features (internal/adapter/opencode).
var ocProfile = Profile{Name: "opencode", UsagePerTurn: true, UsageInputExcludesCache: true, Elicitation: true,
	Resume: true, Steering: true, DenialEndsTurn: true, ChildSessions: true}

func answer(t *testing.T, ev adapter.Event, text string) {
	t.Helper()
	if err := ev.Respond(adapter.Reply{Text: text}); err != nil {
		t.Fatalf("answer %q to %s: %v", text, ev.NativeID, err)
	}
}

func TestOpenCodeHandshake(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "hi")
	h.next(adapter.RunCompleted)
	ini := h.sent("initialize")[0]["params"].(map[string]any)["clientCapabilities"].(map[string]any)
	if ini["elicitation"] == nil || ini["_meta"].(map[string]any)["opencode/child-session-updates"] != true {
		t.Fatalf("client capabilities %v", ini)
	}
	c := h.w.Capabilities()
	for _, k := range []string{"questions", "steer", "usage"} {
		if c[k] != protocol.CapSupported {
			t.Errorf("%s = %v", k, c[k])
		}
	}
	// Without the elicitation feature nothing is advertised.
	h2 := mustLaunch(t, Profile{}, "oc", "hi")
	h2.next(adapter.RunCompleted)
	ini2 := h2.sent("initialize")[0]["params"].(map[string]any)["clientCapabilities"].(map[string]any)
	if ini2["elicitation"] != nil || ini2["_meta"] != nil {
		t.Fatalf("client capabilities %v", ini2)
	}
	if h2.w.Capabilities()["steer"] == protocol.CapSupported {
		t.Fatal("steer without the profile feature")
	}
}

func TestElicitationFormBecomesQuestions(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "ELICIT")
	qs := map[string]adapter.Event{}
	var order []string
	for len(qs) < 4 {
		ev := h.next(adapter.Question)
		key := ev.NativeID[strings.LastIndex(ev.NativeID, "/")+1:]
		qs[key] = ev
		order = append(order, key)
	}
	if strings.Join(order, ",") != "color,ok,n,tags" {
		t.Fatalf("questions in order %v", order)
	}
	color := qs["color"]
	if !strings.Contains(color.Text, "Need input (4 fields; this is \"color\")") || !strings.Contains(color.Text, "Colour: Pick a colour") ||
		!strings.Contains(color.Text, "type your own answer") || strings.Join(color.Options, "|") != "Red|Blue" {
		t.Fatalf("colour question %+v", color)
	}
	if strings.Join(qs["ok"].Options, "|") != "yes|no" {
		t.Fatalf("boolean options %v", qs["ok"].Options)
	}
	answer(t, color, "blue") // matched case-insensitively by title
	answer(t, qs["ok"], "да")
	answer(t, qs["tags"], "a, c")
	// An unusable answer is accepted and asked again.
	answer(t, qs["n"], "9")
	again := h.next(adapter.Question)
	if !strings.HasSuffix(again.NativeID, "/n#2") || !strings.Contains(again.Text, "Your previous answer could not be used: 9 is out of the allowed range.") {
		t.Fatalf("re-ask %+v", again)
	}
	if err := qs["n"].Respond(adapter.Reply{Text: "3"}); protocol.CodeOf(err) != protocol.ErrQuestionClosed {
		t.Fatalf("answering the replaced question: %v", err)
	}
	answer(t, again, "3")
	done := h.next(adapter.RunCompleted)
	var r struct {
		Action  string         `json:"action"`
		Content map[string]any `json:"content"`
	}
	if err := json.Unmarshal([]byte(done.Text), &r); err != nil {
		t.Fatal(done.Text)
	}
	want := `{"color":"b","n":3,"ok":true,"tags":["a","c"]}`
	if got, _ := json.Marshal(r.Content); r.Action != "accept" || string(got) != want {
		t.Fatalf("reply %s", done.Text)
	}
}

func TestElicitationCustomAnswerAndCancel(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "ELICIT")
	first := h.next(adapter.Question)
	answer(t, first, "turquoise") // no option: OpenCode's free-text companion
	rest := []adapter.Event{h.next(adapter.Question), h.next(adapter.Question), h.next(adapter.Question)}
	if err := rest[0].Respond(adapter.Reply{Cancel: true}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		h.next(adapter.QuestionCancelled)
	}
	if done := h.next(adapter.RunCompleted); done.Text != `{"action":"cancel"}` {
		t.Fatalf("reply %s", done.Text)
	}
	if err := rest[1].Respond(adapter.Reply{Text: "x"}); protocol.CodeOf(err) != protocol.ErrQuestionClosed {
		t.Fatal(err)
	}
}

func TestElicitationWithdrawnByTheAgent(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "ELICITWITHDRAW")
	q := h.next(adapter.Question)
	if c := h.next(adapter.QuestionCancelled); c.NativeID != q.NativeID {
		t.Fatalf("cancelled %s, asked %s", c.NativeID, q.NativeID)
	}
	if done := h.next(adapter.RunCompleted); !strings.Contains(done.Text, "-32800") {
		t.Fatalf("the withdrawn request was answered with %s", done.Text)
	}
}

func TestElicitationUnsupportedForms(t *testing.T) {
	// A URL elicitation cannot be shown to the controller: declined.
	h := mustLaunch(t, ocProfile, "oc", "ELICITBAD")
	if done := h.next(adapter.RunCompleted); done.Text != `{"action":"decline"}` {
		t.Fatalf("reply %s", done.Text)
	}
	// Without the profile feature the method is unknown.
	h2 := mustLaunch(t, Profile{}, "oc", "ELICIT")
	if done := h2.next(adapter.RunCompleted); !strings.Contains(done.Text, "-32601") {
		t.Fatalf("reply %s", done.Text)
	}
}

func TestDenialThatEndsTheTurnCompletesTheRun(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "OCDENY")
	ev := h.next(adapter.Permission)
	if err := ev.Respond(adapter.Reply{Allow: false, Message: "no"}); err != nil {
		t.Fatal(err)
	}
	done := h.next(adapter.RunCompleted, adapter.RunCancelled, adapter.RunFailed)
	if done.Kind != adapter.RunCompleted || !strings.HasPrefix(done.Text, "partial") ||
		!strings.Contains(done.Text, "opencode ended the turn because a permission request was denied") {
		t.Fatalf("run end %+v", done)
	}
	// An interrupt still reports cancellation.
	if err := h.w.Send(context.Background(), "OCDENY", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	h.next(adapter.Permission)
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if done := h.next(adapter.RunCompleted, adapter.RunCancelled); done.Kind != adapter.RunCancelled {
		t.Fatalf("after interrupt %+v", done)
	}
	// Without the profile feature a denial-cancelled turn is a cancellation.
	h2 := mustLaunch(t, Profile{}, "oc", "OCDENY")
	ev2 := h2.next(adapter.Permission)
	_ = ev2.Respond(adapter.Reply{Allow: false})
	if done := h2.next(adapter.RunCompleted, adapter.RunCancelled); done.Kind != adapter.RunCancelled {
		t.Fatalf("plain profile %+v", done)
	}
}

func TestRunWaitsForBackgroundChildren(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "CHILDREN")
	start := time.Now()
	done := h.next(adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled)
	if done.Kind != adapter.RunCompleted || !strings.HasPrefix(done.Text, "echo:"+backgroundJoinText) || time.Since(start) < 250*time.Millisecond {
		t.Fatalf("run end %+v after %v", done, time.Since(start))
	}
	prompts := h.sent("session/prompt")
	if len(prompts) != 2 || !strings.HasPrefix(promptText(prompts[1]), backgroundJoinText) {
		t.Fatalf("prompts %v", prompts)
	}
}

func TestInterruptWhileChildrenRun(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "CHILDREN")
	// Wait for the parent's turn to end (the run continues), then interrupt.
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.w.mu.Lock()
		awaiting := h.w.awaiting
		h.w.mu.Unlock()
		if awaiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the run did not wait for its children")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := h.w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if done := h.next(adapter.RunCompleted, adapter.RunCancelled); done.Kind != adapter.RunCancelled || !strings.Contains(done.Text, "background subagents") {
		t.Fatalf("run end %+v", done)
	}
	time.Sleep(500 * time.Millisecond) // the child finishing later starts nothing
	if n := len(h.sent("session/prompt")); n != 1 {
		t.Fatalf("%d prompts after the interrupt", n)
	}
}

func TestSteeringIntoTheRunningTurn(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "STEERHOLD")
	time.Sleep(200 * time.Millisecond)
	if err := h.w.Send(context.Background(), "also this", protocol.DeliverSteer); err != nil {
		t.Fatal(err)
	}
	// The result is the latest agent message only.
	if done := h.next(adapter.RunCompleted); done.Text != "steered:also this" {
		t.Fatalf("result %q", done.Text)
	}
	if len(h.sent("session/prompt")) != 1 {
		t.Fatal("the steered text started another turn")
	}
	// When the agent answers promptRequired the text starts a turn.
	if err := h.w.Send(context.Background(), "SILENT", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	h.next(adapter.RunCompleted)
}

func TestPerTurnUsageAddsUp(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "USAGE")
	u := h.next(adapter.UsageUpdated)
	h.next(adapter.RunCompleted)
	if err := h.w.Send(context.Background(), "USAGE", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	u = h.next(adapter.UsageUpdated)
	h.next(adapter.RunCompleted)
	if u.Usage == nil || u.Usage.Model != "fake/oc-model" {
		t.Fatalf("usage %+v", u.Usage)
	}
	tk := u.Usage.Total
	if tk.Input != 200 || tk.CacheRead != 40 || tk.Output != 20 || tk.Total != 260 {
		t.Fatalf("tokens %+v", tk)
	}
}

func TestProviderErrorNamesTheFailure(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "PROVERR")
	done := h.next(adapter.RunFailed, adapter.RunCompleted)
	if done.Kind != adapter.RunFailed || !strings.Contains(done.Text, "Internal error [provider.internal, HTTP 500] (code -32603)") {
		t.Fatalf("run end %+v", done)
	}
}

func launchResume(t *testing.T, prof Profile, mode, resume string) (*worker, error) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("ACP_FAKE_AGENT", "1")
	t.Setenv("ACP_FAKE_MODE", mode)
	t.Setenv("ACP_FAKE_LOG", filepath.Join(dir, "agent.log"))
	self, _ := os.Executable()
	prof.Args = []string{"-test.run=^$"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w, err := startWorker(ctx, self, prof, adapter.StartSpec{SessionID: "s1", Cwd: dir, Prompt: "after resume", ResumeSessionID: resume})
	if w != nil {
		t.Cleanup(func() {
			w.Kill(syscall.SIGKILL)
			for range w.Events() {
			}
		})
	}
	return w, err
}

func TestResumeNativeSession(t *testing.T) {
	w, err := launchResume(t, ocProfile, "oc", "ses_0123456789abABCDEFGHIJklmn")
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, w: w}
	if ready := h.next(adapter.Ready); ready.NativeSessionID != "ses_0123456789abABCDEFGHIJklmn" {
		t.Fatalf("ready %+v", ready)
	}
	h.next(adapter.RunCompleted)
	if w.model != "fake/resumed" {
		t.Fatalf("model %q", w.model)
	}
	if _, err := launchResume(t, ocProfile, "oc", "ses_0123456789abUNKNOWNxxxxxxx"); err == nil || !strings.Contains(err.Error(), "session/resume") {
		t.Fatalf("unknown session: %v", err)
	}
	if _, err := launchResume(t, Profile{Name: "x"}, "oc", "ses_0123456789abABCDEFGHIJklmn"); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("profile without resume: %v", err)
	}
	if _, err := launchResume(t, ocProfile, "", "fake-session"); err == nil || !strings.Contains(err.Error(), "does not offer session/resume") {
		t.Fatalf("agent without resume: %v", err)
	}
}

func TestUsageTotalWithoutAReportedTotal(t *testing.T) {
	// Cumulative agents (Hermes) count cached reads inside the input.
	h := mustLaunch(t, Profile{UsageCumulative: true}, "", "NOTOTAL")
	if u := h.next(adapter.UsageUpdated).Usage.Total; u.Total != 110 || u.Input != 80 {
		t.Fatalf("cumulative %+v", u)
	}
	h2 := mustLaunch(t, ocProfile, "oc", "NOTOTAL")
	if u := h2.next(adapter.UsageUpdated).Usage.Total; u.Total != 130 || u.Input != 100 {
		t.Fatalf("input without cache %+v", u)
	}
}

func TestSubagentRequestOutlivesTheParentsTurn(t *testing.T) {
	h := mustLaunch(t, ocProfile, "oc", "CHILDPERM")
	ev := h.next(adapter.Permission)
	time.Sleep(300 * time.Millisecond) // the parent's turn has ended meanwhile
	h.w.mu.Lock()
	awaiting := h.w.awaiting
	h.w.mu.Unlock()
	if !awaiting {
		t.Fatal("the run did not wait for the subagent")
	}
	if err := ev.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatalf("the subagent's request was closed with the parent's turn: %v", err)
	}
	done := h.next(adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled, adapter.PermissionCancelled)
	// (The fake sends no messageId, so the subagent's text and the joined
	// turn's reply are one message here.)
	if done.Kind != adapter.RunCompleted || !strings.Contains(done.Text, `"optionId":"once"`) || !strings.Contains(done.Text, "echo:"+backgroundJoinText) {
		t.Fatalf("run end %+v", done)
	}
}
