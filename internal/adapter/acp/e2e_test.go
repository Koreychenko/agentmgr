package acp_test

// End-to-end tests against the real Cline and Hermes CLIs. They are opt-in:
//
//	AGENTMGR_ACP_E2E_CLINE=/path/to/cline AGENTMGR_ACP_E2E_HERMES=/path/to/hermes \
//	  go test ./internal/adapter/acp -run E2E -v
//
// No credentials are used: each CLI runs with a temporary HOME and talks to a
// scripted OpenAI-compatible server on loopback with a dummy key. Hermes needs
// the hermes-agent[acp,mcp] extras; node must be on PATH for Cline.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/cline"
	"github.com/koreychenko/agentmgr/internal/adapter/hermes"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

type step struct {
	tools []string // candidate tool-name substrings
	args  map[string]any
	text  string
	sleep time.Duration
	fail  bool
}

var scenarios = map[string][]step{
	"perm": {
		{tools: []string{"terminal", "run_commands"}, args: map[string]any{"command": "rm -rf ./victim-dir", "commands": []string{"rm -rf ./victim-dir"}}},
		{text: "Done with the permission scenario."},
	},
	"edit": {
		{tools: []string{"write_file", "apply_patch"}, args: map[string]any{"path": "note.txt", "content": "hello\n",
			"input": "*** Begin Patch\n*** Add File: note.txt\n+hello\n*** End Patch"}},
		{text: "Done with the edit scenario."},
	},
	"ask": {
		{tools: []string{"ask_controller"}, args: map[string]any{"question": "Which colour?", "options": []string{"red", "blue"}}},
		{text: "Controller answered."},
	},
	"complete": {
		{tools: []string{"report_task_complete"}, args: map[string]any{"summary": "all done"}},
		{text: "Reported completion."},
	},
	"slow": {{sleep: 30 * time.Second, text: "Slow reply."}},
	"fail": {{fail: true}},
}

// fakeLLM is a scripted OpenAI chat-completions server. The latest user
// message containing SCENARIO:<name> selects a script; each assistant message
// after it advances one step.
type fakeLLM struct {
	mu   sync.Mutex
	reqs []map[string]any
}

func textOf(c any) string {
	switch v := c.(type) {
	case string:
		return v
	case []any:
		var b strings.Builder
		for _, p := range v {
			if m, ok := p.(map[string]any); ok {
				s, _ := m["text"].(string)
				b.WriteString(s)
			}
		}
		return b.String()
	}
	return ""
}

func (f *fakeLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": []any{map[string]any{"id": "fake-model", "object": "model", "context_length": 128000}}})
		return
	}
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	f.reqs = append(f.reqs, body)
	f.mu.Unlock()
	msgs, _ := body["messages"].([]any)
	var tools []string
	if ts, ok := body["tools"].([]any); ok {
		for _, t := range ts {
			fn, _ := t.(map[string]any)["function"].(map[string]any)
			name, _ := fn["name"].(string)
			tools = append(tools, name)
		}
	}
	name, idx := "", -1
	for i := len(msgs) - 1; i >= 0 && name == ""; i-- {
		m, _ := msgs[i].(map[string]any)
		if m["role"] != "user" {
			continue
		}
		if t := textOf(m["content"]); strings.Contains(t, "SCENARIO:") {
			// The last one: Hermes prepends a prompt interrupted just before.
			name, idx = strings.Fields(t[strings.LastIndex(t, "SCENARIO:")+len("SCENARIO:"):] + " ")[0], i
			name = strings.Trim(name, ".,;:\"'`<>")
		}
	}
	st := step{text: "No scenario."}
	if steps, ok := scenarios[name]; ok {
		done := 0
		for _, m := range msgs[idx+1:] {
			if m.(map[string]any)["role"] == "assistant" {
				done++
			}
		}
		st = steps[min(done, len(steps)-1)]
	}
	if st.fail {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":{"message":"fake upstream failure","type":"server_error"}}`)
		return
	}
	if st.sleep > 0 {
		select {
		case <-time.After(st.sleep):
		case <-r.Context().Done():
			return
		}
	}
	msg := map[string]any{"role": "assistant", "content": st.text}
	finish := "stop"
	if len(st.tools) > 0 {
		var match string
		for _, c := range st.tools {
			for _, t := range tools {
				if match == "" && strings.Contains(t, c) {
					match = t
				}
			}
		}
		if match == "" {
			msg["content"] = fmt.Sprintf("Tool %v not offered. Tools: %s", st.tools, strings.Join(tools, ", "))
		} else {
			args, _ := json.Marshal(st.args)
			msg = map[string]any{"role": "assistant", "content": nil, "tool_calls": []any{map[string]any{
				"index": 0, "id": fmt.Sprintf("call_%d", time.Now().UnixNano()), "type": "function",
				"function": map[string]any{"name": match, "arguments": string(args)}}}}
			finish = "tool_calls"
		}
	}
	usage := map[string]any{"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110}
	if stream, _ := body["stream"].(bool); !stream {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "c1", "object": "chat.completion", "model": "fake-model",
			"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}}, "usage": usage})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	send := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		w.(http.Flusher).Flush()
	}
	chunk := func(delta map[string]any, fin any) {
		send(map[string]any{"id": "c1", "object": "chat.completion.chunk", "model": "fake-model",
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": fin}}})
	}
	chunk(map[string]any{"role": "assistant"}, nil)
	if tc, ok := msg["tool_calls"]; ok {
		chunk(map[string]any{"tool_calls": tc}, nil)
	} else {
		chunk(map[string]any{"content": msg["content"]}, nil)
	}
	chunk(map[string]any{}, finish)
	send(map[string]any{"id": "c1", "object": "chat.completion.chunk", "model": "fake-model", "choices": []any{}, "usage": usage})
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

// sawToolResult reports whether a request carried a tool message containing s.
func (f *fakeLLM) sawToolResult(s string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.reqs {
		msgs, _ := b["messages"].([]any)
		for _, m := range msgs {
			mm := m.(map[string]any)
			if mm["role"] == "tool" && strings.Contains(textOf(mm["content"]), s) {
				return true
			}
		}
	}
	return false
}

// fakeSupervisor serves worker-tools requests on a unix socket.
type fakeSupervisor struct {
	socket string
	mu     sync.Mutex
	got    []link.WorkerRequest
}

func startSupervisor(t *testing.T) *fakeSupervisor {
	dir, err := os.MkdirTemp("", "am-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s := &fakeSupervisor{socket: filepath.Join(dir, "sup.sock")}
	l, err := net.Listen("unix", s.socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			conn := link.NewConn(c, c, c)
			go func() {
				_ = conn.Serve(context.Background(), func(_ context.Context, op string, body json.RawMessage) (any, error) {
					var r link.WorkerRequest
					_ = json.Unmarshal(body, &r)
					s.mu.Lock()
					s.got = append(s.got, r)
					s.mu.Unlock()
					if r.Kind == "question" {
						return link.WorkerReply{Text: "blue"}, nil
					}
					return link.WorkerReply{Text: "recorded"}, nil
				})
			}()
		}
	}()
	return s
}

func (s *fakeSupervisor) requests() []link.WorkerRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]link.WorkerRequest(nil), s.got...)
}

type e2e struct {
	t    *testing.T
	home string
	work string
	llm  *fakeLLM
	url  string
	sup  *fakeSupervisor
	self string
}

func setup(t *testing.T) *e2e {
	home, err := os.MkdirTemp("", "am-e2e-home-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	work := filepath.Join(home, "work")
	if err := os.MkdirAll(filepath.Join(work, "victim-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	llm := &fakeLLM{}
	srv := httptest.NewServer(llm)
	t.Cleanup(srv.Close)
	self := filepath.Join(home, "agentmgr")
	if out, err := exec.Command("go", "build", "-o", self, "github.com/koreychenko/agentmgr/cmd/agentmgr").CombinedOutput(); err != nil {
		t.Fatalf("build agentmgr: %v\n%s", err, out)
	}
	t.Setenv("HOME", home)
	for _, k := range []string{"OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY", "NOUS_API_KEY", "GOOGLE_API_KEY",
		"CLINE_API_KEY", "CLINE_PROVIDER", "CLINE_MODEL", "CLINE_DIR", "CLINE_DATA_DIR", "HERMES_HOME", "HERMES_YOLO_MODE"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	return &e2e{t: t, home: home, work: work, llm: llm, url: srv.URL + "/v1", sup: startSupervisor(t), self: self}
}

func (e *e2e) start(st adapter.Starter, prompt string) (adapter.Worker, <-chan adapter.Event) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	w, err := st(ctx, adapter.StartSpec{SessionID: "e2e", Cwd: e.work, Prompt: prompt, SupervisorSocket: e.sup.socket, SelfBinary: e.self})
	if err != nil {
		e.t.Fatalf("start: %v", err)
	}
	e.t.Cleanup(func() {
		_ = w.Close()
		select {
		case <-drain(w.Events()):
		case <-time.After(15 * time.Second):
			w.Kill(syscall.SIGKILL)
		}
	})
	return w, w.Events()
}

func drain(ch <-chan adapter.Event) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	return done
}

func next(t *testing.T, ch <-chan adapter.Event, kinds ...adapter.Kind) adapter.Event {
	t.Helper()
	timeout := time.After(3 * time.Minute)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events closed waiting for %v", kinds)
			}
			if os.Getenv("AGENTMGR_ACP_E2E_DEBUG") != "" && ev.Kind != adapter.Progress {
				t.Logf("event %v %q %q %v", ev.Kind, ev.Action, ev.Text, ev.Options)
			}
			for _, k := range kinds {
				if ev.Kind == k {
					return ev
				}
			}
		case <-timeout:
			t.Fatalf("timeout waiting for %v", kinds)
		}
	}
}

var runEnd = []adapter.Kind{adapter.RunCompleted, adapter.RunFailed, adapter.RunCancelled}

func TestE2EHermes(t *testing.T) {
	bin := os.Getenv("AGENTMGR_ACP_E2E_HERMES")
	if bin == "" {
		t.Skip("set AGENTMGR_ACP_E2E_HERMES to a hermes binary")
	}
	e := setup(t)
	if err := os.MkdirAll(filepath.Join(e.home, ".hermes"), 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := fmt.Sprintf("model:\n  provider: custom\n  base_url: %s\n  default: fake-model\n", e.url)
	if err := os.WriteFile(filepath.Join(e.home, ".hermes", "config.yaml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENAI_API_KEY", "dummy-key")
	t.Setenv("HERMES_YOLO_MODE", "1") // must be dropped by the adapter

	w, ev := e.start(hermes.Starter(bin), "SCENARIO:perm")
	if c := w.Capabilities(); c["questions"] != protocol.CapSupported || c["usage"] != protocol.CapSupported {
		t.Fatalf("capabilities = %v", c)
	}
	p := next(t, ev, adapter.Permission)
	if !strings.Contains(p.Action, "rm -rf ./victim-dir") {
		t.Fatalf("permission action = %q", p.Action)
	}
	if err := p.Respond(adapter.Reply{Allow: false}); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !strings.Contains(r.Text, "Done with the permission scenario") {
		t.Fatalf("perm run = %v %q", r.Kind, r.Text)
	}
	if _, err := os.Stat(filepath.Join(e.work, "victim-dir")); err != nil {
		t.Fatalf("denied command ran: %v", err)
	}

	// Continuation with an allowed edit.
	if err := w.Send(context.Background(), "SCENARIO:edit", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	p = next(t, ev, adapter.Permission)
	if err := p.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatal(err)
	}
	next(t, ev, adapter.RunCompleted)
	if b, err := os.ReadFile(filepath.Join(e.work, "note.txt")); err != nil || string(b) != "hello\n" {
		t.Fatalf("allowed edit: %q %v", b, err)
	}

	// Question and completion through worker-tools.
	if err := w.Send(context.Background(), "SCENARIO:ask", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !e.llm.sawToolResult("blue") {
		t.Fatalf("ask run = %v %q; answer reached model: %v", r.Kind, r.Text, e.llm.sawToolResult("blue"))
	}
	if err := w.Send(context.Background(), "SCENARIO:complete", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	next(t, ev, adapter.RunCompleted)
	var kinds []string
	for _, r := range e.sup.requests() {
		kinds = append(kinds, r.Kind+":"+r.Text)
	}
	if strings.Join(kinds, ",") != "question:Which colour?,task_complete:all done" {
		t.Fatalf("worker-tools requests = %v", kinds)
	}

	// Usage is cumulative and reported.
	if err := w.Send(context.Background(), "SCENARIO:slow", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if err := w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	var usage *protocol.Usage
	for {
		x := next(t, ev, append(runEnd, adapter.UsageUpdated)...)
		if x.Kind == adapter.UsageUpdated {
			usage = x.Usage
			continue
		}
		if x.Kind != adapter.RunCancelled {
			t.Fatalf("interrupted run = %v %q", x.Kind, x.Text)
		}
		break
	}
	if usage == nil || usage.Total.Total == 0 || usage.Model == "" {
		t.Fatalf("usage = %+v", usage)
	}
	t.Logf("usage: %+v", usage.Total)

	if err := w.Send(context.Background(), "SCENARIO:fail", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	r := next(t, ev, runEnd...)
	t.Logf("provider failure: %v %q", r.Kind, r.Text)
	if r.Kind != adapter.RunFailed || !strings.Contains(r.Text, "HTTP 500") {
		t.Errorf("provider failure reported as %v %q", r.Kind, r.Text)
	}
	if os.Getenv("AGENTMGR_ACP_E2E_DEBUG") != "" {
		e.llm.mu.Lock()
		for _, b := range e.llm.reqs[max(len(e.llm.reqs)-4, 0):] {
			msgs, _ := b["messages"].([]any)
			var roles []string
			for _, m := range msgs[max(len(msgs)-4, 0):] {
				mm := m.(map[string]any)
				roles = append(roles, fmt.Sprintf("%v:%.60q", mm["role"], textOf(mm["content"])))
			}
			t.Logf("llm request tail: %v", roles)
		}
		e.llm.mu.Unlock()
	}
}

func TestE2ECline(t *testing.T) {
	bin := os.Getenv("AGENTMGR_ACP_E2E_CLINE")
	if bin == "" {
		t.Skip("set AGENTMGR_ACP_E2E_CLINE to a cline binary")
	}
	e := setup(t)
	if out, err := exec.Command(bin, "auth", "-p", "openai", "-k", "dummy-key", "-b", e.url, "-m", "fake-model").CombinedOutput(); err != nil {
		t.Fatalf("cline auth: %v\n%s", err, out)
	}
	t.Cleanup(func() { stopClineHub(t, e.home, bin) })

	// Without credentials in the environment ACP refuses the session.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	_, err := cline.Starter(bin)(ctx, adapter.StartSpec{SessionID: "e2e", Cwd: e.work, Prompt: "x"})
	cancel()
	if err == nil || !strings.Contains(err.Error(), "cline auth") {
		t.Fatalf("unauthenticated start err = %v", err)
	}
	t.Setenv("CLINE_PROVIDER", "openai-compatible")
	t.Setenv("CLINE_API_KEY", "dummy-key")

	w, ev := e.start(cline.Starter(bin), "SCENARIO:perm")
	if c := w.Capabilities(); c["questions"] != protocol.CapUnsupported || c["task_completion"] != protocol.CapUnsupported {
		t.Fatalf("capabilities = %v", c)
	}
	p := next(t, ev, adapter.Permission)
	if !strings.Contains(p.Action, "rm -rf ./victim-dir") {
		t.Fatalf("permission action = %q", p.Action)
	}
	if err := p.Respond(adapter.Reply{Allow: false}); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCompleted || !strings.Contains(r.Text, "Done with the permission scenario") {
		t.Fatalf("perm run = %v %q", r.Kind, r.Text)
	}
	if _, err := os.Stat(filepath.Join(e.work, "victim-dir")); err != nil {
		t.Fatalf("denied command ran: %v", err)
	}

	if err := w.Send(context.Background(), "SCENARIO:edit", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	p = next(t, ev, adapter.Permission)
	if err := p.Respond(adapter.Reply{Allow: true}); err != nil {
		t.Fatal(err)
	}
	next(t, ev, adapter.RunCompleted)
	if b, err := os.ReadFile(filepath.Join(e.work, "note.txt")); err != nil || strings.TrimSpace(string(b)) != "hello" {
		t.Fatalf("allowed edit: %q %v", b, err)
	}

	if err := w.Send(context.Background(), "SCENARIO:slow", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if err := w.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r := next(t, ev, runEnd...); r.Kind != adapter.RunCancelled {
		t.Fatalf("interrupted run = %v %q", r.Kind, r.Text)
	}

	if err := w.Send(context.Background(), "SCENARIO:fail", protocol.DeliverQueue); err != nil {
		t.Fatal(err)
	}
	r := next(t, ev, runEnd...)
	t.Logf("provider failure: %v %q", r.Kind, r.Text)
	if r.Kind != adapter.RunFailed {
		t.Fatalf("provider failure reported as %v", r.Kind)
	}
}

// stopClineHub stops the background hub daemon Cline started for this test's
// temporary profile, after checking that the PID really belongs to it.
func stopClineHub(t *testing.T, home, bin string) {
	b, err := os.ReadFile(filepath.Join(home, ".cline", "data", "locks", "hub", "production.json"))
	if err != nil {
		t.Logf("no Cline hub lock: %v", err)
		return
	}
	var lock struct {
		PID int `json:"pid"`
	}
	if json.Unmarshal(b, &lock) != nil || lock.PID <= 1 {
		t.Log("Cline hub lock has no usable pid")
		return
	}
	pid := strconv.Itoa(lock.PID)
	cmdline, err1 := os.ReadFile("/proc/" + pid + "/cmdline")
	environ, err2 := os.ReadFile("/proc/" + pid + "/environ")
	if err1 != nil || err2 != nil {
		t.Logf("Cline hub pid %d is not running", lock.PID)
		return
	}
	dir := filepath.Dir(filepath.Dir(filepath.Dir(bin))) // .../node_modules/.bin/cline -> package root
	if !strings.Contains(string(cmdline), dir) {
		t.Logf("pid %d is not the test's cline; left alone", lock.PID)
		return
	}
	for _, kv := range strings.Split(string(environ), "\x00") {
		if kv == "HOME="+home {
			_ = syscall.Kill(lock.PID, syscall.SIGTERM)
			t.Logf("stopped the test's Cline hub daemon (pid %d)", lock.PID)
			return
		}
	}
	t.Logf("pid %d does not run with the test's HOME; left alone", lock.PID)
}
