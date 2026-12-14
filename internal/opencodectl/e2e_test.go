package opencodectl

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestE2EBridgeOnOpenCode runs the bridge against a real `opencode serve`
// (OpenCode 2.x) with an isolated home, configuration and database and a
// local scripted model. Opt in with AGENTMGR_OPENCODE_E2E=/path/to/opencode.
// The interactive TUI is not involved: the test drives the server through the
// same API calls the TUI makes (create a session, prompt, interrupt).
func TestE2EBridgeOnOpenCode(t *testing.T) {
	bin := os.Getenv("AGENTMGR_OPENCODE_E2E")
	if bin == "" {
		t.Skip("set AGENTMGR_OPENCODE_E2E to an OpenCode 2.x binary")
	}
	home := t.TempDir()
	work := filepath.Join(home, "work")
	_ = os.MkdirAll(work, 0o700)

	// The scripted model: replies "ack: <last user text>", after 4 s when it
	// contains SLOW. Every request is recorded with its start and end time.
	type call struct {
		text       string
		start, end time.Time
	}
	var mu sync.Mutex
	var calls []call
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Role    string `json:"role"`
				Content any    `json:"content"`
			} `json:"messages"`
			Tools []any `json:"tools"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		last := ""
		for _, m := range body.Messages {
			if m.Role != "user" {
				continue
			}
			switch c := m.Content.(type) {
			case string:
				last = c
			case []any:
				last = ""
				for _, p := range c {
					if pm, ok := p.(map[string]any); ok {
						last += fmt.Sprint(pm["text"])
					}
				}
			}
		}
		idx := -1
		if len(body.Tools) > 0 { // not the title request
			mu.Lock()
			calls = append(calls, call{text: last, start: time.Now()})
			idx = len(calls) - 1
			mu.Unlock()
		}
		if len(body.Tools) > 0 && strings.Contains(last, "SLOW") {
			select {
			case <-time.After(4 * time.Second):
			case <-r.Context().Done():
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		send := func(v any) {
			b, _ := json.Marshal(v)
			fmt.Fprintf(w, "data: %s\n\n", b)
			w.(http.Flusher).Flush()
		}
		send(map[string]any{"choices": []any{map[string]any{"delta": map[string]any{"role": "assistant", "content": "ack"}, "finish_reason": nil}}})
		send(map[string]any{"choices": []any{map[string]any{"delta": map[string]any{}, "finish_reason": "stop"}}})
		send(map[string]any{"choices": []any{}, "usage": map[string]any{"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6}})
		fmt.Fprint(w, "data: [DONE]\n\n")
		if idx >= 0 {
			mu.Lock()
			calls[idx].end = time.Now()
			mu.Unlock()
		}
	}))
	defer llm.Close()
	find := func(sub string) (call, bool) {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range calls {
			if strings.Contains(c.text, sub) {
				return c, true
			}
		}
		return call{}, false
	}
	waitCall := func(sub string) call {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			if c, ok := find(sub); ok {
				return c
			}
			if time.Now().After(deadline) {
				t.Fatalf("the model never saw %q", sub)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	cfgDir := filepath.Join(home, "config")
	_ = os.MkdirAll(cfgDir, 0o700)
	model := map[string]any{"name": "Fake", "capabilities": map[string]any{"tools": true, "input": []string{"text"}, "output": []string{"text"}},
		"cost": map[string]any{"input": 0, "output": 0}, "limit": map[string]any{"context": 128000, "output": 8000}}
	cfg, _ := json.Marshal(map[string]any{"update": "disable", "model": "fake/fake-model",
		"providers": map[string]any{"fake": map[string]any{"name": "Fake", "package": "aisdk:@ai-sdk/openai-compatible",
			"settings": map[string]any{"apiKey": "dummy", "baseURL": llm.URL + "/v1"}, "models": map[string]any{"fake-model": model}}}})
	_ = os.WriteFile(filepath.Join(cfgDir, "opencode.json"), cfg, 0o600)
	_ = os.WriteFile(filepath.Join(home, "models.json"), []byte("{}"), 0o600)
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "OPENCODE_CONFIG_DIR=" + cfgDir,
		"OPENCODE_DB=" + filepath.Join(home, "opencode.db"), "OPENCODE_DISABLE_AUTOUPDATE=true",
		"OPENCODE_DISABLE_MODELS_FETCH=true", "OPENCODE_MODELS_PATH=" + filepath.Join(home, "models.json"),
		"OPENCODE_DISABLE_FILEWATCHER=true", "XDG_CACHE_HOME=" + filepath.Join(home, "cache"),
		"XDG_CONFIG_HOME=" + filepath.Join(home, "xdg-config"), "XDG_DATA_HOME=" + filepath.Join(home, "data"),
		"XDG_STATE_HOME=" + filepath.Join(home, "state"), "OPENCODE_PASSWORD=e2e-secret"}

	srv := exec.Command(bin, "serve", "--hostname", "127.0.0.1", "--port", "0")
	srv.Dir, srv.Env = work, env
	srv.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	out, _ := srv.StdoutPipe()
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		_ = syscall.Kill(-srv.Process.Pid, syscall.SIGTERM)
		_ = srv.Wait()
	}
	defer stop()
	urlc := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if _, u, ok := strings.Cut(sc.Text(), "server listening on "); ok {
				urlc <- strings.TrimSpace(u)
			}
		}
	}()
	var url string
	select {
	case url = <-urlc:
	case <-time.After(60 * time.Second):
		t.Fatal("opencode serve did not start")
	}

	m, client := newFakeManager(t)
	b := &Bridge{URL: url, Password: "e2e-secret", Manager: client, OutageAfter: time.Hour,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Run(ctx) }()
	api := func(method, path string, body any) map[string]any {
		t.Helper()
		var out map[string]any
		if err := b.call(ctx, method, path, body, &out); err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return out
	}
	userPrompt := func(sid, text string) {
		api(http.MethodPost, "/api/session/"+sid+"/prompt", map[string]any{"text": text, "delivery": "queue"})
	}

	// 1. The bridge waits for the user's session and follows its creation.
	m.events <- question(1, "Q-ONE")
	time.Sleep(time.Second)
	if _, ok := find("Q-ONE"); ok {
		t.Fatal("delivered before any session existed")
	}
	s1 := api(http.MethodPost, "/api/session", map[string]any{"location": map[string]any{"directory": work}})["id"].(string)
	waitCall("Q-ONE")
	eventually(t, "ack 1", func() bool { return m.lastAck() == 1 })

	// 2. Busy: an event arriving during the user's turn waits for its end.
	userPrompt(s1, "SLOW user turn")
	waitCall("SLOW user turn")
	time.Sleep(500 * time.Millisecond)
	m.events <- question(2, "Q-TWO")
	got := waitCall("Q-TWO")
	slow := waitCall("SLOW user turn")
	if slow.end.IsZero() || got.start.Before(slow.end) {
		t.Fatalf("the event reached the model at %v, before the busy turn ended at %v", got.start, slow.end)
	}

	// 3. Another session the user moves to receives the next events; the
	// first one gets nothing more.
	s2 := api(http.MethodPost, "/api/session", map[string]any{"location": map[string]any{"directory": work}})["id"].(string)
	eventually(t, "target s2", func() bool { return b.Target() == s2 })
	userPrompt(s1, "back in s1")
	eventually(t, "target s1", func() bool { return b.Target() == s1 })
	m.events <- question(3, "Q-THREE")
	waitCall("Q-THREE")
	var msgs []map[string]any
	if err := b.call(ctx, http.MethodGet, "/api/session/"+s2+"/message", nil, &msgs); err != nil || len(msgs) != 0 {
		t.Fatalf("session 2 has %d messages (%v)", len(msgs), err)
	}

	// 4. A message queued behind a turn the user interrupts is delivered.
	userPrompt(s1, "SLOW again")
	waitCall("SLOW again")
	m.events <- question(4, "Q-FOUR")
	time.Sleep(700 * time.Millisecond)
	if err := b.call(ctx, http.MethodPost, "/api/session/"+s1+"/interrupt", nil, nil); err != nil {
		t.Fatal(err)
	}
	waitCall("Q-FOUR")
	eventually(t, "ack 4", func() bool { return m.lastAck() == 4 })

	// Delivered once each, no duplicates.
	mu.Lock()
	for _, q := range []string{"Q-ONE", "Q-TWO", "Q-THREE", "Q-FOUR"} {
		n := 0
		for _, c := range calls {
			if strings.Contains(c.text, q) && strings.HasPrefix(c.text, "[agentmgr") {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%s reached the model %d times", q, n)
		}
	}
	mu.Unlock()

	cancel()
	stop()
	// No background service was started and nothing is left running.
	if matches, _ := filepath.Glob(filepath.Join(home, "*", "opencode", "service.json")); len(matches) > 0 {
		t.Fatalf("a background service registered itself: %v", matches)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(processesWithHome(home)) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("processes left: %v", processesWithHome(home))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// processesWithHome lists live processes whose environment has HOME=home.
func processesWithHome(home string) []string {
	var out []string
	ents, _ := os.ReadDir("/proc")
	for _, d := range ents {
		if d.Name()[0] < '0' || d.Name()[0] > '9' || d.Name() == fmt.Sprint(os.Getpid()) {
			continue
		}
		env, err := os.ReadFile(filepath.Join("/proc", d.Name(), "environ"))
		if err != nil {
			continue
		}
		for _, kv := range strings.Split(string(env), "\x00") {
			if kv == "HOME="+home {
				cmd, _ := os.ReadFile(filepath.Join("/proc", d.Name(), "cmdline"))
				out = append(out, d.Name()+" "+strings.ReplaceAll(string(cmd), "\x00", " "))
			}
		}
	}
	return out
}
