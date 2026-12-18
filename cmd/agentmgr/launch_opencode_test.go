//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/opencodectl"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestOpenCodeTUIArgs(t *testing.T) {
	dir := t.TempDir()
	cwd, _ := os.Getwd()
	for _, tc := range []struct {
		in      []string
		out     []string
		dir     string
		wantErr string
	}{
		{in: nil, out: nil, dir: cwd},
		{in: []string{"-c", "--prompt", "fix it", dir}, out: []string{"-c", "--prompt", "fix it", dir}, dir: dir},
		{in: []string{"--session=ses_x", "--auto"}, out: []string{"--session=ses_x", "--auto"}, dir: cwd},
		{in: []string{"mini", "-m", "a/b", "-s", "ses_y"}, out: []string{"mini", "-m", "a/b", "-s", "ses_y"}, dir: cwd},
		{in: []string{"-p", "run"}, out: []string{"-p", "run"}, dir: cwd}, // a flag value is not a subcommand
		{in: []string{"--server", "http://x"}, wantErr: "private OpenCode server"},
		{in: []string{"--standalone"}, wantErr: "private OpenCode server"},
		{in: []string{"run", "hello"}, wantErr: "unexpected"},
		{in: []string{"serve"}, wantErr: "run `opencode serve` directly"},
		{in: []string{"no-such-dir"}, wantErr: "not a directory"},
		{in: []string{"mini", dir}, wantErr: "unexpected"},
		{in: []string{"-s"}, wantErr: "needs a value"},
	} {
		out, d, err := openCodeTUIArgs(tc.in)
		if tc.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%v: err %v, want %q", tc.in, err, tc.wantErr)
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(out, tc.out) || d != tc.dir {
			t.Errorf("%v: got %v %q %v, want %v %q", tc.in, out, d, err, tc.out, tc.dir)
		}
	}
}

func TestResolveOpenCodeSession(t *testing.T) {
	latest := "ses_latest"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data []any
		if latest != "" {
			data = append(data, map[string]any{"id": latest})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	run := func(args ...string) ([]string, string) {
		b := &opencodectl.Bridge{URL: srv.URL}
		out, err := resolveOpenCodeSession(context.Background(), b, "/work", args)
		if err != nil {
			t.Fatal(err)
		}
		return out, b.Session
	}
	if out, s := run("-c", "-p", "-c"); !reflect.DeepEqual(out, []string{"--server", srv.URL, "-p", "-c", "--session", "ses_latest"}) || s != "ses_latest" {
		t.Errorf("continue: %v %q", out, s)
	}
	if out, s := run("mini", "--continue", "--fork"); !reflect.DeepEqual(out, []string{"mini", "--server", srv.URL, "--fork", "--session", "ses_latest"}) || s != "ses_latest" {
		t.Errorf("mini continue: %v %q", out, s)
	}
	if out, s := run("-s", "ses_given"); !reflect.DeepEqual(out, []string{"--server", srv.URL, "-s", "ses_given"}) || s != "ses_given" {
		t.Errorf("session: %v %q", out, s)
	}
	if _, s := run("--session=ses_eq"); s != "ses_eq" {
		t.Errorf("session=: %q", s)
	}
	latest = ""
	if out, s := run("-c"); !reflect.DeepEqual(out, []string{"--server", srv.URL}) || s != "" {
		t.Errorf("continue without sessions: %v %q", out, s)
	}
}

func TestOpenCodeConfigContent(t *testing.T) {
	conf := config.Default()
	conf.ManagerSocket, conf.DBPath = "/run/m.sock", "/data/agentmgr/manager.db"
	got, err := openCodeConfigContent("", "/bin/agentmgr", nativeMCPArgs(conf, protocol.AgentOpenCode), "/c/instr.md")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "AGENTMGR_CONTROLLER") {
		t.Fatal("a controller credential reached the OpenCode config")
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(got), &cfg); err != nil {
		t.Fatal(err)
	}
	srv := cfg["mcp"].(map[string]any)["servers"].(map[string]any)["agentmgr"].(map[string]any)
	want := []any{"/bin/agentmgr", "mcp", "-socket", "/run/m.sock", "-native", "opencode", "-state", "/data/agentmgr/controllers"}
	if srv["type"] != "local" || srv["codemode"] != false || !reflect.DeepEqual(srv["command"], want) {
		t.Fatalf("server %v", srv)
	}
	if !reflect.DeepEqual(cfg["instructions"], []any{"/c/instr.md"}) {
		t.Fatal(cfg["instructions"])
	}
	if !reflect.DeepEqual(cfg["permissions"], []any{map[string]any{"action": "agentmgr_*", "resource": "*", "effect": "allow"}}) {
		t.Fatal(cfg["permissions"])
	}

	// The user's own value is kept and extended.
	got, err = openCodeConfigContent(`{"model":"a/b","instructions":["mine.md"],"permissions":[{"action":"shell","resource":"*","effect":"ask"}],"mcp":{"servers":{"other":{"type":"remote","url":"https://x"}}}}`, "/a", []string{"mcp"}, "/i.md")
	if err != nil {
		t.Fatal(err)
	}
	cfg = nil
	_ = json.Unmarshal([]byte(got), &cfg)
	servers := cfg["mcp"].(map[string]any)["servers"].(map[string]any)
	if cfg["model"] != "a/b" || servers["other"] == nil || servers["agentmgr"] == nil ||
		!reflect.DeepEqual(cfg["instructions"], []any{"mine.md", "/i.md"}) || len(cfg["permissions"].([]any)) != 2 {
		t.Fatalf("merged %s", got)
	}
	for _, bad := range []string{`{"model":`, `{"instructions":"x"}`, `{"mcp":[]}`} {
		if _, err := openCodeConfigContent(bad, "/a", []string{"mcp"}, "/i"); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestOpenCodeServerURL(t *testing.T) {
	r, w := io.Pipe()
	go func() {
		_, _ = io.WriteString(w, "some banner\nserver listening on http://127.0.0.1:4242\nlater output\n")
		_ = w.Close()
	}()
	var log strings.Builder
	url, err := openCodeServerURL(r, &log, 5*time.Second)
	if err != nil || url != "http://127.0.0.1:4242" {
		t.Fatal(url, err)
	}
	r2, w2 := io.Pipe()
	go func() { _, _ = io.WriteString(w2, "error: config invalid\n"); _ = w2.Close() }()
	if _, err := openCodeServerURL(r2, io.Discard, 5*time.Second); err == nil {
		t.Fatal("no error for a server that exited")
	}
}

func TestWithoutEnv(t *testing.T) {
	got := withoutEnv([]string{"A=1", "OPENCODE_PASSWORD=x", "B=2=3", "OPENCODE_CONFIG_CONTENT={}"}, "OPENCODE_PASSWORD", "OPENCODE_CONFIG_CONTENT")
	if !reflect.DeepEqual(got, []string{"A=1", "B=2=3"}) {
		t.Fatal(got)
	}
}

func TestExitCodeOfASignalledChild(t *testing.T) {
	err := exec.Command("sh", "-c", "kill -TERM $$").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exitCode(exit) != 143 {
		t.Fatalf("%v -> %d", err, exitCode(exit))
	}
	err = exec.Command("sh", "-c", "exit 3").Run()
	if !errors.As(err, &exit) || exitCode(exit) != 3 {
		t.Fatal(err)
	}
}
