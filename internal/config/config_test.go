package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultHasOnlyLocal(t *testing.T) {
	cfg, err := Load(filepath.Join(t.TempDir(), "missing.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Hosts) != 1 || cfg.Hosts["local"].Kind != "local" {
		t.Fatalf("hosts = %+v", cfg.Hosts)
	}
}

func TestSSHHostDefaults(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.json")
	_ = os.WriteFile(p, []byte(`{"hosts":{"devbox":{"kind":"ssh"},"gpu":{"kind":"ssh","ssh_target":"me@10.0.0.5"}}}`), 0o600)
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if h := cfg.Hosts["devbox"]; h.SSHTarget != "devbox" || h.RemoteBinary != DefaultRemoteBinary {
		t.Fatalf("devbox = %+v", h)
	}
	if h := cfg.Hosts["gpu"]; h.SSHTarget != "me@10.0.0.5" {
		t.Fatalf("gpu = %+v", h)
	}
	if _, ok := cfg.Hosts["local"]; !ok {
		t.Fatal("local host lost")
	}
}

func TestClaudePermissionMode(t *testing.T) {
	c := Default()
	for _, mode := range []string{"auto", "manual", "bypassPermissions", "unknown"} {
		c.ClaudePermissionMode = mode
		if (c.Validate() == nil) != (mode == "auto" || mode == "manual") {
			t.Errorf("unexpected validation for %q", mode)
		}
	}
}

func TestValidateRejectsBadNames(t *testing.T) {
	for _, in := range []string{`{"hosts":{"Dev Box":{"kind":"ssh"}}}`, `{"hosts":{"other":{"kind":"local"}}}`} {
		p := filepath.Join(t.TempDir(), "c.json")
		_ = os.WriteFile(p, []byte(in), 0o600)
		if _, err := Load(p); err == nil {
			t.Fatalf("accepted %s", in)
		}
	}
}

func TestSetHostKeepsOtherSettings(t *testing.T) {
	p := filepath.Join(t.TempDir(), "agentmgr", "c.json")
	if err := SetHost(p, "a", &Host{Kind: "ssh", SSHTarget: "a.example"}); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(p)
	_ = os.WriteFile(p, []byte(strings.Replace(string(b), "{", `{"timeouts":{"host_loss":"9s"},`, 1)), 0o600)
	if err := SetHost(p, "b", &Host{Kind: "ssh"}); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Timeouts.HostLoss.D().String() != "9s" || cfg.Hosts["a"].SSHTarget != "a.example" || cfg.Hosts["b"].SSHTarget != "b" {
		t.Fatalf("cfg = %+v", cfg)
	}
	if err := SetHost(p, "a", nil); err != nil {
		t.Fatal(err)
	}
	if cfg, _ = Load(p); len(cfg.Hosts) != 2 {
		t.Fatalf("after remove: %+v", cfg.Hosts)
	}
	if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", st.Mode())
	}
	if err := SetHost(p, "local", nil); err == nil {
		t.Fatal("local must not be editable")
	}
}

func TestOpenCodeBinaryDefault(t *testing.T) {
	if b := Default().OpenCodeBinary; b != "opencode" {
		t.Fatal(b)
	}
}
