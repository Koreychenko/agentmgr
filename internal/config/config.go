// Package config holds agentmgr settings: paths, hosts and detection thresholds.
// The file is optional JSON at $XDG_CONFIG_HOME/agentmgr/config.json; any
// field left out keeps its default.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// Duration is a time.Duration encoded as a Go duration string in JSON.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// D returns the value as time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Host describes where a supervisor runs.
type Host struct {
	// Kind is "local" (embedded supervisor) or "ssh".
	Kind string `json:"kind"`
	// SSHTarget is passed to ssh (alias from ~/.ssh/config).
	SSHTarget string `json:"ssh_target,omitempty"`
	// RemoteBinary is the agentmgr path on the remote host.
	RemoteBinary string `json:"remote_binary,omitempty"`
	// Command overrides the transport argv entirely (used for testing).
	Command []string `json:"command,omitempty"`
}

// Timeouts are the bounded-detection thresholds.
type Timeouts struct {
	Startup         Duration `json:"startup"`
	ProbeInterval   Duration `json:"probe_interval"`
	ProbeDeadline   Duration `json:"probe_deadline"`
	Heartbeat       Duration `json:"heartbeat"`
	HostLoss        Duration `json:"host_loss"`
	PhaseNoProgress Duration `json:"phase_no_progress"`
	ToolDeadline    Duration `json:"tool_deadline"`
	ReconnectMax    Duration `json:"reconnect_max"`
	CloseGrace      Duration `json:"close_grace"`
}

// Config is the whole configuration.
type Config struct {
	ManagerSocket    string `json:"manager_socket"`
	SupervisorSocket string `json:"supervisor_socket"`
	DBPath           string `json:"db_path"`
	OMPBinary        string `json:"omp_binary"`
	ClaudeBinary     string `json:"claude_binary"`
	CodexBinary      string `json:"codex_binary"`
	// CodexArgs are extra `codex app-server` arguments, e.g. ["-c", "approvals_reviewer=\"user\""].
	CodexArgs    []string        `json:"codex_args,omitempty"`
	ResultInline int             `json:"result_inline"`
	Hosts        map[string]Host `json:"hosts"`
	Timeouts     Timeouts        `json:"timeouts"`
}

// Default returns the built-in configuration.
func Default() Config {
	home, _ := os.UserHomeDir()
	runtime := os.Getenv("XDG_RUNTIME_DIR")
	if runtime == "" {
		runtime = filepath.Join(os.TempDir(), fmt.Sprintf("agentmgr-%d", os.Getuid()))
	}
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		state = filepath.Join(home, ".local", "state")
	}
	return Config{
		ManagerSocket:    filepath.Join(runtime, "agentmgr", "manager.sock"),
		SupervisorSocket: filepath.Join(runtime, "agentmgr", "supervisor.sock"),
		DBPath:           filepath.Join(state, "agentmgr", "manager.db"),
		OMPBinary:        "omp",
		ClaudeBinary:     "claude",
		CodexBinary:      "codex",
		ResultInline:     16 << 10,
		Hosts: map[string]Host{
			"local":   {Kind: "local"},
			"rainbow": {Kind: "ssh", SSHTarget: "rainbow", RemoteBinary: ".local/bin/agentmgr"},
		},
		Timeouts: Timeouts{
			Startup:         Duration(60 * time.Second),
			ProbeInterval:   Duration(30 * time.Second),
			ProbeDeadline:   Duration(30 * time.Second),
			Heartbeat:       Duration(10 * time.Second),
			HostLoss:        Duration(45 * time.Second),
			PhaseNoProgress: Duration(10 * time.Minute),
			ToolDeadline:    Duration(30 * time.Minute),
			ReconnectMax:    Duration(30 * time.Second),
			CloseGrace:      Duration(10 * time.Second),
		},
	}
}

// DefaultPath is the config file location.
func DefaultPath() string {
	dir := os.Getenv("XDG_CONFIG_HOME")
	if dir == "" {
		home, _ := os.UserHomeDir()
		dir = filepath.Join(home, ".config")
	}
	return filepath.Join(dir, "agentmgr", "config.json")
}

// Load reads path over the defaults. A missing file yields Default().
func Load(path string) (Config, error) {
	cfg := Default()
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return cfg, nil
	}
	if err != nil {
		return cfg, fmt.Errorf("read config: %w", err)
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config %s: %w", path, err)
	}
	return cfg, cfg.Validate()
}

// Validate checks host definitions.
func (c Config) Validate() error {
	for name, h := range c.Hosts {
		switch h.Kind {
		case "local":
		case "ssh":
			if h.SSHTarget == "" && len(h.Command) == 0 {
				return fmt.Errorf("host %q: ssh_target is required", name)
			}
		default:
			return fmt.Errorf("host %q: unknown kind %q", name, h.Kind)
		}
	}
	return nil
}
