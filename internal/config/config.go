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
	"regexp"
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
	// SSHTarget is passed to ssh: user@host or an alias from ~/.ssh/config.
	// Defaults to the host's name.
	SSHTarget string `json:"ssh_target,omitempty"`
	// RemoteBinary is the agentmgr path on the remote host, relative to the
	// remote home directory unless absolute. Defaults to DefaultRemoteBinary.
	RemoteBinary string `json:"remote_binary,omitempty"`
	// RemoteConfig, if set, is the agentmgr config file on the remote host
	// (passed as -config to its supervisor attach and handoff launcher).
	RemoteConfig string `json:"remote_config,omitempty"`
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
	ManagerSocket        string `json:"manager_socket"`
	SupervisorSocket     string `json:"supervisor_socket"`
	DBPath               string `json:"db_path"`
	OMPBinary            string `json:"omp_binary"`
	ClaudeBinary         string `json:"claude_binary"`
	ClaudePermissionMode string `json:"claude_permission_mode,omitempty"`
	ClineBinary          string `json:"cline_binary"`
	HermesBinary         string `json:"hermes_binary"`
	OpenCodeBinary       string `json:"opencode_binary"`
	CodexBinary          string `json:"codex_binary"`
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
		ClineBinary:      "cline",
		HermesBinary:     "hermes",
		OpenCodeBinary:   "opencode",
		ResultInline:     16 << 10,
		Hosts: map[string]Host{
			"local": {Kind: "local"},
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
	cfg.normalize()
	return cfg, cfg.Validate()
}

// DefaultRemoteBinary is where agentmgr is installed on remote hosts.
const DefaultRemoteBinary = ".local/bin/agentmgr"

func (c *Config) normalize() {
	for name, h := range c.Hosts {
		if h.Kind == "ssh" {
			if h.SSHTarget == "" {
				h.SSHTarget = name
			}
			if h.RemoteBinary == "" {
				h.RemoteBinary = DefaultRemoteBinary
			}
		}
		c.Hosts[name] = h
	}
}

var hostName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// ValidHostName reports whether name can name a host: lowercase letters,
// digits, dots, dashes and underscores.
func ValidHostName(name string) bool { return hostName.MatchString(name) }

// Validate checks worker settings and host definitions.
func (c Config) Validate() error {
	switch c.ClaudePermissionMode {
	case "", "manual", "auto", "acceptEdits", "plan", "dontAsk":
	default:
		return fmt.Errorf("unsupported claude_permission_mode %q", c.ClaudePermissionMode)
	}
	for name, h := range c.Hosts {
		if !ValidHostName(name) {
			return fmt.Errorf("host %q: names use lowercase letters, digits, '.', '-' and '_'", name)
		}
		switch h.Kind {
		case "local":
			if name != "local" {
				return fmt.Errorf("host %q: only the host named local can be of kind local", name)
			}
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

// SetHost adds or replaces host name in the config file at path (creating
// it), keeping every other setting in the file as written. h == nil removes
// the host.
func SetHost(path, name string, h *Host) error {
	if !ValidHostName(name) || name == "local" {
		return fmt.Errorf("invalid host name %q", name)
	}
	doc := map[string]json.RawMessage{}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("read config: %w", err)
	default:
		if err := json.Unmarshal(b, &doc); err != nil {
			return fmt.Errorf("parse config %s: %w", path, err)
		}
	}
	hosts := map[string]json.RawMessage{}
	if raw, ok := doc["hosts"]; ok {
		if err := json.Unmarshal(raw, &hosts); err != nil {
			return fmt.Errorf("parse config %s: hosts: %w", path, err)
		}
	}
	if h == nil {
		delete(hosts, name)
	} else {
		raw, err := json.Marshal(h)
		if err != nil {
			return err
		}
		hosts[name] = raw
	}
	if doc["hosts"], err = json.Marshal(hosts); err != nil {
		return err
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(out, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
