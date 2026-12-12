package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/codexctl"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/mcpserver"
	"github.com/koreychenko/agentmgr/receiver"
)

// cacheDir holds files agentmgr generates for launched controller sessions.
func cacheDir() (string, error) {
	base := os.Getenv("XDG_CACHE_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(home, ".cache")
	}
	dir := filepath.Join(base, "agentmgr")
	return dir, os.MkdirAll(dir, 0o700)
}

// writeIfChanged writes data to path atomically unless it already has that content.
func writeIfChanged(path string, data []byte, mode os.FileMode) error {
	if old, err := os.ReadFile(path); err == nil && bytes.Equal(old, data) {
		return nil
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// warnIfManagerDown tells the user early when the manager is not running; the
// session still starts and the receiver reconnects once it is up.
func warnIfManagerDown(ctx context.Context, cfg config.Config) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := manager.NewClient(cfg.ManagerSocket).ListSessions(ctx, false); err != nil {
		fmt.Fprintf(os.Stderr, "agentmgr: warning: the manager is not reachable at %s (%v); start it with `systemctl --user start agentmgr-manager` or `agentmgr serve`\n", cfg.ManagerSocket, err)
	}
}

// execAgent replaces this process with the agent CLI, so it owns the terminal.
func execAgent(binary string, args []string, env []string) error {
	path, err := exec.LookPath(binary)
	if err != nil {
		return fmt.Errorf("%s not found: %w", binary, err)
	}
	return syscall.Exec(path, append([]string{binary}, args...), env)
}

// launchOMP starts an interactive OMP session as the controller: the embedded
// receiver extension is loaded with -e; it delivers events and registers the
// controller tools itself (through `agentmgr tools` / `agentmgr call`).
func launchOMP(ctx context.Context, cfg config.Config, args []string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	dir, err := cacheDir()
	if err != nil {
		return err
	}
	ext := filepath.Join(dir, receiver.FileName)
	if err := writeIfChanged(ext, receiver.Source, 0o600); err != nil {
		return err
	}
	warnIfManagerDown(ctx, cfg)
	env := append(os.Environ(),
		"AGENTMGR_BIN="+self,
		"AGENTMGR_TOOLS=1",
		"AGENTMGR_SOCKET="+cfg.ManagerSocket,
	)
	return execAgent(cfg.OMPBinary, append([]string{"-e", ext}, args...), env)
}

// printTools writes the controller instructions and tool definitions as JSON.
func printTools(ctx context.Context, cfg config.Config, w io.Writer) error {
	l, err := mcpserver.NewLocal(ctx, manager.NewClient(cfg.ManagerSocket))
	if err != nil {
		return err
	}
	defer l.Close()
	tools, err := l.Tools(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(map[string]any{"instructions": mcpserver.Instructions, "tools": tools})
}

// callTool runs one controller tool with JSON arguments from r and writes the
// MCP CallToolResult as JSON.
func callTool(ctx context.Context, cfg config.Config, name string, r io.Reader, w io.Writer) error {
	args, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	l, err := mcpserver.NewLocal(ctx, manager.NewClient(cfg.ManagerSocket))
	if err != nil {
		return err
	}
	defer l.Close()
	res, err := l.Call(ctx, name, bytes.TrimSpace(args))
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(res)
}

// launchClaude starts an interactive Claude Code session as the controller.
// Tools come from agentmgr's MCP server (--mcp-config). Events are delivered by
// asyncRewake hooks (--settings): a waiter armed at session start and after
// every turn exits with code 2 when events arrive, which wakes the session.
func launchClaude(ctx context.Context, cfg config.Config, args []string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	dir, err := cacheDir()
	if err != nil {
		return err
	}
	mcpCfg, err := json.Marshal(map[string]any{"mcpServers": map[string]any{
		"agentmgr": map[string]any{"command": self, "args": []string{"mcp", "-socket", cfg.ManagerSocket}},
	}})
	if err != nil {
		return err
	}
	mcpPath := filepath.Join(dir, "claude-mcp.json")
	if err := writeIfChanged(mcpPath, mcpCfg, 0o600); err != nil {
		return err
	}
	settings, err := claudeSettings(self)
	if err != nil {
		return err
	}
	settingsPath := filepath.Join(dir, "claude-settings.json")
	if err := writeIfChanged(settingsPath, settings, 0o600); err != nil {
		return err
	}
	warnIfManagerDown(ctx, cfg)
	return execAgent(cfg.ClaudeBinary, append([]string{"--mcp-config", mcpPath, "--settings", settingsPath}, args...), os.Environ())
}

// launchCodex starts an interactive Codex session as the controller. Codex's
// TUI runs on top of a private `codex app-server` (codex --remote): the server
// gets agentmgr's MCP server (its tools pre-approved) and the controller
// instructions, and a bridge (internal/codexctl) delivers events by starting
// turns in the TUI's thread. agentmgr stays the parent of both processes.
func launchCodex(ctx context.Context, cfg config.Config, args []string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cache, err := cacheDir()
	if err != nil {
		return err
	}
	sockDir := filepath.Join(filepath.Dir(cfg.ManagerSocket), fmt.Sprintf("codex-%d", os.Getpid()))
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		return err
	}
	defer os.RemoveAll(sockDir)
	sock := filepath.Join(sockDir, "app-server.sock")

	logFile, err := os.OpenFile(filepath.Join(cache, "codex-controller.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	log := slog.New(slog.NewTextHandler(logFile, nil)).With("pid", os.Getpid())

	overrides, err := codexOverrides(ctx, cfg, self)
	if err != nil {
		return err
	}
	server := exec.Command(cfg.CodexBinary, append(append([]string{"app-server"}, overrides...), "--listen", "unix://"+sock)...)
	server.Stdout, server.Stderr = logFile, logFile
	server.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // off the terminal; stopped by us
	if err := server.Start(); err != nil {
		return fmt.Errorf("start codex app-server: %w", err)
	}
	stopServer := func() {
		_ = syscall.Kill(-server.Process.Pid, syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = server.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = syscall.Kill(-server.Process.Pid, syscall.SIGKILL)
			<-done
		}
	}
	defer stopServer()
	if err := waitForPath(sock, 15*time.Second); err != nil {
		return fmt.Errorf("codex app-server did not open its socket (see %s): %w", logFile.Name(), err)
	}
	warnIfManagerDown(ctx, cfg)

	bctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		b := &codexctl.Bridge{Socket: sock, Manager: manager.NewClient(cfg.ManagerSocket), Log: log, OutageAfter: cfg.Timeouts.HostLoss.D()}
		if err := b.Run(bctx); err != nil && bctx.Err() == nil {
			log.Error("event bridge stopped", "err", err)
		}
	}()

	// The TUI owns the terminal; Ctrl-C and friends are its business.
	signal.Ignore(syscall.SIGINT, syscall.SIGQUIT)
	tui := exec.Command(cfg.CodexBinary, append([]string{"--remote", "unix://" + sock}, args...)...)
	tui.Stdin, tui.Stdout, tui.Stderr = os.Stdin, os.Stdout, os.Stderr
	err = tui.Run()
	cancel()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		stopServer()
		os.Exit(exit.ExitCode())
	}
	return err
}

// codexOverrides are the `-c` settings for the controller's app-server.
func codexOverrides(ctx context.Context, cfg config.Config, self string) ([]string, error) {
	l, err := mcpserver.NewLocal(ctx, manager.NewClient(cfg.ManagerSocket))
	if err != nil {
		return nil, err
	}
	defer l.Close()
	tools, err := l.Tools(ctx)
	if err != nil {
		return nil, err
	}
	toml := func(v any) string { b, _ := json.Marshal(v); return string(b) } // JSON strings/arrays are valid TOML values
	out := []string{
		"-c", "mcp_servers.agentmgr.command=" + toml(self),
		"-c", "mcp_servers.agentmgr.args=" + toml([]string{"mcp", "-socket", cfg.ManagerSocket}),
		"-c", "developer_instructions=" + toml(mcpserver.Instructions+
			" Messages starting with \"[agentmgr background-worker event\" are delivered by agentmgr, not typed by the user."),
	}
	for _, t := range tools {
		// The controller's own tools; worker permission requests still need resolve_permission.
		out = append(out, "-c", "mcp_servers.agentmgr.tools."+t.Name+".approval_mode=\"approve\"")
	}
	return out, nil
}

func waitForPath(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}
