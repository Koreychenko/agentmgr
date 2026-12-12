package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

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
// With useChannel the MCP server instead pushes events as a Claude Code channel
// (research preview; organizations may block it by policy).
func launchClaude(ctx context.Context, cfg config.Config, args []string) error {
	useChannel := len(args) > 0 && args[0] == "--agentmgr-channel"
	if useChannel {
		args = args[1:]
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	dir, err := cacheDir()
	if err != nil {
		return err
	}
	mcpArgs := []string{"mcp"}
	if useChannel {
		mcpArgs = append(mcpArgs, "--channel")
	}
	mcpCfg, err := json.Marshal(map[string]any{"mcpServers": map[string]any{
		"agentmgr": map[string]any{"command": self, "args": mcpArgs},
	}})
	if err != nil {
		return err
	}
	mcpPath := filepath.Join(dir, "claude-mcp.json")
	if err := writeIfChanged(mcpPath, mcpCfg, 0o600); err != nil {
		return err
	}
	claudeArgs := []string{"--mcp-config", mcpPath}
	if useChannel {
		claudeArgs = append(claudeArgs, "--dangerously-load-development-channels", "server:agentmgr")
	} else {
		settings, err := claudeSettings(self)
		if err != nil {
			return err
		}
		settingsPath := filepath.Join(dir, "claude-settings.json")
		if err := writeIfChanged(settingsPath, settings, 0o600); err != nil {
			return err
		}
		claudeArgs = append(claudeArgs, "--settings", settingsPath)
	}
	warnIfManagerDown(ctx, cfg)
	return execAgent(cfg.ClaudeBinary, append(claudeArgs, args...), os.Environ())
}
