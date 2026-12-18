//go:build linux

package main

import (
	"bufio"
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
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/codexctl"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/mcpserver"
	"github.com/koreychenko/agentmgr/internal/opencodectl"
	"github.com/koreychenko/agentmgr/internal/protocol"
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
	// Scheduled occurrences run in the daemon, which gives each isolated OMP
	// worker the extension itself; the controller needs no worker settings.
	env := append(os.Environ(),
		"AGENTMGR_BIN="+self,
		"AGENTMGR_TOOLS=1",
		"AGENTMGR_SOCKET="+cfg.ManagerSocket,
	)
	return execAgent(cfg.OMPBinary, append([]string{"-e", ext}, args...), env)
}

// controllerDir is the private registry of native controller sessions
// (turnsched): their scheduler owner keys and registered project directories.
func controllerDir(cfg config.Config) string {
	return filepath.Join(filepath.Dir(cfg.DBPath), "controllers")
}

// nativeMCPArgs are the arguments of agentmgr's MCP server for a native
// controller harness: its calls are bound to the calling native session.
// No credential is passed; each session's key stays in controllerDir.
func nativeMCPArgs(cfg config.Config, agent protocol.AgentType) []string {
	return []string{"mcp", "-socket", cfg.ManagerSocket, "-native", string(agent), "-state", controllerDir(cfg)}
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

// controllerCredential returns the scheduler capability. The OMP receiver
// hands it over on an inherited pipe at fd 3 (AGENTMGR_CONTROLLER_FD=3), so
// it never appears in argv or in an environment a model's shell inherits.
// AGENTMGR_CONTROLLER remains for MCP server entries configured by hand.
func controllerCredential() (string, error) {
	if os.Getenv("AGENTMGR_CONTROLLER_FD") != "3" {
		return os.Getenv("AGENTMGR_CONTROLLER"), nil
	}
	f := os.NewFile(3, "controller")
	if f == nil {
		return "", fmt.Errorf("AGENTMGR_CONTROLLER_FD=3 but fd 3 is not open")
	}
	defer f.Close()
	key, err := io.ReadAll(io.LimitReader(f, 256))
	if err != nil {
		return "", fmt.Errorf("read controller credential: %w", err)
	}
	return strings.TrimSpace(string(key)), nil
}

// callTool runs one controller tool with JSON arguments from r and writes the
// MCP CallToolResult as JSON.
func callTool(ctx context.Context, cfg config.Config, name string, r io.Reader, w io.Writer) error {
	args, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if socket := os.Getenv("AGENTMGR_SOCKET"); socket != "" {
		cfg.ManagerSocket = socket
	}
	controller, err := controllerCredential()
	if err != nil {
		return err
	}
	l, err := mcpserver.NewLocal(ctx, manager.NewClient(cfg.ManagerSocket).WithController(controller))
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
// every turn exits with code 2 when events or scheduled-run notices of the
// current session arrive, which wakes the session; print launches (-p) get no
// waiter, which would keep print mode from exiting. Synchronous hooks bind
// each scheduler tool call to its session (see turnsched); the launch ID
// tells this Claude process's hooks and MCP server apart from other ones.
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
		"agentmgr": map[string]any{"command": self, "args": nativeMCPArgs(cfg, protocol.AgentClaude)},
	}})
	if err != nil {
		return err
	}
	mcpPath := filepath.Join(dir, "claude-mcp.json")
	if err := writeIfChanged(mcpPath, mcpCfg, 0o600); err != nil {
		return err
	}
	printMode := claudePrintMode(args)
	settings, err := claudeSettings(self, printMode)
	if err != nil {
		return err
	}
	settingsPath := filepath.Join(dir, claudeSettingsFile(printMode))
	if err := writeIfChanged(settingsPath, settings, 0o600); err != nil {
		return err
	}
	warnIfManagerDown(ctx, cfg)
	env := append(withoutEnv(os.Environ(), "AGENTMGR_CLAUDE_LAUNCH"), "AGENTMGR_CLAUDE_LAUNCH="+protocol.NewID("launch"))
	return execAgent(cfg.ClaudeBinary, append([]string{"--mcp-config", mcpPath, "--settings", settingsPath}, args...), env)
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
		b := &codexctl.Bridge{Socket: sock, Manager: manager.NewClient(cfg.ManagerSocket), Log: log, OutageAfter: cfg.Timeouts.HostLoss.D(), StateDir: controllerDir(cfg)}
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
		"-c", "mcp_servers.agentmgr.args=" + toml(nativeMCPArgs(cfg, protocol.AgentCodex)),
		"-c", "developer_instructions=" + toml(mcpserver.Instructions+
			" Messages starting with \"[agentmgr background-worker event\" or \"[agentmgr scheduled result\" are delivered by agentmgr, not typed by the user."),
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

// launchOpenCode starts an interactive OpenCode (2.x) session as the
// controller. agentmgr runs a private `opencode serve` on loopback with a
// random password instead of OpenCode's shared background service, connects
// the normal TUI to it (`opencode --server URL`) and runs a bridge
// (internal/opencodectl) that queues manager events into the TUI's session
// through the server's API. agentmgr's MCP server and the controller
// instructions reach the server through OPENCODE_CONFIG_CONTENT only, so no
// OpenCode setting is written to disk. agentmgr stays the parent of both
// processes and stops the server when the TUI exits.
func launchOpenCode(ctx context.Context, cfg config.Config, args []string) error {
	tuiArgs, dir, err := openCodeTUIArgs(args)
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cache, err := cacheDir()
	if err != nil {
		return err
	}
	instr := filepath.Join(cache, "opencode-instructions.md")
	if err := writeIfChanged(instr, []byte(openCodeInstructions()), 0o600); err != nil {
		return err
	}
	content, err := openCodeConfigContent(os.Getenv("OPENCODE_CONFIG_CONTENT"), self, nativeMCPArgs(cfg, protocol.AgentOpenCode), instr)
	if err != nil {
		return err
	}
	logFile, err := os.OpenFile(filepath.Join(cache, "opencode-controller.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	log := slog.New(slog.NewTextHandler(logFile, nil)).With("pid", os.Getpid())

	password := opencodectl.NewPassword()
	env := append(withoutEnv(os.Environ(), "OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD", "OPENCODE_CONFIG_CONTENT"),
		"OPENCODE_PASSWORD="+password)
	server := exec.Command(cfg.OpenCodeBinary, "serve", "--hostname", "127.0.0.1", "--port", "0")
	server.Dir = dir
	server.Env = append(env, "OPENCODE_CONFIG_CONTENT="+content)
	server.Stderr = logFile
	stdout, err := server.StdoutPipe()
	if err != nil {
		return err
	}
	// Off the terminal and stopped by us; Pdeathsig also stops it if agentmgr is killed.
	server.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
	if err := server.Start(); err != nil {
		return fmt.Errorf("start opencode serve: %w", err)
	}
	var stopOnce sync.Once
	stopServer := func() {
		stopOnce.Do(func() {
			_ = syscall.Kill(-server.Process.Pid, syscall.SIGTERM)
			done := make(chan struct{})
			go func() { _ = server.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				_ = syscall.Kill(-server.Process.Pid, syscall.SIGKILL)
				<-done
			}
		})
	}
	defer stopServer()
	url, err := openCodeServerURL(stdout, logFile, 30*time.Second)
	if err != nil {
		return fmt.Errorf("opencode serve did not start (see %s): %w", logFile.Name(), err)
	}
	log.Info("opencode server up", "url", url, "dir", dir)
	warnIfManagerDown(ctx, cfg)

	b := &opencodectl.Bridge{URL: url, Password: password, Manager: manager.NewClient(cfg.ManagerSocket), Log: log, OutageAfter: cfg.Timeouts.HostLoss.D(),
		StateDir: controllerDir(cfg), Dir: dir}
	if tuiArgs, err = resolveOpenCodeSession(ctx, b, dir, tuiArgs); err != nil {
		return err
	}
	bctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bridgeErr := make(chan error, 1)
	go func() {
		err := b.Run(bctx)
		if err != nil && bctx.Err() == nil {
			log.Error("event bridge stopped", "err", err)
			bridgeErr <- err
		}
	}()

	// The TUI owns the terminal; Ctrl-C and friends are its business. They
	// are caught (not ignored, which the TUI would inherit) and dropped.
	quiet := make(chan os.Signal, 1)
	signal.Notify(quiet, syscall.SIGINT, syscall.SIGQUIT)
	defer signal.Stop(quiet)
	go func() {
		for range quiet {
		}
	}()
	tui := exec.Command(cfg.OpenCodeBinary, tuiArgs...)
	tui.Stdin, tui.Stdout, tui.Stderr = os.Stdin, os.Stdout, os.Stderr
	// The password, and the user's own OPENCODE_CONFIG_CONTENT, but not the
	// controller's additions, which only the server needs.
	tui.Env = env
	if v, ok := os.LookupEnv("OPENCODE_CONFIG_CONTENT"); ok {
		tui.Env = append(tui.Env, "OPENCODE_CONFIG_CONTENT="+v)
	}
	tui.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM} // its server goes with agentmgr
	// A closed terminal or a SIGTERM to agentmgr ends the TUI, and then the server below.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGHUP, syscall.SIGTERM)
	defer signal.Stop(sigs)
	if err = tui.Start(); err == nil {
		go func() {
			for s := range sigs {
				_ = tui.Process.Signal(s)
			}
		}()
		err = tui.Wait()
	}
	cancel()
	select {
	case berr := <-bridgeErr:
		// Shown once the TUI no longer owns the terminal.
		fmt.Fprintf(os.Stderr, "agentmgr: background events stopped reaching this OpenCode session: %v (see %s)\n", berr, logFile.Name())
	default:
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		stopServer()
		logFile.Close()
		os.Exit(exitCode(exit))
	}
	return err
}

// exitCode is the shell's exit status for a finished child: 128+signal when
// a signal ended it.
func exitCode(e *exec.ExitError) int {
	if ws, ok := e.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return e.ExitCode()
}

// openCodeTUIArgs checks the arguments for `agentmgr opencode` and returns the
// TUI's command line with --server's placeholder and the working directory.
// Only the interactive interfaces are supported: the default TUI and `mini`.
func openCodeTUIArgs(args []string) (out []string, dir string, err error) {
	dir, err = os.Getwd()
	if err != nil {
		return nil, "", err
	}
	rest := args
	if len(rest) > 0 && rest[0] == "mini" {
		out = append(out, "mini")
		rest = rest[1:]
	}
	// Flags of the TUI that take a value (see `opencode --help`, `opencode mini --help`).
	valued := map[string]bool{"-s": true, "--session": true, "-p": true, "--prompt": true, "-m": true, "--model": true,
		"--agent": true, "--replay-limit": true, "--log-level": true}
	var positional []string
	for i := 0; i < len(rest); i++ {
		a := rest[i]
		name, _, hasValue := strings.Cut(a, "=")
		switch {
		case name == "--server" || name == "--standalone":
			return nil, "", fmt.Errorf("agentmgr opencode runs its own private OpenCode server; drop %s", name)
		case valued[name] && !hasValue:
			if i+1 >= len(rest) {
				return nil, "", fmt.Errorf("%s needs a value", a)
			}
			out = append(out, a, rest[i+1])
			i++
		case a == "--":
			positional = append(positional, rest[i+1:]...)
			i = len(rest)
		case strings.HasPrefix(a, "-"):
			out = append(out, a)
		default:
			positional = append(positional, a)
		}
	}
	if len(positional) > 1 || (len(positional) == 1 && out != nil && out[0] == "mini") {
		return nil, "", fmt.Errorf("agentmgr opencode starts the interactive OpenCode interface (optionally `mini`) with its flags and a directory; unexpected %q", strings.Join(positional, " "))
	}
	// OpenCode's own subcommands (`opencode --help`, 2.5.1) win over a
	// directory of the same name, and none of them is an interactive session.
	subcommands := []string{"upgrade", "update", "uninstall", "acp", "api", "debug", "auth", "mcp", "plugin",
		"models", "stats", "run", "session", "service", "reload", "machine", "pair", "serve"}
	if len(positional) == 1 && slices.Contains(subcommands, positional[0]) {
		return nil, "", fmt.Errorf("agentmgr opencode starts the interactive OpenCode interface; run `opencode %s` directly", positional[0])
	}
	if len(positional) == 1 {
		info, err := os.Stat(positional[0])
		if err != nil || !info.IsDir() {
			return nil, "", fmt.Errorf("agentmgr opencode: %q is not a directory; OpenCode subcommands other than mini are not controller sessions, run them with opencode directly", positional[0])
		}
		if dir, err = filepath.Abs(positional[0]); err != nil {
			return nil, "", err
		}
		out = append(out, dir)
	}
	return out, dir, nil
}

// resolveOpenCodeSession inserts --server and turns --continue into the
// explicit --session of the directory's latest root session, so the bridge
// and the TUI agree on the session from the start.
func resolveOpenCodeSession(ctx context.Context, b *opencodectl.Bridge, dir string, args []string) ([]string, error) {
	var out []string
	cont := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, value, hasValue := strings.Cut(a, "=")
		switch {
		case a == "-c" || a == "--continue":
			cont = true
			continue
		case (name == "-s" || name == "--session") && hasValue:
			b.Session = value
		case a == "-s" || a == "--session":
			b.Session = args[i+1]
			out = append(out, a, args[i+1])
			i++
			continue
		case !hasValue && (a == "-p" || a == "--prompt" || a == "-m" || a == "--model" || a == "--agent" || a == "--replay-limit" || a == "--log-level"):
			out = append(out, a, args[i+1]) // checked by openCodeTUIArgs
			i++
			continue
		}
		out = append(out, a)
	}
	if cont && b.Session == "" {
		last, err := b.LatestRoot(ctx, dir)
		if err != nil {
			return nil, fmt.Errorf("find the session to continue: %w", err)
		}
		if last != "" {
			b.Session = last
			out = append(out, "--session", last)
		}
	} else if cont {
		out = append(out, "--continue")
	}
	sub := 0
	if len(out) > 0 && out[0] == "mini" {
		sub = 1
	}
	return append(append(append([]string{}, out[:sub]...), "--server", b.URL), out[sub:]...), nil
}

// openCodeServerURL reads `opencode serve`'s stdout until it announces its
// address, then copies the rest of the output to the log.
func openCodeServerURL(stdout io.Reader, log io.Writer, timeout time.Duration) (string, error) {
	found := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			if _, after, ok := strings.Cut(line, "server listening on "); ok {
				select {
				case found <- strings.TrimSpace(after):
				default:
				}
			}
			fmt.Fprintln(log, line)
		}
		close(found)
	}()
	select {
	case url, ok := <-found:
		if !ok || url == "" {
			return "", errors.New("the server exited before listening")
		}
		return url, nil
	case <-time.After(timeout):
		return "", errors.New("timed out waiting for the server address")
	}
}

// openCodeInstructions are the controller instructions OpenCode loads as an
// instructions file.
func openCodeInstructions() string {
	return "# agentmgr controller\n\n" + mcpserver.Instructions +
		"\n\nMessages starting with \"[agentmgr background-worker event\", \"[agentmgr scheduled result\" or \"[agentmgr manager\" are delivered by agentmgr, not typed by the user.\n"
}

// openCodeConfigContent is the OPENCODE_CONFIG_CONTENT for the controller's
// server: agentmgr's MCP server (self with mcpArgs) with its tools offered
// directly and allowed, and the controller instructions. A value the user
// already set is kept and extended.
func openCodeConfigContent(existing, self string, mcpArgs []string, instructions string) (string, error) {
	cfg := map[string]any{}
	if strings.TrimSpace(existing) != "" {
		if err := json.Unmarshal([]byte(existing), &cfg); err != nil {
			return "", fmt.Errorf("OPENCODE_CONFIG_CONTENT is set but is not plain JSON, so agentmgr cannot extend it: %w", err)
		}
	}
	obj := func(m map[string]any, key string) (map[string]any, error) {
		v, ok := m[key]
		if !ok || v == nil {
			n := map[string]any{}
			m[key] = n
			return n, nil
		}
		n, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("OPENCODE_CONFIG_CONTENT: %q is not an object", key)
		}
		return n, nil
	}
	list := func(key string) ([]any, error) {
		v, ok := cfg[key]
		if !ok || v == nil {
			return nil, nil
		}
		l, ok := v.([]any)
		if !ok {
			return nil, fmt.Errorf("OPENCODE_CONFIG_CONTENT: %q is not an array", key)
		}
		return l, nil
	}
	mcp, err := obj(cfg, "mcp")
	if err != nil {
		return "", err
	}
	servers, err := obj(mcp, "servers")
	if err != nil {
		return "", err
	}
	servers["agentmgr"] = map[string]any{
		"type":     "local",
		"command":  append([]string{self}, mcpArgs...),
		"codemode": false,
	}
	instr, err := list("instructions")
	if err != nil {
		return "", err
	}
	cfg["instructions"] = append(instr, instructions)
	perms, err := list("permissions")
	if err != nil {
		return "", err
	}
	// The controller's own tools; worker permission requests still need resolve_permission.
	cfg["permissions"] = append(perms, map[string]any{"action": "agentmgr_*", "resource": "*", "effect": "allow"})
	out, err := json.Marshal(cfg)
	return string(out), err
}

// withoutEnv returns env without the named variables.
func withoutEnv(env []string, names ...string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		if !slices.Contains(names, name) {
			out = append(out, kv)
		}
	}
	return out
}
