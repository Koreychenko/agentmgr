//go:build linux

// Command agentmgr is the agent manager: a manager daemon with an embedded
// local supervisor, a standalone supervisor for remote hosts, the MCP server
// for the controlling session, and the worker-tools MCP server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/adapter/claude"
	"github.com/koreychenko/agentmgr/internal/adapter/cline"
	"github.com/koreychenko/agentmgr/internal/adapter/codex"
	"github.com/koreychenko/agentmgr/internal/adapter/hermes"
	"github.com/koreychenko/agentmgr/internal/adapter/omp"
	"github.com/koreychenko/agentmgr/internal/adapter/opencode"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/mcpserver"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
	"github.com/koreychenko/agentmgr/internal/supervisor"
	"github.com/koreychenko/agentmgr/internal/turnsched"
	"github.com/koreychenko/agentmgr/internal/workertools"
)

var version = "dev"

const usage = `usage: agentmgr <command> [flags]

commands:
  serve               run the manager with an embedded local supervisor
  supervisor          run a standalone host supervisor (remote hosts)
  supervisor attach   bridge stdio to the local supervisor socket (ssh remote command)
  mcp                 MCP server for the controlling session (stdio)
  worker-tools        MCP server injected into Claude workers (stdio)
  omp [omp args]      start an interactive OMP session as the controlling agent
  claude [claude args] start an interactive Claude Code session as the controlling agent
  codex [codex args]  start an interactive Codex session as the controlling agent
  opencode [mini] [opencode args] start an interactive OpenCode session as the controlling agent
  claude-wait         event and scheduled-notice waiter run by the hooks of "agentmgr claude" (internal)
  claude-hook         session binding hook of "agentmgr claude" (internal)
  tools               print the controller tool definitions (JSON)
  call <tool>         run a controller tool with JSON arguments from stdin
  host add|remove|list  manage remote worker hosts (ssh)
  status              print sessions known to the manager
  overview            serve a read-only session overview on 127.0.0.1
  overview --ui       open the overview in a native window (gui builds), with manual takeover
  handoff-run         terminal launcher of a manual takeover (started by the panel; internal)
  version             print the version
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "agentmgr:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	cfgPath := fs.String("config", config.DefaultPath(), "config file (JSON)")
	switch cmd {
	case "serve":
		_ = fs.Parse(args)
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		return serve(ctx, cfg, *cfgPath, logger())
	case "supervisor":
		if len(args) > 0 && args[0] == "attach" {
			_ = fs.Parse(args[1:])
			cfg, err := config.Load(*cfgPath)
			if err != nil {
				return err
			}
			return supervisor.Attach(ctx, cfg.SupervisorSocket, os.Stdin, os.Stdout)
		}
		_ = fs.Parse(args)
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		return runSupervisor(ctx, cfg, logger())
	case "mcp":
		socket := fs.String("socket", "", "manager socket (overrides the config; set by launchers whose agent filters the environment)")
		native := fs.String("native", "", "native controller harness: claude|codex|opencode (set by the launcher)")
		state := fs.String("state", "", "native controller registry directory (default: next to the manager database)")
		_ = fs.Parse(args)
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		if *socket != "" {
			cfg.ManagerSocket = *socket
		}
		mcpserver.Version = version
		if *native == "" {
			return mcpserver.New(manager.NewClient(cfg.ManagerSocket).WithController(os.Getenv("AGENTMGR_CONTROLLER"))).Run(ctx, &mcp.StdioTransport{})
		}
		sessions := turnsched.Sessions{Dir: firstNonEmpty(*state, controllerDir(cfg)), Agent: protocol.AgentType(*native)}
		if !turnsched.Native(sessions.Agent) {
			return fmt.Errorf("-native must be claude, codex or opencode, not %q", *native)
		}
		// Each native session authenticates with its own key; never a shared
		// credential from the environment.
		return mcpserver.NewNative(manager.NewClient(cfg.ManagerSocket), sessions).Run(ctx, &mcp.StdioTransport{})
	case "worker-tools":
		session := fs.String("session", "", "worker session id")
		socket := fs.String("socket", "", "supervisor socket")
		hook := fs.Bool("permission-hook", false, "handle one Claude Code PermissionRequest hook call (stdin/stdout) instead of serving MCP")
		_ = fs.Parse(args)
		if *hook {
			return workertools.RunPermissionHook(ctx, *session, *socket, os.Stdin, os.Stdout)
		}
		return workertools.Run(ctx, *session, *socket)
	case "omp":
		// All arguments go to omp; agentmgr's own config comes from the default path.
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		return launchOMP(ctx, cfg, args)
	case "claude":
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		return launchClaude(ctx, cfg, args)
	case "codex":
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		return launchCodex(ctx, cfg, args)
	case "opencode":
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		return launchOpenCode(ctx, cfg, args)
	case "claude-wait":
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		os.Exit(claudeWait(ctx, cfg, os.Stdin))
	case "claude-hook":
		cfg, err := config.Load(config.DefaultPath())
		if err != nil {
			return err
		}
		return claudeHook(cfg, os.Stdin)
	case "tools":
		_ = fs.Parse(args)
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		mcpserver.Version = version
		return printTools(ctx, cfg, os.Stdout)
	case "call":
		_ = fs.Parse(args)
		if fs.NArg() != 1 {
			return errors.New("usage: agentmgr call <tool> < args.json")
		}
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		mcpserver.Version = version
		return callTool(ctx, cfg, fs.Arg(0), os.Stdin, os.Stdout)
	case "host":
		return hostCmd(ctx, config.DefaultPath(), args)
	case "overview":
		return overviewCmd(ctx, fs, cfgPath, args, false)
	case "handoff-run":
		return handoffRunCmd(ctx, fs, cfgPath, args)
	case "status":
		_ = fs.Parse(args)
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		list, err := manager.NewClient(cfg.ManagerSocket).ListSessions(ctx, false)
		if err != nil {
			return err
		}
		for _, s := range list {
			fmt.Printf("%s  %-6s %-8s %-12s %-18s %s:%s\n", s.SessionID, s.AgentType, s.Host, s.Health, s.Run, s.Host, s.Cwd)
		}
		return nil
	case "version":
		fmt.Println(version)
		return nil
	}
	fmt.Fprint(os.Stderr, usage)
	return fmt.Errorf("unknown command %q", cmd)
}

func logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

func newSupervisor(cfg config.Config, log *slog.Logger) (*supervisor.Supervisor, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	starters := map[protocol.AgentType]adapter.Starter{
		protocol.AgentOMP:      omp.Starter(cfg.OMPBinary),
		protocol.AgentClaude:   claude.Starter(cfg.ClaudeBinary, cfg.ClaudePermissionMode),
		protocol.AgentCodex:    codex.Starter(cfg.CodexBinary, cfg.CodexArgs...),
		protocol.AgentCline:    cline.Starter(cfg.ClineBinary),
		protocol.AgentHermes:   hermes.Starter(cfg.HermesBinary),
		protocol.AgentOpenCode: opencode.Starter(cfg.OpenCodeBinary),
	}
	sup := supervisor.New(cfg, starters, self, log.With("component", "supervisor"))
	for agent, fn := range interactiveCLIs(cfg) {
		sup.SetInteractive(agent, fn)
	}
	return sup, nil
}

func runSupervisor(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	sup, err := newSupervisor(cfg, log)
	if err != nil {
		return err
	}
	l, err := supervisor.ListenUnix(cfg.SupervisorSocket)
	if err != nil {
		return err
	}
	log.Info("supervisor listening", "socket", cfg.SupervisorSocket)
	return sup.Serve(ctx, l)
}

func serve(ctx context.Context, cfg config.Config, cfgPath string, log *slog.Logger) error {
	st, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return err
	}
	defer st.Close()

	// Embedded supervisor for the local host.
	sup, err := newSupervisor(cfg, log)
	if err != nil {
		return err
	}
	supL, err := supervisor.ListenUnix(cfg.SupervisorSocket)
	if err != nil {
		return err
	}
	go func() {
		if err := sup.Serve(ctx, supL); err != nil {
			log.Error("supervisor stopped", "err", err)
		}
	}()

	svc := manager.New(st, cfg, log.With("component", "manager"))
	svc.SetConfigPath(cfgPath)
	if err := svc.RecordStartup(ctx); err != nil {
		log.Error("record startup", "err", err)
	}
	if err := svc.RecordHandoffStartup(ctx); err != nil {
		log.Error("record handoff startup", "err", err)
	}
	go svc.RunControlWatch(ctx)
	hosts := map[string]manager.HostLink{}
	for name, hc := range cfg.Hosts {
		h := manager.NewHostConn(name, hc, cfg, svc, log.With("component", "hostconn"))
		hosts[name] = h
		go h.Run(ctx)
	}
	svc.SetHosts(hosts)
	// Hosts added to the config later are connected on request (agentmgr host
	// add); removing or changing one needs a restart, which would also end
	// the local workers.
	var reloadMu sync.Mutex
	known := maps.Clone(cfg.Hosts)
	svc.SetHostsReloader(func() (protocol.HostsReload, error) {
		reloadMu.Lock()
		defer reloadMu.Unlock()
		fresh, err := config.Load(cfgPath)
		if err != nil {
			return protocol.HostsReload{}, protocol.Errorf(protocol.ErrInvalidArgument, "%v", err)
		}
		var out protocol.HostsReload
		for name, hc := range fresh.Hosts {
			old, ok := known[name]
			switch {
			case !ok:
				h := manager.NewHostConn(name, hc, cfg, svc, log.With("component", "hostconn"))
				if svc.AddHost(name, h) {
					known[name] = hc
					go h.Run(ctx)
					out.Added = append(out.Added, name)
					log.Info("host added", "host", name)
				}
			case !reflect.DeepEqual(old, hc):
				out.RestartNeeded = append(out.RestartNeeded, name)
			}
		}
		for name := range known {
			if _, ok := fresh.Hosts[name]; !ok {
				out.RestartNeeded = append(out.RestartNeeded, name)
			}
		}
		slices.Sort(out.Added)
		slices.Sort(out.RestartNeeded)
		return out, nil
	})

	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if n, err := st.Prune(ctx, time.Now(), 14*24*time.Hour); err != nil {
					log.Error("prune", "err", err)
				} else if n > 0 {
					log.Info("pruned events", "count", n)
				}
			}
		}
	}()

	l, err := supervisor.ListenUnix(cfg.ManagerSocket)
	if err != nil {
		return err
	}
	// The scheduler starts only once this daemon owns the manager socket, so a
	// second daemon that loses the listen race never dispatches turns. It is
	// cancelled and joined on every return path; this defer runs before the
	// store's deferred Close, so no scheduled attempt touches a closed DB.
	schedCtx, stopSched := context.WithCancel(ctx)
	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		svc.RunScheduler(schedCtx)
	}()
	defer func() {
		stopSched()
		<-schedDone
	}()
	srv := &http.Server{Handler: manager.NewHandler(svc, log.With("component", "api")), ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	log.Info("manager listening", "socket", cfg.ManagerSocket, "db", cfg.DBPath, "version", version)
	if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
