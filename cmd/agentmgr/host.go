//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/deploy"
	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
)

const hostUsage = `usage:
  agentmgr host add <name> [-ssh target] [-binary path] [-remote-binary path] [-force]
      install the supervisor on a remote Linux host over ssh, add the host to
      the config and connect the running manager to it
  agentmgr host remove <name> [-uninstall] [-force]
      remove the host from the config (and with -uninstall stop and delete the
      remote supervisor)
  agentmgr host list
      configured hosts and whether the manager is connected to them
`

func hostCmd(ctx context.Context, cfgPath string, args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, hostUsage)
		return errors.New("missing host command")
	}
	switch args[0] {
	case "add":
		return hostAdd(ctx, cfgPath, args[1:])
	case "remove", "rm":
		return hostRemove(ctx, cfgPath, args[1:])
	case "list", "ls":
		return hostList(ctx, cfgPath)
	}
	fmt.Fprint(os.Stderr, hostUsage)
	return fmt.Errorf("unknown host command %q", args[0])
}

// nameAndFlags accepts the host name before or after the flags.
func nameAndFlags(fs *flag.FlagSet, args []string) (string, error) {
	var name string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		name, args = args[0], args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if name == "" && fs.NArg() > 0 {
		name = fs.Arg(0)
	}
	if name == "" {
		fmt.Fprint(os.Stderr, hostUsage)
		return "", errors.New("missing host name")
	}
	if name == "local" || !config.ValidHostName(name) {
		return "", fmt.Errorf("invalid host name %q: use lowercase letters, digits, '.', '-' and '_'; local is reserved", name)
	}
	return name, nil
}

func hostAdd(ctx context.Context, cfgPath string, args []string) error {
	fs := flag.NewFlagSet("host add", flag.ExitOnError)
	target := fs.String("ssh", "", "ssh target: user@host or an alias from ~/.ssh/config (default: the host name)")
	binary := fs.String("binary", "", "agentmgr binary built for the remote host (default: this binary, if the platform matches)")
	remoteBin := fs.String("remote-binary", config.DefaultRemoteBinary, "install path on the remote host, relative to its home directory")
	force := fs.Bool("force", false, "reinstall even if the host has open sessions (their workers stop)")
	name, err := nameAndFlags(fs, args)
	if err != nil {
		return err
	}
	if *target == "" {
		*target = name
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	client := manager.NewClient(cfg.ManagerSocket)
	if err := refuseOpenSessions(ctx, client, name, *force); err != nil {
		return err
	}

	step("checking ssh access to %s", *target)
	out, err := sshRun(ctx, *target, "uname -sm", "")
	if err != nil {
		return fmt.Errorf("ssh %s: %w\nssh must work without a password prompt (keys or an agent); try: ssh %s true", *target, err, *target)
	}
	goarch, err := remoteArch(out)
	if err != nil {
		return err
	}
	src := *binary
	if src == "" {
		if runtime.GOOS != "linux" || runtime.GOARCH != goarch {
			return fmt.Errorf("%s is linux/%s and this binary is %s/%s; build one for it and pass -binary:\n  make build-remote GOARCH=%s\n  agentmgr host add %s -binary bin/agentmgr-linux-%s",
				name, goarch, runtime.GOOS, runtime.GOARCH, goarch, name, goarch)
		}
		if src, err = os.Executable(); err != nil {
			return err
		}
	}

	step("installing %s on %s:~/%s", src, *target, *remoteBin)
	dir := path.Dir(*remoteBin)
	if _, err := sshRun(ctx, *target, fmt.Sprintf("mkdir -p %s ~/.config/systemd/user", shq(dir)), ""); err != nil {
		return err
	}
	tmp := *remoteBin + ".new"
	if err := runCmd(ctx, "scp", "-q", "-o", "BatchMode=yes", src, *target+":"+tmp); err != nil {
		return fmt.Errorf("copy binary: %w", err)
	}
	if _, err := sshRun(ctx, *target, fmt.Sprintf("chmod 755 %s && mv %s %s", shq(tmp), shq(tmp), shq(*remoteBin)), ""); err != nil {
		return err
	}
	if v, err := sshRun(ctx, *target, shq(*remoteBin)+" version", ""); err != nil {
		return fmt.Errorf("installed binary does not run on %s: %w", name, err)
	} else {
		step("installed agentmgr %s", strings.TrimSpace(v))
	}

	step("starting the supervisor service")
	unit := strings.ReplaceAll(deploy.SupervisorUnit, "%h/"+config.DefaultRemoteBinary, unitPath(*remoteBin))
	if _, err := sshRun(ctx, *target, "cat > ~/.config/systemd/user/"+deploy.SupervisorUnitName, unit); err != nil {
		return err
	}
	if _, err := sshRun(ctx, *target, "systemctl --user daemon-reload && systemctl --user enable --quiet agentmgr-supervisor && "+
		"systemctl --user restart agentmgr-supervisor && sleep 1 && systemctl --user is-active --quiet agentmgr-supervisor", ""); err != nil {
		return fmt.Errorf("supervisor service did not start on %s (see: ssh %s journalctl --user -u agentmgr-supervisor): %w", name, *target, err)
	}
	remoteChecks(ctx, *target, name)

	h := config.Host{Kind: "ssh"}
	if *target != name {
		h.SSHTarget = *target
	}
	if *remoteBin != config.DefaultRemoteBinary {
		h.RemoteBinary = *remoteBin
	}
	if err := config.SetHost(cfgPath, name, &h); err != nil {
		return err
	}
	step("added host %s to %s", name, cfgPath)
	return connect(ctx, client, name)
}

// remoteChecks warns about what would make the supervisor less useful.
func remoteChecks(ctx context.Context, target, name string) {
	agents, _ := sshRun(ctx, target, `PATH="$HOME/.local/bin:$HOME/.bun/bin:$HOME/.opencode/bin:/usr/local/bin:/usr/bin:/bin"; for a in omp claude codex cline hermes opencode; do command -v $a >/dev/null 2>&1 && printf '%s ' $a; done`, "")
	if found := strings.Fields(agents); len(found) > 0 {
		step("agents on the supervisor's PATH: %s", strings.Join(found, ", "))
	} else {
		warn("no omp, claude, codex, cline, hermes or opencode on the supervisor's PATH on %s; install them, or set Environment=PATH with: ssh -t %s systemctl --user edit agentmgr-supervisor", name, target)
	}
	out, err := sshRun(ctx, target, `printf '%s %s' "$(id -un)" "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null)"`, "")
	if f := strings.Fields(out); err == nil && len(f) == 2 && f[1] == "no" {
		warn("linger is off on %s: the supervisor and its workers stop when your last login session there ends; to keep them running: ssh -t %s sudo loginctl enable-linger %s", name, target, f[0])
	}
}

// connect asks a running manager to pick up the host and waits for the link.
func connect(ctx context.Context, client *manager.Client, name string) error {
	res, err := client.ReloadHosts(ctx)
	if err != nil {
		step("the manager is not running; it connects to %s when it starts (systemctl --user start agentmgr-manager)", name)
		return nil
	}
	if slices.Contains(res.RestartNeeded, name) {
		step("the manager has an older definition of %s; it takes effect after: systemctl --user restart agentmgr-manager (local workers stop with it)", name)
		return nil
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		hosts, err := client.Hosts(ctx)
		if err == nil {
			for _, h := range hosts.Hosts {
				if h.Name == name && h.Connected {
					step("connected: workers can now be started with host %q", name)
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("the manager has not connected to %s yet; check: journalctl --user -u agentmgr-manager", name)
}

func hostRemove(ctx context.Context, cfgPath string, args []string) error {
	fs := flag.NewFlagSet("host remove", flag.ExitOnError)
	uninstall := fs.Bool("uninstall", false, "also stop the remote supervisor and delete its unit and binary")
	force := fs.Bool("force", false, "remove even if the host has open sessions")
	name, err := nameAndFlags(fs, args)
	if err != nil {
		return err
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	h, ok := cfg.Hosts[name]
	if !ok {
		return fmt.Errorf("no host %q in %s", name, cfgPath)
	}
	client := manager.NewClient(cfg.ManagerSocket)
	if err := refuseOpenSessions(ctx, client, name, *force); err != nil {
		return err
	}
	if *uninstall && h.Kind == "ssh" {
		step("stopping and deleting the supervisor on %s", h.SSHTarget)
		script := fmt.Sprintf("systemctl --user disable --now agentmgr-supervisor 2>/dev/null; rm -f ~/.config/systemd/user/%s %s; systemctl --user daemon-reload",
			deploy.SupervisorUnitName, shq(h.RemoteBinary))
		if _, err := sshRun(ctx, h.SSHTarget, script, ""); err != nil {
			return err
		}
	}
	if err := config.SetHost(cfgPath, name, nil); err != nil {
		return err
	}
	step("removed host %s from %s", name, cfgPath)
	if _, err := client.ReloadHosts(ctx); err == nil {
		step("the running manager drops %s at its next restart (systemctl --user restart agentmgr-manager; local workers stop with it)", name)
	}
	return nil
}

func hostList(ctx context.Context, cfgPath string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	hosts, err := manager.NewClient(cfg.ManagerSocket).Hosts(ctx)
	if err != nil {
		names := make([]string, 0, len(cfg.Hosts))
		for n := range cfg.Hosts {
			names = append(names, n)
		}
		slices.Sort(names)
		fmt.Println("manager not running; configured hosts:")
		for _, n := range names {
			h := cfg.Hosts[n]
			fmt.Printf("  %-16s %-6s %s\n", n, h.Kind, h.SSHTarget)
		}
		return nil
	}
	for _, h := range hosts.Hosts {
		state := "connected"
		if !h.Connected {
			state = "not connected"
		}
		fmt.Printf("%-16s %-6s %-14s %s\n", h.Name, h.Kind, state, h.SSHTarget)
	}
	return nil
}

// refuseOpenSessions protects workers on a host from a reinstall or removal.
func refuseOpenSessions(ctx context.Context, client *manager.Client, name string, force bool) error {
	list, err := client.ListSessions(ctx, false)
	if err != nil {
		return nil // manager not running: nothing is known about sessions
	}
	n := 0
	for _, s := range list {
		if s.Host == name {
			n++
		}
	}
	if n > 0 && !force {
		return fmt.Errorf("host %s has %d open session(s); close them first, or pass -force (their workers stop)", name, n)
	}
	return nil
}

func remoteArch(uname string) (string, error) {
	f := strings.Fields(uname)
	if len(f) != 2 || f[0] != "Linux" {
		return "", fmt.Errorf("remote host reports %q: only Linux hosts with systemd are supported", strings.TrimSpace(uname))
	}
	switch f[1] {
	case "x86_64", "amd64":
		return "amd64", nil
	case "aarch64", "arm64":
		return "arm64", nil
	}
	return "", fmt.Errorf("unsupported remote architecture %q", f[1])
}

// unitPath renders the install path for the unit's ExecStart.
func unitPath(p string) string {
	if strings.HasPrefix(p, "/") {
		return p
	}
	return "%h/" + p
}

func sshRun(ctx context.Context, target, script, stdin string) (string, error) {
	cmd := exec.CommandContext(ctx, "ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", target, script)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return stdout.String(), fmt.Errorf("%w: %s", err, msg)
		}
		return stdout.String(), err
	}
	return stdout.String(), nil
}

func runCmd(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}

// shq quotes s for a POSIX shell; a leading ~/ is left to the shell.
func shq(s string) string {
	if rest, ok := strings.CutPrefix(s, "~/"); ok {
		return "~/" + shq(rest)
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func step(format string, a ...any) { fmt.Printf("• "+format+"\n", a...) }
func warn(format string, a ...any) { fmt.Printf("! "+format+"\n", a...) }
