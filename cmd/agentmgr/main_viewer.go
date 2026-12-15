//go:build !linux

// On Windows and macOS agentmgr is a viewer only: the manager, supervisor and
// workers run on Linux. `agentmgr overview --ui -url URL` follows the
// sanitized stream of a web overview reached through a private tunnel.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/config"
)

var version = "dev"

const viewerUsage = `agentmgr (viewer build): the manager runs on Linux.

commands:
  overview --ui -url http://127.0.0.1:8787
                      open the read-only session window for a manager's web
                      overview, e.g. through: ssh -L 8787:127.0.0.1:8787 host
  version             print the version
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, viewerUsage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "agentmgr:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	switch cmd {
	case "overview":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		cfgPath := fs.String("config", config.DefaultPath(), "config file (JSON)")
		return overviewCmd(ctx, fs, cfgPath, args, true)
	case "version":
		fmt.Println(version)
		return nil
	}
	fmt.Fprint(os.Stderr, viewerUsage)
	return fmt.Errorf("unknown command %q", cmd)
}
