package main

import (
	"context"
	"errors"
	"flag"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/overview"
)

// Overview entry points; variables so that tests can observe which one runs.
var (
	serveOverview  = overview.Serve
	runNativePanel = overview.RunNative
)

const overviewUsage = "usage: agentmgr overview [-config path] [-port number] [-serve-host hostname]\n" +
	"       agentmgr overview --ui [-config path | -url http://127.0.0.1:8787]"

// overviewCmd serves the web overview, or with --ui opens the native panel.
// remoteOnly (viewer builds for Windows and macOS) requires --ui -url.
// The panel reads the local manager through an in-process hub (no listener),
// or with -url the sanitized stream of a running web overview, typically
// through a private tunnel.
func overviewCmd(ctx context.Context, fs *flag.FlagSet, cfgPath *string, args []string, remoteOnly bool) error {
	port := fs.Int("port", 8787, "localhost HTTP port")
	serveHost := fs.String("serve-host", "", "also accept this exact HTTPS hostname from a private reverse proxy")
	ui := fs.Bool("ui", false, "open the read-only native window instead of serving the web page")
	remote := fs.String("url", "", "with --ui: follow a running web overview at this base URL instead of the local manager")
	_ = fs.Parse(args)
	if fs.NArg() != 0 {
		return errors.New(overviewUsage)
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	switch {
	case remoteOnly && (!*ui || *remote == ""):
		return errors.New("on this system the window follows a manager's web overview: agentmgr overview --ui -url http://127.0.0.1:8787")
	case *ui && (set["port"] || set["serve-host"]):
		return errors.New("--ui opens no listener: -port and -serve-host apply only to the web overview")
	case !*ui && set["url"]:
		return errors.New("-url applies only with --ui")
	case set["url"] && set["config"]:
		return errors.New("-url and -config are alternatives: the panel follows either a web overview or the local manager")
	}
	if *ui && *remote != "" {
		src, err := overview.NewRemote(*remote)
		if err != nil {
			return err
		}
		return runNativePanel(ctx, src)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	client := manager.NewClient(cfg.ManagerSocket)
	if *ui {
		return runNativePanel(ctx, client)
	}
	return serveOverview(ctx, *port, *serveHost, client)
}

var _ overview.Control = (*manager.Client)(nil) // the local panel gets takeover controls
