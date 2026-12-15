//go:build linux

package main

import (
	"context"
	"flag"
	"path/filepath"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/overview"
)

func TestOverviewUIFlag(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "missing.json") // defaults
	var served, panels int
	var gotPort int
	var gotSrc overview.Source
	serveOverview = func(_ context.Context, port int, _ string, _ overview.Source) error {
		served++
		gotPort = port
		return nil
	}
	runNativePanel = func(_ context.Context, src overview.Source) error {
		panels++
		gotSrc = src
		return nil
	}
	t.Cleanup(func() { serveOverview, runNativePanel = overview.Serve, overview.RunNative })

	if err := run(t.Context(), "overview", []string{"-config", cfg}); err != nil || served != 1 || panels != 0 || gotPort != 8787 {
		t.Fatalf("plain overview: err=%v served=%d panels=%d port=%d", err, served, panels, gotPort)
	}
	for _, flagName := range []string{"--ui", "-ui"} {
		if err := run(t.Context(), "overview", []string{"-config", cfg, flagName}); err != nil {
			t.Fatal(err)
		}
		if _, ok := gotSrc.(*manager.Client); !ok {
			t.Fatalf("local panel source: %T", gotSrc)
		}
	}
	if err := run(t.Context(), "overview", []string{"--ui", "-url", "http://127.0.0.1:8787"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := gotSrc.(*overview.Remote); !ok || served != 1 || panels != 3 {
		t.Fatalf("-ui: served=%d panels=%d source=%T", served, panels, gotSrc)
	}
	for _, args := range [][]string{
		{"-config", cfg, "--ui", "-port", "9000"},
		{"-config", cfg, "--ui", "-serve-host", "desk.example.ts.net"},
		{"-url", "http://127.0.0.1:8787"},
		{"--ui", "-url", "http://127.0.0.1:8787/api"},
		{"--ui", "-url", "http://127.0.0.1:8787", "-config", cfg},
		{"-config", cfg, "--ui", "extra"},
	} {
		err := run(t.Context(), "overview", args)
		if err == nil || !strings.Contains(err.Error(), "-") {
			t.Fatalf("%v accepted: %v", args, err)
		}
	}
	if served != 1 || panels != 3 {
		t.Fatalf("rejected flags started something: served=%d panels=%d", served, panels)
	}
}

// Viewer builds (Windows, macOS) only follow a web overview.
func TestOverviewRemoteOnly(t *testing.T) {
	var panels int
	runNativePanel = func(context.Context, overview.Source) error { panels++; return nil }
	serveOverview = func(context.Context, int, string, overview.Source) error { t.Fatal("served"); return nil }
	t.Cleanup(func() { serveOverview, runNativePanel = overview.Serve, overview.RunNative })
	for _, args := range [][]string{{}, {"--ui"}, {"-port", "9000"}} {
		fs := flag.NewFlagSet("overview", flag.ContinueOnError)
		cfg := fs.String("config", "", "")
		if err := overviewCmd(t.Context(), fs, cfg, args, true); err == nil || !strings.Contains(err.Error(), "-url") {
			t.Fatalf("%v: %v", args, err)
		}
	}
	fs := flag.NewFlagSet("overview", flag.ContinueOnError)
	cfg := fs.String("config", "", "")
	if err := overviewCmd(t.Context(), fs, cfg, []string{"--ui", "-url", "http://127.0.0.1:8787"}, true); err != nil || panels != 1 {
		t.Fatalf("viewer: %v panels=%d", err, panels)
	}
}
