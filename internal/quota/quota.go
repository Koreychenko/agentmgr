// Package quota reads the remaining subscription quota on a host from the
// agent CLIs that know it: "omp usage --json" (every account OMP is logged in
// with) and the Codex app-server (the Codex CLI's own login). Only provider,
// plan, windows, usage, reset times and status leave this package; account
// emails, ids and authorization errors are dropped.
package quota

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

const timeout = 20 * time.Second

// Collect returns the reports of every source available on this host. A
// source whose binary is not installed is skipped.
func Collect(ctx context.Context, ompBinary, codexBinary string) []protocol.QuotaReport {
	var (
		mu  sync.Mutex
		out []protocol.QuotaReport
		wg  sync.WaitGroup
	)
	run := func(bin string, fn func(context.Context, string) ([]protocol.QuotaReport, error), source string) {
		path, err := exec.LookPath(bin)
		if err != nil {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			r, err := fn(ctx, path)
			if err != nil {
				r = []protocol.QuotaReport{{Source: source, Error: err.Error()}}
			}
			mu.Lock()
			out = append(out, r...)
			mu.Unlock()
		}()
	}
	run(ompBinary, omp, "omp")
	run(codexBinary, codex, "codex")
	wg.Wait()
	return out
}

func omp(ctx context.Context, bin string) ([]protocol.QuotaReport, error) {
	cmd := exec.CommandContext(ctx, bin, "usage", "--json")
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	b, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("omp usage: %w", err)
	}
	return parseOMP(b)
}

func parseOMP(b []byte) ([]protocol.QuotaReport, error) {
	var d struct {
		Reports []struct {
			Provider string `json:"provider"`
			Limits   []struct {
				Label string `json:"label"`
				Scope struct {
					WindowID string `json:"windowId"`
				} `json:"scope"`
				Window struct {
					DurationMs int64 `json:"durationMs"`
					ResetsAt   int64 `json:"resetsAt"`
				} `json:"window"`
				Amount struct {
					UsedFraction *float64 `json:"usedFraction"`
				} `json:"amount"`
				Status string `json:"status"`
			} `json:"limits"`
			Metadata struct {
				PlanType     string `json:"planType"`
				LimitReached bool   `json:"limitReached"`
			} `json:"metadata"`
		} `json:"reports"`
		DisabledCredentials []struct {
			Provider string `json:"provider"`
			Cause    string `json:"cause"`
		} `json:"disabledCredentials"`
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return nil, fmt.Errorf("omp usage: unexpected output: %w", err)
	}
	var out []protocol.QuotaReport
	for _, r := range d.Reports {
		rep := protocol.QuotaReport{Source: "omp", Provider: r.Provider, Plan: r.Metadata.PlanType, LimitReached: r.Metadata.LimitReached}
		for _, l := range r.Limits {
			q := protocol.QuotaLimit{Window: firstNonEmpty(l.Scope.WindowID, window(time.Duration(l.Window.DurationMs)*time.Millisecond)),
				Label: l.Label, Status: l.Status}
			if l.Amount.UsedFraction != nil {
				q.UsedPercent = round(*l.Amount.UsedFraction * 100)
			}
			if l.Window.ResetsAt > 0 {
				t := time.UnixMilli(l.Window.ResetsAt).UTC()
				q.ResetsAt = &t
			}
			rep.Limits = append(rep.Limits, q)
		}
		out = append(out, rep)
	}
	for _, c := range d.DisabledCredentials {
		if strings.HasPrefix(c.Provider, "mcp_oauth") {
			continue // MCP server logins, not model subscriptions
		}
		reason := c.Cause
		if i := strings.IndexByte(reason, ':'); i >= 0 {
			reason = reason[:i] // the rest holds URLs, response bodies and stacks
		}
		out = append(out, protocol.QuotaReport{Source: "omp", Provider: c.Provider, Error: "credential disabled: " + reason})
	}
	return out, nil
}

// codex asks a short-lived Codex app-server for the login's rate limits.
func codex(ctx context.Context, bin string) ([]protocol.QuotaReport, error) {
	cmd := exec.CommandContext(ctx, bin, "app-server")
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	if home, err := os.UserHomeDir(); err == nil {
		cmd.Dir = home
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		_ = cmd.Wait()
	}()
	enc := json.NewEncoder(stdin)
	_ = enc.Encode(map[string]any{"id": 1, "method": "initialize", "params": map[string]any{"clientInfo": map[string]any{"name": "agentmgr-quota", "version": "1"}}})
	_ = enc.Encode(map[string]any{"method": "initialized"})
	_ = enc.Encode(map[string]any{"id": 2, "method": "account/rateLimits/read"})

	type reply struct {
		res json.RawMessage
		err error
	}
	got := make(chan reply, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
		for sc.Scan() {
			var m struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(sc.Bytes(), &m) != nil || m.Method != "" || string(m.ID) != "2" {
				continue
			}
			if m.Error != nil {
				got <- reply{err: errors.New("codex: " + m.Error.Message)}
			} else {
				got <- reply{res: m.Result}
			}
			return
		}
		got <- reply{err: errors.New("codex app-server exited without an answer")}
	}()
	select {
	case r := <-got:
		if r.err != nil {
			return nil, r.err
		}
		return parseCodex(r.res)
	case <-ctx.Done():
		return nil, fmt.Errorf("codex: %w", ctx.Err())
	}
}

type codexWindow struct {
	UsedPercent        float64 `json:"usedPercent"`
	WindowDurationMins int64   `json:"windowDurationMins"`
	ResetsAt           int64   `json:"resetsAt"`
}

func parseCodex(b []byte) ([]protocol.QuotaReport, error) {
	type limits struct {
		LimitID              string       `json:"limitId"`
		Primary              *codexWindow `json:"primary"`
		Secondary            *codexWindow `json:"secondary"`
		PlanType             string       `json:"planType"`
		RateLimitReachedType *string      `json:"rateLimitReachedType"`
	}
	var d struct {
		RateLimits *limits           `json:"rateLimits"`
		ByID       map[string]limits `json:"rateLimitsByLimitId"`
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return nil, fmt.Errorf("codex: unexpected rate limits: %w", err)
	}
	all := d.ByID
	if len(all) == 0 && d.RateLimits != nil {
		all = map[string]limits{d.RateLimits.LimitID: *d.RateLimits}
	}
	var out []protocol.QuotaReport
	for id, l := range all {
		rep := protocol.QuotaReport{Source: "codex", Provider: firstNonEmpty(id, "codex"), Plan: l.PlanType, LimitReached: l.RateLimitReachedType != nil}
		for _, w := range []*codexWindow{l.Primary, l.Secondary} {
			if w == nil {
				continue
			}
			q := protocol.QuotaLimit{Window: window(time.Duration(w.WindowDurationMins) * time.Minute), UsedPercent: round(w.UsedPercent)}
			if w.ResetsAt > 0 {
				t := time.Unix(w.ResetsAt, 0).UTC()
				q.ResetsAt = &t
			}
			rep.Limits = append(rep.Limits, q)
		}
		out = append(out, rep)
	}
	return out, nil
}

// window renders a duration as 5h or 7d.
func window(d time.Duration) string {
	switch {
	case d <= 0:
		return ""
	case d%(24*time.Hour) == 0:
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	case d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	default:
		return fmt.Sprintf("%dm", d/time.Minute)
	}
}

func round(f float64) float64 { return float64(int64(f*10+0.5)) / 10 }

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}
