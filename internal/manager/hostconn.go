package manager

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// HostConn keeps a link to one supervisor alive and feeds its events into the service.
type HostConn struct {
	name string
	hc   config.Host
	cfg  config.Config
	svc  *Service
	log  *slog.Logger

	mu       sync.Mutex
	conn     *link.Conn
	lastSeen time.Time
	lost     bool
}

// NewHostConn creates a host connection; call Run to start it.
func NewHostConn(name string, hc config.Host, cfg config.Config, svc *Service, log *slog.Logger) *HostConn {
	return &HostConn{name: name, hc: hc, cfg: cfg, svc: svc, log: log.With("host", name), lastSeen: time.Now()}
}

// Call implements HostLink. Without a live link it fails fast with host_unreachable.
func (h *HostConn) Call(ctx context.Context, op string, body, out any) error {
	h.mu.Lock()
	c := h.conn
	h.mu.Unlock()
	if c == nil {
		return protocol.Errorf(protocol.ErrHostUnreachable, "host %s is not connected", h.name)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err := c.Call(ctx, op, body, out)
	if err != nil && protocol.CodeOf(err) == protocol.ErrInternal {
		select {
		case <-c.Done():
			return protocol.Errorf(protocol.ErrHostUnreachable, "host %s link dropped: %v", h.name, err)
		default:
		}
	}
	return err
}

func (h *HostConn) dial(ctx context.Context) (io.Reader, io.Writer, io.Closer, error) {
	argv := h.hc.Command
	if len(argv) == 0 && h.hc.Kind == "ssh" {
		argv = []string{"ssh", "-T", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3",
			h.hc.SSHTarget, h.hc.RemoteBinary, "supervisor", "attach"}
		if h.hc.RemoteConfig != "" {
			argv = append(argv, "-config", h.hc.RemoteConfig)
		}
	}
	if len(argv) == 0 { // local embedded supervisor
		var d net.Dialer
		c, err := d.DialContext(ctx, "unix", h.cfg.SupervisorSocket)
		if err != nil {
			return nil, nil, nil, err
		}
		return c, c, c, nil
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, nil, err
	}
	waited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(waited) }()
	var once sync.Once
	closer := closerFunc(func() error {
		once.Do(func() {
			_ = stdin.Close()
			_ = cmd.Process.Kill()
		})
		<-waited
		return nil
	})
	return stdout, stdin, closer, nil
}

// LaunchCommand returns the local command that runs agentmgr with args on
// this host: the agentmgr binary itself for the local host, or ssh with a
// terminal for a remote one. The launcher then runs on the worker's host,
// as the same user, beside the supervisor that confirms its CLI's exit.
func (h *HostConn) LaunchCommand(args []string) ([]string, error) {
	switch {
	case len(h.hc.Command) > 0:
		return nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "host %s uses a custom transport command; manual takeover is not available", h.name)
	case h.hc.Kind == "ssh":
		remote := []string{h.hc.RemoteBinary, args[0]}
		if h.hc.RemoteConfig != "" {
			remote = append(remote, "-config", h.hc.RemoteConfig)
		}
		remote = append(remote, args[1:]...)
		quoted := make([]string, len(remote))
		for i, a := range remote {
			quoted[i] = shellQuote(a)
		}
		return []string{"ssh", "-t", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3", h.hc.SSHTarget, strings.Join(quoted, " ")}, nil
	}
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	out := []string{self, args[0]}
	if h.svc.cfgPath != "" {
		out = append(out, "-config", h.svc.cfgPath)
	}
	return append(out, args[1:]...), nil
}

// shellQuote quotes s as one POSIX shell word (for the remote ssh command).
func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// Run maintains the connection until ctx ends.
func (h *HostConn) Run(ctx context.Context) {
	backoff := 250 * time.Millisecond
	go h.watchLoss(ctx)
	for ctx.Err() == nil {
		start := time.Now()
		err := h.session(ctx)
		if ctx.Err() != nil {
			return
		}
		h.log.Warn("supervisor link down", "err", err)
		if time.Since(start) > time.Minute {
			backoff = 250 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, h.cfg.Timeouts.ReconnectMax.D())
	}
}

// watchLoss reports unreachability once the link has been silent past HostLoss.
func (h *HostConn) watchLoss(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		h.mu.Lock()
		silent := time.Since(h.lastSeen)
		report := !h.lost && silent > h.cfg.Timeouts.HostLoss.D()
		if report {
			h.lost = true
		}
		c, since := h.conn, h.lastSeen
		h.mu.Unlock()
		if report {
			h.svc.stateChanged()
			h.log.Warn("host unreachable", "silent", silent.Round(time.Second))
			if c != nil {
				_ = c.Close() // force reconnect
			}
			if err := h.svc.HostLost(ctx, h.name, since); err != nil {
				h.log.Error("record host loss", "err", err)
			}
		}
	}
}

// Status reports the host's configuration and link state.
func (h *HostConn) Status() protocol.HostView {
	h.mu.Lock()
	defer h.mu.Unlock()
	v := protocol.HostView{Name: h.name, Kind: h.hc.Kind, SSHTarget: h.hc.SSHTarget, Connected: h.conn != nil && !h.lost}
	if h.hc.Kind != "local" {
		t := h.lastSeen.UTC()
		v.LastContactAt = &t
	}
	return v
}

func (h *HostConn) seen() {
	h.mu.Lock()
	h.lastSeen = time.Now()
	h.mu.Unlock()
}

func (h *HostConn) session(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r, w, closer, err := h.dial(ctx)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	conn := link.NewConn(r, w, closer)
	defer conn.Close()

	hello := make(chan link.Hello, 1)
	events := make(chan link.HostEvent, 1024)
	conn.OnHello = func(hl link.Hello) { h.seen(); hello <- hl }
	conn.OnHeartbeat = h.seen
	conn.OnEvent = func(ev link.HostEvent) { h.seen(); events <- ev }
	serveErr := make(chan error, 1)
	go func() { serveErr <- conn.Serve(ctx, nil) }()

	var hl link.Hello
	select {
	case hl = <-hello:
	case err := <-serveErr:
		return fmt.Errorf("before hello: %w", err)
	case <-time.After(30 * time.Second):
		return fmt.Errorf("no hello from supervisor")
	}

	instance, seq, err := h.svc.st.HostCursor(ctx, h.name)
	if err != nil {
		return err
	}
	sameInstance := instance == hl.Instance
	if !sameInstance {
		if err := h.svc.st.SetHostInstance(ctx, h.name, hl.Instance); err != nil {
			return err
		}
		seq = 0
	}
	h.mu.Lock()
	h.conn = conn
	h.mu.Unlock()
	h.svc.stateChanged()
	defer func() {
		h.mu.Lock()
		h.conn = nil
		h.mu.Unlock()
		h.svc.stateChanged()
	}()

	var snap link.Snapshot
	if err := conn.Call(ctx, link.OpSnapshot, nil, &snap); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	if err := conn.Call(ctx, link.OpResume, link.Resume{After: seq}, nil); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	h.log.Info("supervisor connected", "instance", hl.Instance, "resume_after", seq, "same_instance", sameInstance, "workers", len(snap.Workers))

	// Apply backlog before reconciling so that exits recorded during the outage win.
	var applied atomic.Int64
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-events:
				if err := h.svc.ApplyHostEvent(ctx, h.name, hl.Instance, ev); err != nil {
					h.log.Error("apply host event", "seq", ev.HostSeq, "err", err)
					cancel()
					return
				}
				applied.Store(ev.HostSeq)
			}
		}
	}()
	// The manager probes the link at its own cadence, independent of the
	// remote supervisor's heartbeat setting.
	go func() {
		t := time.NewTicker(h.cfg.Timeouts.Heartbeat.D())
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			pctx, pcancel := context.WithTimeout(ctx, h.cfg.Timeouts.HostLoss.D())
			if conn.Call(pctx, link.OpPing, nil, nil) == nil {
				h.seen()
			}
			pcancel()
		}
	}()
	// Acks are periodic and asynchronous so they never wait on the read loop
	// that is feeding the events channel.
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		var sent int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			if v := applied.Load(); v > sent {
				if conn.Call(ctx, link.OpAck, link.Ack{Seq: v}, nil) == nil {
					sent = v
				}
			}
		}
	}()
	// Reconcile only once the backlog up to the snapshot is applied, so that
	// state recorded before it (e.g. background work that ended during the
	// outage) is never shown as current in between.
	deadline := time.After(10 * time.Second)
	tick := 200 * time.Millisecond // let the immediate backlog drain first
	for {
		select {
		case err := <-serveErr:
			return err // the link died before it caught up: still lost
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			h.log.Warn("host backlog not applied within 10s; reconciling anyway", "applied", applied.Load(), "snapshot_seq", snap.LastSeq)
		case <-time.After(tick):
			if max(applied.Load(), seq) < snap.LastSeq {
				tick = 20 * time.Millisecond
				continue
			}
		}
		break
	}
	h.mu.Lock()
	h.lost = false
	h.mu.Unlock()
	h.svc.stateChanged()
	if err := h.svc.HostRestored(ctx, h.name, snap, sameInstance); err != nil {
		h.log.Error("reconcile host", "err", err)
	}

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
