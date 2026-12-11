package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
)

// ListenUnix creates the socket directory (0700) and listens with mode 0600.
// A stale socket file is removed only if nothing answers on it.
func ListenUnix(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
		_ = c.Close()
		return nil, fmt.Errorf("socket %s is already in use", path)
	}
	_ = os.Remove(path)
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}

// Serve accepts link connections until ctx ends.
func (s *Supervisor) Serve(ctx context.Context, l net.Listener) error {
	go func() {
		<-ctx.Done()
		_ = l.Close()
		s.killAll()
	}()
	for {
		c, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go s.ServeConn(ctx, c, c, c)
	}
}

// ServeConn runs the link protocol on one stream: greets with Hello, answers
// requests and, once the peer sends resume, streams journal events and heartbeats.
func (s *Supervisor) ServeConn(ctx context.Context, r io.Reader, w io.Writer, closer io.Closer) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn := link.NewConn(r, w, closer)
	defer conn.Close()

	s.mu.Lock()
	hello := link.Hello{Instance: s.instance, LastSeq: s.seq}
	s.mu.Unlock()
	if err := conn.SendHello(hello); err != nil {
		return
	}
	var startStream sync.Once
	handler := func(hctx context.Context, op string, body json.RawMessage) (any, error) {
		if op == link.OpResume {
			var in link.Resume
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			startStream.Do(func() { go s.stream(ctx, conn, in.After) })
			return hello, nil
		}
		return s.Handle(hctx, op, body)
	}
	err := conn.Serve(ctx, handler)
	if err != nil && !errors.Is(err, io.EOF) && ctx.Err() == nil {
		s.log.Debug("link closed", "err", err)
	}
}

func (s *Supervisor) stream(ctx context.Context, conn *link.Conn, after int64) {
	hb := time.NewTicker(s.cfg.Timeouts.Heartbeat.D())
	defer hb.Stop()
	cursor := after
	for {
		evs, next := s.eventsAfter(cursor)
		for _, ev := range evs {
			if err := conn.SendEvent(ev); err != nil {
				return
			}
			cursor = ev.HostSeq
		}
		select {
		case <-ctx.Done():
			return
		case <-conn.Done():
			return
		case <-next:
		case <-hb.C:
			if err := conn.SendHeartbeat(); err != nil {
				return
			}
		}
	}
}

// Attach bridges stdio to a supervisor socket (used as the ssh remote command).
func Attach(ctx context.Context, socket string, in io.Reader, out io.Writer) error {
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return fmt.Errorf("connect supervisor %s: %w", socket, err)
	}
	defer c.Close()
	errc := make(chan error, 2)
	go func() { _, err := io.Copy(c, in); errc <- err }()
	go func() { _, err := io.Copy(out, c); errc <- err }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// killAll terminates every worker process group. Workers do not outlive their
// supervisor; the manager reports them as crashed after reconnecting.
func (s *Supervisor) killAll() {
	s.mu.Lock()
	list := make([]*wstate, 0, len(s.workers))
	for _, ws := range s.workers {
		list = append(list, ws)
	}
	s.mu.Unlock()
	for _, ws := range list {
		ws.mu.Lock()
		w := ws.w
		ws.mu.Unlock()
		if w != nil {
			w.Kill(syscall.SIGTERM)
		}
	}
}
