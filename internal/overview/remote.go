package overview

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Remote reads a running `agentmgr overview` web listener: its sanitized
// /api/overview/stream (or /api/overview from an older one). It is how the
// panel on another machine follows a manager, through a private tunnel such as
// `ssh -L 8787:127.0.0.1:8787 host`. It needs no manager socket.
type Remote struct {
	base   string
	client *http.Client
	live   atomic.Bool
}

// Live reports whether the overview's last snapshot was pushed by its
// manager (false while it polls an older manager).
func (r *Remote) Live() bool { return r.live.Load() }

// NewRemote accepts the overview's base URL, e.g. http://127.0.0.1:8787.
func NewRemote(raw string) (*Remote, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || strings.Trim(u.Path, "/") != "" {
		return nil, errors.New("-url must be the overview's base URL, such as http://127.0.0.1:8787")
	}
	tr := &http.Transport{
		Proxy:               nil, // the target is a private tunnel or loopback; never an environment proxy
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 10 * time.Second,
	}
	return &Remote{base: u.Scheme + "://" + u.Host, client: &http.Client{Transport: tr}}, nil
}

// errRemoteStale ends a stream whose overview reports a lost manager, so the
// hub shows the snapshot as stale and reconnects.
var errRemoteStale = errors.New("the overview has lost its manager")

func (r *Remote) get(ctx context.Context, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, nil)
	if err != nil {
		return nil, err
	}
	return r.client.Do(req)
}

func (r *Remote) Overview(ctx context.Context) (protocol.Overview, error) {
	resp, err := r.get(ctx, "/api/overview")
	if err != nil {
		return protocol.Overview{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return protocol.Overview{}, fmt.Errorf("overview returned %s", resp.Status)
	}
	var v protocol.Overview
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&v); err != nil {
		return protocol.Overview{}, err
	}
	if v.Sessions == nil {
		v.Sessions = []protocol.OverviewSession{}
	}
	return v, nil
}

// OverviewStream maps the viewer stream back onto the Source contract. A
// snapshot is held until the status that follows it: a snapshot the overview
// itself marks as not current is never presented as fresh.
func (r *Remote) OverviewStream(ctx context.Context, snapshot func(protocol.Overview) error, heartbeat func(time.Time) error) error {
	resp, err := r.get(ctx, "/api/overview/stream")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return protocol.ErrOverviewStreamUnsupported
	case resp.StatusCode != http.StatusOK:
		return fmt.Errorf("overview stream returned %s", resp.Status)
	}
	var pending *protocol.Overview
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	var event string
	var data []string
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			body := []byte(strings.Join(data, "\n"))
			switch event {
			case "snapshot":
				var v protocol.Overview
				if err := json.Unmarshal(body, &v); err != nil {
					return fmt.Errorf("overview stream: bad snapshot: %w", err)
				}
				if v.Sessions == nil {
					v.Sessions = []protocol.OverviewSession{}
				}
				pending = &v
			case "status":
				var st Status
				if err := json.Unmarshal(body, &st); err != nil {
					return fmt.Errorf("overview stream: bad status: %w", err)
				}
				switch {
				case !st.Connected:
					return errRemoteStale
				case pending != nil:
					r.live.Store(st.Live)
					if err := snapshot(*pending); err != nil {
						return err
					}
					pending = nil
				case st.ConfirmedAt != nil:
					if err := heartbeat(*st.ConfirmedAt); err != nil {
						return err
					}
				}
			}
			event, data = "", data[:0]
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}
