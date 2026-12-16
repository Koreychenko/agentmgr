package manager

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Client talks to the manager's HTTP API over its unix socket.
type Client struct {
	http       *http.Client
	controller string
}

// NewClient creates a client for the socket at path.
func NewClient(socket string) *Client {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Client{http: &http.Client{Transport: tr}}
}

// WithController binds the MCP connection to the receiver's private capability.
// Never accept a controller selector in model-supplied arguments.
func (c *Client) WithController(token string) *Client {
	return &Client{http: c.http, controller: token}
}

// ErrManagerUnavailable is returned when the socket cannot be reached.
const ErrManagerUnavailable protocol.ErrorCode = "manager_unavailable"

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://agentmgr"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.controller != "" && strings.HasPrefix(path, "/v1/scheduler/") {
		req.Header.Set("Authorization", "Bearer "+c.controller)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return protocol.Errorf(ErrManagerUnavailable, "agentmgr manager is not reachable: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e struct {
			Error protocol.Error `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&e); err != nil || e.Error.Code == "" {
			return fmt.Errorf("manager returned %s", resp.Status)
		}
		return &e.Error
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Client) StartSession(ctx context.Context, in protocol.StartSessionRequest) (out protocol.StartSessionResponse, err error) {
	path := "/v1/sessions"
	if in.ResumeSessionID != "" {
		// Old managers ignore unknown JSON fields. Never silently start fresh.
		path += "/resume"
	}
	err = c.do(ctx, http.MethodPost, path, in, &out)
	return
}

func (c *Client) ListSessions(ctx context.Context, all bool) (out []protocol.SessionView, err error) {
	q := ""
	if all {
		q = "?all=1"
	}
	err = c.do(ctx, http.MethodGet, "/v1/sessions"+q, nil, &out)
	return
}

func (c *Client) GetSession(ctx context.Context, id string) (out protocol.SessionView, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/sessions/"+url.PathEscape(id), nil, &out)
	return
}

func (c *Client) SendMessage(ctx context.Context, in protocol.SendMessageRequest) (out protocol.SendMessageResponse, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/messages", in, &out)
	return
}

func (c *Client) AnswerQuestion(ctx context.Context, in protocol.AnswerQuestionRequest) (out protocol.OK, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/answers", in, &out)
	return
}

func (c *Client) ResolvePermission(ctx context.Context, in protocol.ResolvePermissionRequest) (out protocol.OK, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/permissions", in, &out)
	return
}

func (c *Client) InterruptRun(ctx context.Context, in protocol.InterruptRunRequest) (out protocol.OK, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/interrupts", in, &out)
	return
}

func (c *Client) CloseSession(ctx context.Context, in protocol.CloseSessionRequest) (out protocol.OK, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/closures", in, &out)
	return
}

func (c *Client) GetResult(ctx context.Context, runID string) (out protocol.ResultView, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/runs/"+url.PathEscape(runID)+"/result", nil, &out)
	return
}

func (c *Client) Events(ctx context.Context, after int64, limit int) (out []protocol.Event, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/events?after="+strconv.FormatInt(after, 10)+"&limit="+strconv.Itoa(limit), nil, &out)
	return
}

func (c *Client) Hosts(ctx context.Context) (out protocol.HostsView, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/hosts", nil, &out)
	return
}

func (c *Client) ReloadHosts(ctx context.Context) (out protocol.HostsReload, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/hosts/reload", nil, &out)
	return
}

func (c *Client) Quota(ctx context.Context, host string) (out protocol.QuotaView, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/quota?host="+url.QueryEscape(host), nil, &out)
	return
}

// TakeControl, ReturnControl and CheckControl drive a manual takeover.
func (c *Client) TakeControl(ctx context.Context, id string) (out protocol.HandoffResponse, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/handoff/take", protocol.HandoffRequest{SessionID: id}, &out)
	return
}

func (c *Client) ReturnControl(ctx context.Context, id string) (out protocol.HandoffResponse, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/handoff/return", protocol.HandoffRequest{SessionID: id}, &out)
	return
}

func (c *Client) CheckControl(ctx context.Context, id string) (out protocol.HandoffResponse, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/handoff/check", protocol.HandoffRequest{SessionID: id}, &out)
	return
}

// DismissSession closes an idle session's worker (waiting for its exit) or
// confirms a closed one has none, and hides it from the overview.
func (c *Client) DismissSession(ctx context.Context, id string) (out protocol.DismissResponse, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/sessions/dismiss", protocol.DismissRequest{SessionID: id}, &out)
	return
}

func (c *Client) Overview(ctx context.Context) (out protocol.Overview, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/overview", nil, &out)
	return
}

func (c *Client) Snapshot(ctx context.Context) (out protocol.Snapshot, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/snapshot", nil, &out)
	return
}

// Ack acknowledges delivery of every event up to seq to the controller.
func (c *Client) Ack(ctx context.Context, seq int64) error {
	return c.do(ctx, http.MethodPost, "/v1/ack", map[string]int64{"sequence": seq}, nil)
}

// Stream follows the event feed, calling fn for each event in order. With
// after < 0 the manager starts after the controller's acknowledged cursor.
// It returns when the stream ends, ctx is done or fn fails.
func (c *Client) Stream(ctx context.Context, after int64, fn func(protocol.Event) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://agentmgr/v1/stream", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if after >= 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(after, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return protocol.Errorf(ErrManagerUnavailable, "agentmgr manager is not reachable: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream: manager returned %s", resp.Status)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	var data []string
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if len(data) > 0 {
				var ev protocol.Event
				if err := json.Unmarshal([]byte(strings.Join(data, "\n")), &ev); err == nil {
					if err := fn(ev); err != nil {
						return err
					}
				}
				data = data[:0]
			}
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

// OverviewStream follows the sanitized overview stream. Every payload is
// decoded into protocol.Overview, so fields outside that contract are dropped.
// It returns when the stream ends (io.ErrUnexpectedEOF), ctx is done or a
// callback fails.
func (c *Client) OverviewStream(ctx context.Context, snapshot func(protocol.Overview) error, heartbeat func(time.Time) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://agentmgr/v1/overview/stream", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.http.Do(req)
	if err != nil {
		return protocol.Errorf(ErrManagerUnavailable, "agentmgr manager is not reachable: %v", err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
		return protocol.ErrOverviewStreamUnsupported
	case resp.StatusCode != http.StatusOK:
		return fmt.Errorf("overview stream: manager returned %s", resp.Status)
	}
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
				if err := snapshot(v); err != nil {
					return err
				}
			case "heartbeat":
				var hb struct {
					At time.Time `json:"at"`
				}
				_ = json.Unmarshal(body, &hb)
				if err := heartbeat(hb.At); err != nil {
					return err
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
