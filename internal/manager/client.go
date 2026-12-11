package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Client talks to the manager's HTTP API over its unix socket.
type Client struct {
	http *http.Client
}

// NewClient creates a client for the socket at path.
func NewClient(socket string) *Client {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &Client{http: &http.Client{Transport: tr}}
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
	err = c.do(ctx, http.MethodPost, "/v1/sessions", in, &out)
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

func (c *Client) Snapshot(ctx context.Context) (out protocol.Snapshot, err error) {
	err = c.do(ctx, http.MethodGet, "/v1/snapshot", nil, &out)
	return
}
