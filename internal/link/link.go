// Package link implements the JSONL protocol spoken between the manager and a
// host supervisor (and between worker-tools and the supervisor). A Conn is
// symmetric: either side may issue requests, and the supervisor additionally
// pushes events and heartbeats.
package link

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// MaxLine bounds a single frame.
const MaxLine = 4 << 20

// Operations.
const (
	OpStart         = "start"
	OpResumeWorker  = "resume_worker"
	OpSend          = "send"
	OpAnswer        = "answer"
	OpPermission    = "permission"
	OpInterrupt     = "interrupt"
	OpClose         = "close"
	OpSnapshot      = "snapshot"
	OpResume        = "resume"
	OpAck           = "ack"
	OpWorkerRequest = "worker_request"
	OpPing          = "ping"
	OpQuota         = "quota"

	// Session handoff (manager → supervisor).
	OpRelease       = "handoff_release" // stop an idle worker for a handoff
	OpCloseIdle     = "close_idle"      // stop an idle worker; refused while it works
	OpHandoffExpect = "handoff_expect"  // authorize one terminal launch
	OpHandoffStatus = "handoff_status"  // what owns a native session on this host
	OpHandoffRevoke = "handoff_revoke"  // withdraw an unused launch authorization
	// Session handoff (launcher → supervisor).
	OpHandoffRegister = "handoff_register"
	OpHandoffUpdate   = "handoff_update"
)

// Request bodies.

type StartWorker struct {
	ResumeSessionID string             `json:"resume_session_id,omitempty"`
	SessionID       string             `json:"session_id"`
	RunID           string             `json:"run_id"`
	AgentType       protocol.AgentType `json:"agent_type"`
	Cwd             string             `json:"cwd"`
	Prompt          string             `json:"prompt"`
	// Generation, if set, is the worker generation chosen by the manager
	// (used when a worker returns after a handoff, so that events of the
	// previous worker are recognizably older). An empty Prompt is allowed
	// only then: the worker resumes and waits without starting a turn.
	Generation int64 `json:"generation,omitempty"`
}

// HandoffExpect authorizes one launcher (LaunchID) to run the interactive
// CLI for a session whose worker has exited.
type HandoffExpect struct {
	SessionID string             `json:"session_id"`
	LaunchID  string             `json:"launch_id"`
	AgentType protocol.AgentType `json:"agent_type"`
	NativeID  string             `json:"native_id"`
	Cwd       string             `json:"cwd"`
	// TTLMillis bounds how long the authorization waits for its launcher.
	TTLMillis int64 `json:"ttl_ms,omitempty"`
}

// HandoffRevoke withdraws launch LaunchID if no launcher registered for it.
// It fails with busy when one already did.
type HandoffRevoke struct {
	SessionID string `json:"session_id"`
	LaunchID  string `json:"launch_id"`
}

// HandoffQuery asks what owns a native session on the host.
type HandoffQuery struct {
	SessionID string `json:"session_id"`
	NativeID  string `json:"native_id"`
}

// HandoffStatus is the host's view of a session for handoff reconciliation.
type HandoffStatus struct {
	Instance      string `json:"instance"`
	Worker        bool   `json:"worker"`
	WorkerGen     int64  `json:"worker_gen,omitempty"`
	WorkerClosing bool   `json:"worker_closing,omitempty"`
	WorkerReady   bool   `json:"worker_ready,omitempty"`
	WorkerNative  string `json:"worker_native,omitempty"` // native session the ready worker reported
	// LaunchID and CLIPID describe a launcher the supervisor tracks.
	LaunchID string `json:"launch_id,omitempty"`
	CLIPID   int    `json:"cli_pid,omitempty"`
	Expected string `json:"expected,omitempty"` // an authorized launch not yet registered
	// Procs are other processes of this user whose arguments name the
	// native session (e.g. a CLI started by hand), excluding the worker and
	// the tracked launcher and CLI.
	Procs []int `json:"procs,omitempty"`
}

// HandoffRegister is sent by the launcher before it starts the CLI (PID 0),
// or with the CLI's PID to re-attach after the supervisor restarted.
type HandoffRegister struct {
	SessionID   string `json:"session_id"`
	LaunchID    string `json:"launch_id"`
	NativeID    string `json:"native_id"`
	LauncherPID int    `json:"launcher_pid"`
	CLIPID      int    `json:"cli_pid,omitempty"`
}

// HandoffGo tells the launcher how to run the CLI as the supervisor would:
// the binary it resolves and the environment that selects the same profile.
type HandoffGo struct {
	Binary string   `json:"binary"`
	Args   []string `json:"args,omitempty"`
	Env    []string `json:"env,omitempty"`
}

// HandoffUpdate reports the CLI's PID once started, then its exit.
type HandoffUpdate struct {
	SessionID string `json:"session_id"`
	LaunchID  string `json:"launch_id"`
	CLIPID    int    `json:"cli_pid,omitempty"`
	Exited    bool   `json:"exited,omitempty"`
	ExitCode  *int   `json:"exit_code,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

type SendInput struct {
	SessionID string                  `json:"session_id"`
	RunID     string                  `json:"run_id"`
	Text      string                  `json:"text"`
	Delivery  protocol.DeliveryPolicy `json:"delivery"`
}

type AnswerInput struct {
	SessionID  string `json:"session_id"`
	QuestionID string `json:"question_id"`
	Answer     string `json:"answer"`
}

type PermissionInput struct {
	SessionID    string `json:"session_id"`
	PermissionID string `json:"permission_id"`
	Allow        bool   `json:"allow"`
	Message      string `json:"message,omitempty"`
	Option       string `json:"option,omitempty"` // chosen permission option id; empty: one-time
}

type SessionRef struct {
	SessionID string `json:"session_id"`
}

type Resume struct {
	After int64 `json:"after"`
}

type Ack struct {
	Seq int64 `json:"seq"`
}

// Hello is the first frame a supervisor sends on a new connection.
type Hello struct {
	Instance string `json:"instance"`
	LastSeq  int64  `json:"last_seq"`
}

// WorkerSnapshot describes a live worker known to the supervisor.
type WorkerSnapshot struct {
	SessionID  string            `json:"session_id"`
	Generation int64             `json:"generation"`
	PID        int               `json:"pid"`
	Alive      bool              `json:"alive"`
	Run        protocol.RunState `json:"run"`
	RunID      string            `json:"run_id,omitempty"`
}

type Snapshot struct {
	Instance string           `json:"instance"`
	LastSeq  int64            `json:"last_seq"`
	Workers  []WorkerSnapshot `json:"workers"`
}

// WorkerRequest is sent by worker-tools (inside a Claude worker) to the supervisor.
type WorkerRequest struct {
	SessionID string          `json:"session_id"`
	Kind      string          `json:"kind"` // question | permission | task_complete
	Text      string          `json:"text,omitempty"`
	Options   []string        `json:"options,omitempty"`
	Action    string          `json:"action,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	// PermissionOptions carries the agent's native permission suggestions
	// for a permission request (see protocol.PermissionPayload).
	PermissionOptions []protocol.PermissionOption `json:"permission_options,omitempty"`
}

type WorkerReply struct {
	Text    string `json:"text,omitempty"`
	Allow   bool   `json:"allow,omitempty"`
	Message string `json:"message,omitempty"`
	// UpdatedPermissions holds the chosen native permission update(s),
	// verbatim, as a JSON array; empty for a one-time decision.
	UpdatedPermissions json.RawMessage `json:"updated_permissions,omitempty"`
}

// HostEvent is an event observed by a supervisor, numbered per supervisor instance.
type HostEvent struct {
	HostSeq    int64              `json:"host_seq"`
	SessionID  string             `json:"session_id"`
	RunID      string             `json:"run_id,omitempty"`
	Generation int64              `json:"generation"`
	Type       protocol.EventType `json:"type"`
	ObservedAt time.Time          `json:"observed_at"`
	Reason     string             `json:"reason,omitempty"`
	Payload    json.RawMessage    `json:"payload,omitempty"`
}

type frame struct {
	T     string          `json:"t"`
	ID    int64           `json:"id,omitempty"`
	Op    string          `json:"op,omitempty"`
	Body  json.RawMessage `json:"body,omitempty"`
	Error *protocol.Error `json:"error,omitempty"`
}

// Handler serves requests arriving on a Conn.
type Handler func(ctx context.Context, op string, body json.RawMessage) (any, error)

// Conn is one bidirectional JSONL connection.
type Conn struct {
	r       *bufio.Reader
	w       io.Writer
	closer  io.Closer
	wmu     sync.Mutex
	mu      sync.Mutex
	nextID  int64
	pending map[int64]chan frame
	done    chan struct{}
	err     error

	OnEvent     func(HostEvent)
	OnHello     func(Hello)
	OnHeartbeat func()
}

// NewConn wraps a stream. closer may be nil.
func NewConn(r io.Reader, w io.Writer, closer io.Closer) *Conn {
	return &Conn{
		r:       bufio.NewReaderSize(r, 64<<10),
		w:       w,
		closer:  closer,
		pending: make(map[int64]chan frame),
		done:    make(chan struct{}),
	}
}

// Done is closed when the connection's read loop has ended.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err returns the error that ended the read loop.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Close closes the underlying stream.
func (c *Conn) Close() error {
	if c.closer != nil {
		return c.closer.Close()
	}
	return nil
}

func (c *Conn) write(f frame) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err = c.w.Write(b)
	return err
}

// SendEvent pushes a host event.
func (c *Conn) SendEvent(ev HostEvent) error {
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return c.write(frame{T: "evt", Body: b})
}

// SendHello sends the supervisor greeting.
func (c *Conn) SendHello(h Hello) error {
	b, _ := json.Marshal(h)
	return c.write(frame{T: "hello", Body: b})
}

// SendHeartbeat sends a liveness frame.
func (c *Conn) SendHeartbeat() error { return c.write(frame{T: "hb"}) }

// Call issues a request and decodes the response body into out (may be nil).
func (c *Conn) Call(ctx context.Context, op string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	ch := make(chan frame, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return fmt.Errorf("link closed: %w", c.err)
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()
	if err := c.write(frame{T: "req", ID: id, Op: op, Body: b}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return fmt.Errorf("link closed: %w", c.Err())
	case f := <-ch:
		if f.Error != nil {
			return f.Error
		}
		if out != nil && len(f.Body) > 0 {
			return json.Unmarshal(f.Body, out)
		}
		return nil
	}
}

// Serve runs the read loop until the stream ends. Requests are handled
// concurrently by h (h may be nil on a pure client).
func (c *Conn) Serve(ctx context.Context, h Handler) error {
	defer close(c.done)
	for {
		line, err := readLine(c.r)
		if err != nil {
			c.mu.Lock()
			c.err = err
			c.mu.Unlock()
			return err
		}
		if len(line) == 0 {
			continue
		}
		var f frame
		if err := json.Unmarshal(line, &f); err != nil {
			continue // tolerate garbage lines
		}
		switch f.T {
		case "res":
			c.mu.Lock()
			ch := c.pending[f.ID]
			c.mu.Unlock()
			if ch != nil {
				ch <- f
			}
		case "req":
			go c.handle(ctx, h, f)
		case "evt":
			var ev HostEvent
			if json.Unmarshal(f.Body, &ev) == nil && c.OnEvent != nil {
				c.OnEvent(ev)
			}
		case "hello":
			var hl Hello
			if json.Unmarshal(f.Body, &hl) == nil && c.OnHello != nil {
				c.OnHello(hl)
			}
		case "hb":
			if c.OnHeartbeat != nil {
				c.OnHeartbeat()
			}
		}
	}
}

func (c *Conn) handle(ctx context.Context, h Handler, f frame) {
	resp := frame{T: "res", ID: f.ID}
	if h == nil {
		resp.Error = protocol.Errorf(protocol.ErrInvalidArgument, "no handler")
	} else {
		out, err := h(ctx, f.Op, f.Body)
		if err != nil {
			var pe *protocol.Error
			if errors.As(err, &pe) {
				resp.Error = pe
			} else {
				resp.Error = &protocol.Error{Code: protocol.ErrInternal, Message: err.Error()}
			}
		} else if out != nil {
			resp.Body, _ = json.Marshal(out)
		}
	}
	_ = c.write(resp)
}

// ErrLineTooLong is returned for frames above MaxLine.
var ErrLineTooLong = errors.New("frame exceeds max line size")

func readLine(r *bufio.Reader) ([]byte, error) {
	var buf []byte
	for {
		chunk, isPrefix, err := r.ReadLine()
		if err != nil {
			return nil, err
		}
		buf = append(buf, chunk...)
		if len(buf) > MaxLine {
			return nil, ErrLineTooLong
		}
		if !isPrefix {
			return buf, nil
		}
	}
}

// ScanJSONL reads newline-delimited records, skipping (and reporting via
// onBad) records above max bytes instead of failing the stream.
func ScanJSONL(r io.Reader, max int, fn func([]byte), onBad func(error)) error {
	br := bufio.NewReaderSize(r, 64<<10)
	for {
		var buf []byte
		tooLong := false
		for {
			chunk, isPrefix, err := br.ReadLine()
			if err != nil {
				return err
			}
			if !tooLong {
				buf = append(buf, chunk...)
				if len(buf) > max {
					tooLong = true
					buf = nil
				}
			}
			if !isPrefix {
				break
			}
		}
		if tooLong {
			if onBad != nil {
				onBad(ErrLineTooLong)
			}
			continue
		}
		if len(buf) > 0 {
			fn(buf)
		}
	}
}
