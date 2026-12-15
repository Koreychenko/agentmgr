package overview

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Source is the overview's only manager capability: typed, sanitized,
// read-only snapshots. No request is ever forwarded to the manager socket.
type Source interface {
	Overview(ctx context.Context) (protocol.Overview, error)
	OverviewStream(ctx context.Context, snapshot func(protocol.Overview) error, heartbeat func(time.Time) error) error
}

// Status tells viewers whether the last snapshot is known to be current.
type Status struct {
	// Connected is true once a fresh snapshot arrived on the current manager
	// connection. While false, a previous snapshot is stale.
	Connected bool `json:"connected"`
	// Live is true when the manager pushes changes; false while polling a
	// manager that predates the overview stream.
	Live bool `json:"live"`
	// ConfirmedAt is when the manager last confirmed the snapshot is current.
	ConfirmedAt *time.Time `json:"confirmed_at,omitempty"`
}

// Hub follows the manager once and fans the sanitized snapshot out to any
// number of viewers (browser streams, the native panel).
type Hub struct {
	// upstreamSilence is how long a connected manager stream may stay
	// silent (it sends a heartbeat every 15s) before it is treated as lost.
	upstreamSilence time.Duration
	// pollInterval is used only with a manager that predates the stream.
	pollInterval time.Duration
	// heartbeat keeps idle viewer connections and their liveness alive.
	heartbeat    time.Duration
	reconnectMax time.Duration

	mu       sync.Mutex
	snapshot *protocol.Overview
	status   Status
	failed   bool
	received time.Time // local (monotonic) time of status.ConfirmedAt
	snapVer  uint64
	statVer  uint64
	changed  chan struct{}
}

func NewHub() *Hub {
	return &Hub{upstreamSilence: 45 * time.Second, pollInterval: 10 * time.Second, heartbeat: 15 * time.Second,
		reconnectMax: 5 * time.Second, changed: make(chan struct{})}
}

func (h *Hub) broadcastLocked() {
	close(h.changed)
	h.changed = make(chan struct{})
}

func (h *Hub) setSnapshot(v protocol.Overview, live bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshot = &v
	h.snapVer++
	at := v.SnapshotAt
	h.status = Status{Connected: true, Live: live, ConfirmedAt: &at}
	h.received = time.Now()
	h.statVer++
	h.broadcastLocked()
}

// polled records a polled snapshot; one that shows nothing new only
// confirms the current one, so viewers don't get it again.
func (h *Hub) polled(v protocol.Overview) {
	h.mu.Lock()
	same := h.status.Connected && h.snapshot != nil && protocol.SameOverview(*h.snapshot, v)
	h.mu.Unlock()
	if same {
		h.confirm(v.SnapshotAt)
		return
	}
	h.setSnapshot(v, false)
}

func (h *Hub) confirm(at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.status.Connected {
		return // only a fresh snapshot makes a connection current again
	}
	h.status.ConfirmedAt = &at
	h.received = time.Now()
	h.statVer++
	h.broadcastLocked()
}

func (h *Hub) disconnect() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.status.Connected && h.statVer != 0 {
		return
	}
	h.status.Connected = false
	h.failed = true
	h.statVer++
	h.broadcastLocked()
}

func (h *Hub) view() (snap *protocol.Overview, st Status, snapVer, statVer uint64, changed <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snapshot, h.status, h.snapVer, h.statVer, h.changed
}

// Current returns the latest snapshot (nil before the first), the status,
// whether any connection attempt has failed, and a channel closed on the
// next change. Taking them together means no change can be missed.
func (h *Hub) Current() (snap *protocol.Overview, st Status, failed bool, changed <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snapshot, h.status, h.failed, h.changed
}

// ServerNow estimates the manager's clock from its last confirmation, so
// relative ages don't depend on a viewer machine's clock.
func (h *Hub) ServerNow() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.status.ConfirmedAt == nil {
		return time.Now()
	}
	return h.status.ConfirmedAt.Add(time.Since(h.received))
}

// Run follows src until ctx ends, reconnecting with backoff. On disconnect
// the last snapshot is kept but marked not current until a fresh one arrives.
func (h *Hub) Run(ctx context.Context, src Source) {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		err := h.follow(ctx, src)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, protocol.ErrOverviewStreamUnsupported) {
			pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			v, err := src.Overview(pctx)
			cancel()
			if err == nil {
				h.polled(v)
			} else {
				h.disconnect()
			}
			sleep(ctx, h.pollInterval) // then try the stream again: the manager may have been upgraded
			continue
		}
		h.disconnect()
		if time.Since(started) > time.Minute {
			backoff = 250 * time.Millisecond
		}
		sleep(ctx, backoff)
		backoff = min(backoff*2, h.reconnectMax)
	}
}

// follow runs one manager stream, ending it if the manager goes silent.
func (h *Hub) follow(ctx context.Context, src Source) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errSilent := errors.New("overview stream went silent")
	watchdog := time.AfterFunc(h.upstreamSilence, func() { cancel(errSilent) })
	defer watchdog.Stop()
	live, _ := src.(interface{ Live() bool }) // a Remote relays whether its overview is live
	err := src.OverviewStream(ctx, func(v protocol.Overview) error {
		watchdog.Reset(h.upstreamSilence)
		h.setSnapshot(v, live == nil || live.Live())
		return nil
	}, func(at time.Time) error {
		watchdog.Reset(h.upstreamSilence)
		h.confirm(at)
		return nil
	})
	if cause := context.Cause(ctx); errors.Is(cause, errSilent) {
		return cause
	}
	return err
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// WriteStream writes the hub state to one viewer as SSE: the latest snapshot
// (if any) and status first, then every new snapshot and status change, and a
// status heartbeat while idle. A viewer joining mid-outage receives the old
// snapshot together with connected=false, so it can show it as stale.
// flush is called after each event; it returns on ctx end or a write error.
func (h *Hub) WriteStream(ctx context.Context, w io.Writer, flush func() error) error {
	var sentSnap, sentStat uint64
	first := true
	beat := time.NewTicker(h.heartbeat)
	defer beat.Stop()
	for {
		snap, st, snapVer, statVer, changed := h.view()
		wrote := false
		if snap != nil && snapVer != sentSnap {
			if err := writeEvent(w, "snapshot", snap); err != nil {
				return err
			}
			sentSnap, wrote = snapVer, true
		}
		if first || statVer != sentStat || wrote {
			if err := writeEvent(w, "status", st); err != nil {
				return err
			}
			sentStat, wrote, first = statVer, true, false
		}
		if wrote {
			if err := flush(); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		case <-beat.C:
			if err := writeEvent(w, "status", st); err != nil {
				return err
			}
			if err := flush(); err != nil {
				return err
			}
		}
	}
}

func writeEvent(w io.Writer, name string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, b)
	return err
}
