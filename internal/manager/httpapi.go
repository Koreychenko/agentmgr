package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// NewHandler exposes the service over HTTP (served on a 0600 unix socket).
func NewHandler(svc *Service, log *slog.Logger) http.Handler {
	h := &api{svc: svc, log: log}
	mux := http.NewServeMux()
	h.schedulerRoutes(mux)
	mux.HandleFunc("POST /v1/sessions", jsonCmd(h, svc.StartSession))
	mux.HandleFunc("POST /v1/sessions/resume", jsonCmd(h, svc.StartSession))
	mux.HandleFunc("GET /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.ListSessions(r.Context(), r.URL.Query().Get("all") == "1")
		h.reply(w, v, err)
	})
	mux.HandleFunc("GET /v1/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.GetSession(r.Context(), r.PathValue("id"))
		h.reply(w, v, err)
	})
	mux.HandleFunc("POST /v1/messages", jsonCmd(h, svc.SendMessage))
	mux.HandleFunc("POST /v1/answers", jsonCmd(h, svc.AnswerQuestion))
	mux.HandleFunc("POST /v1/permissions", jsonCmd(h, svc.ResolvePermission))
	mux.HandleFunc("POST /v1/interrupts", jsonCmd(h, svc.InterruptRun))
	mux.HandleFunc("POST /v1/closures", jsonCmd(h, svc.CloseSession))
	mux.HandleFunc("GET /v1/runs/{id}/result", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.GetResult(r.Context(), r.PathValue("id"))
		h.reply(w, v, err)
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		v, err := svc.Events(r.Context(), after, limit)
		if v == nil {
			v = []protocol.Event{}
		}
		h.reply(w, v, err)
	})
	mux.HandleFunc("GET /v1/overview", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.Overview(r.Context())
		h.reply(w, v, err)
	})
	mux.HandleFunc("GET /v1/overview/stream", h.overviewStream)
	mux.HandleFunc("GET /v1/snapshot", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.Snapshot(r.Context())
		h.reply(w, v, err)
	})
	mux.HandleFunc("POST /v1/ack", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Sequence int64 `json:"sequence"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			h.reply(w, nil, protocol.Errorf(protocol.ErrInvalidArgument, "bad body: %v", err))
			return
		}
		h.reply(w, protocol.OK{OK: true}, svc.Ack(r.Context(), in.Sequence))
	})
	mux.HandleFunc("GET /v1/stream", h.stream)
	mux.HandleFunc("GET /v1/hosts", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.Hosts(r.Context())
		h.reply(w, v, err)
	})
	mux.HandleFunc("POST /v1/hosts/reload", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.ReloadHosts(r.Context())
		h.reply(w, v, err)
	})
	mux.HandleFunc("GET /v1/quota", func(w http.ResponseWriter, r *http.Request) {
		v, err := svc.Quota(r.Context(), r.URL.Query().Get("host"))
		h.reply(w, v, err)
	})
	// Manual takeover: privileged, on this 0600 socket only. The overview
	// listener and its viewers never reach these.
	mux.HandleFunc("POST /v1/handoff/take", jsonCmd(h, svc.TakeControl))
	mux.HandleFunc("POST /v1/handoff/return", jsonCmd(h, svc.ReturnControl))
	mux.HandleFunc("POST /v1/handoff/check", jsonCmd(h, svc.CheckControl))
	// Dismissing a card from the local panel: privileged like takeover; the
	// web overview and its stream stay read-only.
	mux.HandleFunc("POST /v1/sessions/dismiss", jsonCmd(h, svc.DismissSession))
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, r *http.Request) { h.reply(w, protocol.OK{OK: true}, nil) })
	return mux
}

type api struct {
	svc *Service
	log *slog.Logger
}

func jsonCmd[In, Out any](h *api, fn func(ctx context.Context, in In) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in In
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&in); err != nil {
			h.reply(w, nil, protocol.Errorf(protocol.ErrInvalidArgument, "bad request body: %v", err))
			return
		}
		out, err := fn(r.Context(), in)
		h.reply(w, out, err)
	}
}

func status(code protocol.ErrorCode) int {
	switch code {
	case protocol.ErrInvalidArgument, protocol.ErrHostUnknown:
		return http.StatusBadRequest
	case protocol.ErrSessionNotFound, protocol.ErrRunNotFound:
		return http.StatusNotFound
	case protocol.ErrQuestionClosed, protocol.ErrPermissionClosed, protocol.ErrCommandConflict,
		protocol.ErrSessionClosed, protocol.ErrBusy:
		return http.StatusConflict
	case protocol.ErrCapabilityUnsupported:
		return http.StatusUnprocessableEntity
	case protocol.ErrHostUnreachable:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

func (h *api) reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		code := protocol.CodeOf(err)
		msg := err.Error()
		if code == protocol.ErrInternal {
			diag := protocol.NewID("diag")
			h.log.Error("request failed", "diagnostic_id", diag, "err", err)
			msg = "internal error (diagnostic_id " + diag + ")"
		} else if pe, ok := err.(*protocol.Error); ok {
			msg = pe.Message
		}
		w.WriteHeader(status(code))
		_ = json.NewEncoder(w).Encode(map[string]any{"error": protocol.Error{Code: code, Message: msg}})
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

// stream serves the A2S SSE feed. The start cursor is Last-Event-ID, then
// ?after=, then the receiver's acked sequence. If events after the cursor were
// pruned, a non-persisted stream.gap event carrying a snapshot comes first.
func (h *api) stream(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	var after int64
	var err error
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		after, err = strconv.ParseInt(v, 10, 64)
	} else if v := r.URL.Query().Get("after"); v != "" {
		after, err = strconv.ParseInt(v, 10, 64)
	} else {
		after, err = h.svc.st.Acked(ctx)
	}
	if err != nil {
		http.Error(w, "bad cursor", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	oldest, _, err := h.svc.st.SequenceBounds(ctx)
	if err == nil && oldest > 0 && after < oldest-1 {
		snap, _ := h.svc.Snapshot(ctx)
		payload, _ := json.Marshal(map[string]any{"requested_after": after, "oldest_available": oldest, "snapshot": snap})
		gap := protocol.Event{SchemaVersion: protocol.SchemaVersion, EventID: protocol.NewID("gap"), Type: protocol.EvStreamGap,
			ObservedAt: time.Now().UTC(), RecordedAt: time.Now().UTC(), Reason: "cursor_expired", Payload: payload}
		writeSSE(w, gap, false)
		after = oldest - 1
	}
	flusher.Flush()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		changed := h.svc.Changed()
		evs, err := h.svc.st.EventsAfter(ctx, after, 200)
		if err != nil {
			h.log.Error("stream read", "err", err)
			return
		}
		for _, e := range evs {
			writeSSE(w, e, true)
			after = e.Sequence
		}
		flusher.Flush()
		if len(evs) == 200 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-ping.C:
			_, _ = fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func writeSSE(w http.ResponseWriter, e protocol.Event, withID bool) {
	b, _ := json.Marshal(e)
	if withID {
		_, _ = fmt.Fprintf(w, "id: %d\n", e.Sequence)
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Type, b)
}

// overviewStream serves the sanitized overview as SSE: a "snapshot" event
// first and on every change, and a "heartbeat" event while idle. It never
// reads or acknowledges the journal, so it cannot move the controller cursor.
func (h *api) overviewStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	err := h.svc.WatchOverview(r.Context(), func(v protocol.Overview) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", b)
		flusher.Flush()
		return err
	}, func(at time.Time) error {
		_, err := fmt.Fprintf(w, "event: heartbeat\ndata: {\"at\":%q}\n\n", at.Format(time.RFC3339Nano))
		flusher.Flush()
		return err
	})
	if err != nil && r.Context().Err() == nil {
		h.log.Warn("overview stream ended", "err", err)
	}
}
