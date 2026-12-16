package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// RunScheduler materializes occurrences independently of controller presence.
// A pending row is the queue; only an idle receiver can request a grant.
func (s *Service) RunScheduler(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := s.st.AdvanceSchedules(ctx, time.Now()); err != nil && ctx.Err() == nil {
			s.log.Error("advance schedules", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// The manager socket is already user-private. Within that boundary the OMP
// adapter supplies a session capability out of band to the MCP connection.
// Only its digest is stored; two sessions cannot name each other's namespace.
func schedulerRoute[In, Out any](mux *http.ServeMux, h *api, name string, apply func(*store.Tx, string, In) (Out, error)) {
	mux.HandleFunc("POST /v1/scheduler/"+name, func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		key, err := hex.DecodeString(token)
		if !ok || err != nil || len(key) != 32 {
			h.reply(w, nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "scheduler requires an authenticated OMP controller session"))
			return
		}
		digest := sha256.Sum256(key)
		owner := hex.EncodeToString(digest[:])
		var in In
		// Controller replies are not journal previews. Do not truncate them at
		// the ordinary command body limit.
		if name != "receipt" {
			r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&in); err != nil {
			h.reply(w, nil, protocol.Errorf(protocol.ErrInvalidArgument, "bad request: %v", err))
			return
		}
		var out Out
		err = h.svc.st.InTx(r.Context(), func(tx *store.Tx) error {
			var err error
			out, err = apply(tx, owner, in)
			return err
		})
		h.reply(w, out, err)
	})
}

func (h *api) schedulerRoutes(mux *http.ServeMux) {
	schedulerRoute(mux, h, "schedule_task", func(t *store.Tx, o string, in protocol.ScheduleTaskRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "schedule_task", in, func() (protocol.Schedule, error) { return t.CreateSchedule(o, in, time.Now()) })
	})
	schedulerRoute(mux, h, "list_schedules", func(t *store.Tx, o string, _ struct{}) (protocol.Schedules, error) { return t.Schedules(o) })
	schedulerRoute(mux, h, "get_schedule", func(t *store.Tx, o string, in protocol.ScheduleRequest) (protocol.Schedule, error) {
		return t.Schedule(o, in.ScheduleID)
	})
	schedulerRoute(mux, h, "edit_schedule", func(t *store.Tx, o string, in protocol.EditScheduleRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "edit_schedule", in, func() (protocol.Schedule, error) { return t.EditSchedule(o, in, time.Now()) })
	})
	schedulerRoute(mux, h, "pause_schedule", func(t *store.Tx, o string, in protocol.PauseScheduleRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "pause_schedule", in, func() (protocol.Schedule, error) { return t.PauseSchedule(o, in) })
	})
	schedulerRoute(mux, h, "list_scheduled_runs", (*store.Tx).ScheduledRuns)
	schedulerRoute(mux, h, "get_scheduled_run", func(t *store.Tx, o string, in protocol.ScheduledRunRequest) (protocol.ScheduledRun, error) {
		return t.ScheduledRun(o, in.RunID)
	})
	schedulerRoute(mux, h, "edit_scheduled_run", func(t *store.Tx, o string, in protocol.EditScheduledRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "edit_scheduled_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, &in.Prompt, nil) })
	})
	schedulerRoute(mux, h, "reschedule_run", func(t *store.Tx, o string, in protocol.RescheduleRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "reschedule_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, nil, &in.RunAt) })
	})
	schedulerRoute(mux, h, "cancel_scheduled_run", func(t *store.Tx, o string, in protocol.CancelScheduledRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "cancel_scheduled_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, nil, nil) })
	})
	schedulerRoute(mux, h, "get_scheduled_result", func(t *store.Tx, o string, in protocol.ScheduledRunRequest) (protocol.ScheduledResult, error) {
		return t.ScheduledResult(o, in.RunID)
	})
	// Adapter operations never appear in the model's tool list.
	schedulerRoute(mux, h, "claim", func(t *store.Tx, o string, in protocol.ScheduledClaim) (protocol.ScheduledRun, error) {
		if in.AttemptID == "" {
			return protocol.ScheduledRun{}, protocol.Errorf(protocol.ErrInvalidArgument, "attempt_id is required")
		}
		return t.Claim(o, in.AttemptID, time.Now())
	})
	schedulerRoute(mux, h, "inflight", func(t *store.Tx, o string, _ struct{}) (protocol.ScheduledRun, error) { return t.Inflight(o) })
	schedulerRoute(mux, h, "receipt", (*store.Tx).Receipt)
}
