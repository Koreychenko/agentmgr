package manager

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

// scheduledRunner executes one claimed attempt as an isolated worker of the
// binding's harness in a fresh saved session. It must call admit with the
// worker's native session ID before the worker may act, and must not launch
// (or must stop) when admit fails. It supplies Outcome, Text and Error only.
// token is the attempt's ephemeral worker credential (OMP only, passed on
// fd 3); it is never logged or stored.
type scheduledRunner func(ctx context.Context, cfg config.Config, binding protocol.ScheduleBinding,
	run protocol.ScheduledRun, token string, admit func(string) error) protocol.ScheduledReceipt

type schedHooks struct {
	omp, native scheduledRunner
	tick        time.Duration
}

func (s *Service) runner(a protocol.AgentType) scheduledRunner {
	if a == protocol.AgentOMP {
		if s.sched.omp != nil {
			return s.sched.omp
		}
		return runScheduledOMP
	}
	if s.sched.native != nil {
		return s.sched.native
	}
	return runScheduledNative
}

// RunScheduler materializes and executes occurrences independently of any
// controller: a closed controller session does not delay its work. Each
// owner has at most one attempt in flight; owners run concurrently. Attempts
// a previous daemon left in flight are settled as ambiguous, never replayed.
// It returns after the attempts it started have been recorded.
func (s *Service) RunScheduler(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	tick := s.sched.tick
	if tick <= 0 {
		tick = time.Second
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	recovered := false
	for {
		if !recovered {
			n, err := s.st.OrphanScheduledRuns(ctx, time.Now())
			switch {
			case err != nil && ctx.Err() == nil:
				s.log.Error("settle orphaned scheduled attempts", "err", err)
			case err == nil:
				recovered = true
				if n > 0 {
					s.log.Warn("settled scheduled attempts left in flight by a previous daemon as ambiguous", "count", n)
				}
			}
		}
		if err := s.st.AdvanceSchedules(ctx, time.Now()); err != nil && ctx.Err() == nil {
			s.log.Error("advance schedules", "err", err)
		}
		if recovered {
			s.dispatchDue(ctx, &wg)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) dispatchDue(ctx context.Context, wg *sync.WaitGroup) {
	for range 64 {
		var d store.ScheduledDispatch
		var ok bool
		err := s.st.InTx(ctx, func(t *store.Tx) error {
			var err error
			d, ok, err = t.ClaimNext(protocol.NewID("attempt"), time.Now())
			return err
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("claim scheduled run", "err", err)
			}
			return
		}
		if !ok {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.execute(ctx, d)
		}()
	}
}

// execute runs one claimed attempt and records its terminal outcome. The
// claim is already durable, so nothing here can cause a replay.
func (s *Service) execute(ctx context.Context, d store.ScheduledDispatch) {
	persist := context.WithoutCancel(ctx)
	run := d.Run
	admit := func(native string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return s.st.InTx(persist, func(t *store.Tx) error {
			_, err := t.AdmitRun(run.RunID, run.AttemptID, native)
			return err
		})
	}
	rec := func() (rec protocol.ScheduledReceipt) {
		token := ""
		if d.Binding.Agent == protocol.AgentOMP {
			var err error
			if token, err = s.issueWorkerKey(persist, d); err != nil {
				return protocol.ScheduledReceipt{Outcome: "failed", Error: "could not issue the worker credential"}
			}
		}
		defer func() {
			if p := recover(); p != nil {
				s.log.Error("scheduled runner panicked", "run_id", run.RunID, "panic", p)
				rec = protocol.ScheduledReceipt{Outcome: "ambiguous", Error: fmt.Sprintf("the scheduled worker runner failed unexpectedly: %v", p)}
			}
		}()
		return s.runner(d.Binding.Agent)(ctx, s.cfg, d.Binding, run, token, admit)
	}()
	for i := range 5 {
		var out protocol.ScheduledReceipt
		err := s.st.InTx(persist, func(t *store.Tx) error {
			var err error
			out, err = t.FinishScheduledRun(run.RunID, run.AttemptID, rec, time.Now())
			return err
		})
		if err == nil {
			s.log.Info("scheduled attempt finished", "run_id", out.RunID, "attempt_id", out.AttemptID,
				"agent", d.Binding.Agent, "worker_session_id", out.WorkerSessionID, "outcome", out.Outcome)
			return
		}
		if protocol.CodeOf(err) != protocol.ErrInternal {
			s.log.Error("record scheduled result", "run_id", run.RunID, "err", err)
			return
		}
		s.log.Warn("record scheduled result, retrying", "run_id", run.RunID, "err", err)
		time.Sleep(time.Duration(i+1) * 200 * time.Millisecond)
	}
	// Left in flight: the next daemon start settles it as ambiguous.
	s.log.Error("scheduled result not recorded", "run_id", run.RunID)
}

// issueWorkerKey creates the attempt's ephemeral credential. Only its digest
// is stored; it resolves to the owner while the attempt is in flight.
func (s *Service) issueWorkerKey(ctx context.Context, d store.ScheduledDispatch) (string, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return "", err
	}
	err := s.st.InTx(ctx, func(t *store.Tx) error { return t.AddWorkerKey(keyDigest(key), d.Owner, d.Run.RunID) })
	return hex.EncodeToString(key), err
}

func keyDigest(key []byte) string {
	digest := sha256.Sum256(key)
	return hex.EncodeToString(digest[:])
}

// The manager socket is already user-private. Within that boundary each
// controller supplies a private session capability out of band to its MCP
// connection; only its digest is stored, so two sessions cannot name each
// other's namespace. An attempt's ephemeral worker credential resolves to its
// owner, only while the attempt is in flight and only for workerOK routes.
func schedulerRoute[In, Out any](mux *http.ServeMux, h *api, name string, workerOK bool, apply func(*store.Tx, string, In) (Out, error)) {
	mux.HandleFunc("POST /v1/scheduler/"+name, func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		key, err := hex.DecodeString(token)
		if !ok || err != nil || len(key) != 32 {
			h.reply(w, nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "scheduler requires an authenticated controller session"))
			return
		}
		digest := keyDigest(key)
		var in In
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&in); err != nil {
			h.reply(w, nil, protocol.Errorf(protocol.ErrInvalidArgument, "bad request: %v", err))
			return
		}
		var out Out
		err = h.svc.st.InTx(r.Context(), func(tx *store.Tx) error {
			owner, active, worker, err := tx.WorkerKey(digest)
			switch {
			case err != nil:
				return err
			case !worker:
				owner = digest
			case !active:
				return protocol.Errorf(protocol.ErrCapabilityUnsupported, "this scheduled worker credential has expired")
			case !workerOK:
				return protocol.Errorf(protocol.ErrCapabilityUnsupported, "a scheduled worker can only read scheduled runs and results")
			}
			out, err = apply(tx, owner, in)
			return err
		})
		h.reply(w, out, err)
	})
}

func (h *api) schedulerRoutes(mux *http.ServeMux) {
	schedulerRoute(mux, h, "schedule_task", false, func(t *store.Tx, o string, in protocol.ScheduleTaskRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "schedule_task", in, func() (protocol.Schedule, error) { return t.CreateSchedule(o, in, time.Now()) })
	})
	schedulerRoute(mux, h, "list_schedules", false, func(t *store.Tx, o string, _ struct{}) (protocol.Schedules, error) { return t.Schedules(o) })
	schedulerRoute(mux, h, "get_schedule", false, func(t *store.Tx, o string, in protocol.ScheduleRequest) (protocol.Schedule, error) {
		return t.Schedule(o, in.ScheduleID)
	})
	schedulerRoute(mux, h, "edit_schedule", false, func(t *store.Tx, o string, in protocol.EditScheduleRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "edit_schedule", in, func() (protocol.Schedule, error) { return t.EditSchedule(o, in, time.Now()) })
	})
	schedulerRoute(mux, h, "pause_schedule", false, func(t *store.Tx, o string, in protocol.PauseScheduleRequest) (protocol.Schedule, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "pause_schedule", in, func() (protocol.Schedule, error) { return t.PauseSchedule(o, in) })
	})
	schedulerRoute(mux, h, "list_scheduled_runs", false, (*store.Tx).ScheduledRuns)
	schedulerRoute(mux, h, "get_scheduled_run", true, func(t *store.Tx, o string, in protocol.ScheduledRunRequest) (protocol.ScheduledRun, error) {
		return t.ScheduledRun(o, in.RunID)
	})
	schedulerRoute(mux, h, "edit_scheduled_run", false, func(t *store.Tx, o string, in protocol.EditScheduledRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "edit_scheduled_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, &in.Prompt, nil) })
	})
	schedulerRoute(mux, h, "reschedule_run", false, func(t *store.Tx, o string, in protocol.RescheduleRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "reschedule_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, nil, &in.RunAt) })
	})
	schedulerRoute(mux, h, "cancel_scheduled_run", false, func(t *store.Tx, o string, in protocol.CancelScheduledRunRequest) (protocol.ScheduledRun, error) {
		return store.ScheduleCommand(t, o, in.CommandID, "cancel_scheduled_run", in, func() (protocol.ScheduledRun, error) { return t.ChangeRun(o, in.RunID, nil, nil) })
	})
	schedulerRoute(mux, h, "get_scheduled_result", true, func(t *store.Tx, o string, in protocol.ScheduledRunRequest) (protocol.ScheduledResult, error) {
		return t.ScheduledResult(o, in.RunID)
	})
	// Controller-adapter operations; they never appear in the model's tool
	// list. There is no claim or receipt: the daemon executes attempts itself.
	schedulerRoute(mux, h, "bind", false, func(t *store.Tx, o string, in protocol.ScheduleBinding) (protocol.OK, error) {
		return protocol.OK{OK: true}, t.BindSchedule(o, in, time.Now())
	})
	schedulerRoute(mux, h, "take_notice", false, func(t *store.Tx, o string, _ struct{}) (any, error) {
		res, err := t.TakeNotice(o)
		if err != nil || res.RunID == "" {
			return struct{}{}, err
		}
		return res, nil
	})
}
