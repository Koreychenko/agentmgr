package manager

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/internal/store"
)

var nativeIDs = map[protocol.AgentType]string{
	protocol.AgentOMP:      "0196f1c2-7d3a-7c3e-9f1a-2b3c4d5e6f70",
	protocol.AgentClaude:   "5b9c2f0e-3a4d-4e5f-8a6b-7c8d9e0f1a2b",
	protocol.AgentCodex:    "0197a0b1-c2d3-7e4f-8a5b-6c7d8e9f0a1b",
	protocol.AgentOpenCode: "ses_0123456789abABCDEFGHIJKLMN",
}

type schedEnv struct {
	svc  *Service
	st   *store.Store
	path string
	sock string
}

func newSchedEnv(t *testing.T, path string) *schedEnv {
	t.Helper()
	if path == "" {
		path = filepath.Join(t.TempDir(), "m.db")
	}
	st, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := New(st, config.Config{}, log)
	dir, err := os.MkdirTemp("", "amsch")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: NewHandler(svc, log)}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = st.Close()
		_ = os.RemoveAll(dir)
	})
	return &schedEnv{svc: svc, st: st, path: path, sock: sock}
}

func (e *schedEnv) client(token string) *Client { return NewClient(e.sock).WithController(token) }

// start runs the daemon scheduler; the returned stop waits until every
// attempt it started is recorded.
func (e *schedEnv) start(t *testing.T) (stop func()) {
	e.svc.sched.tick = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.svc.RunScheduler(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

func newToken(t *testing.T) string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func scheduleNow(t *testing.T, c *Client, prompt string) protocol.ScheduledRun {
	t.Helper()
	ctx := context.Background()
	at := time.Now().Add(-time.Second).UTC().Format(time.RFC3339)
	s, err := c.ScheduleTask(ctx, protocol.ScheduleTaskRequest{CommandID: protocol.NewID("cmd"), Prompt: prompt, RunAt: &at})
	if err != nil {
		t.Fatal(err)
	}
	runs, err := c.ListScheduledRuns(ctx, protocol.ListScheduledRunsRequest{ScheduleID: s.ScheduleID})
	if err != nil || len(runs.Runs) != 1 {
		t.Fatalf("runs: %+v (%v)", runs, err)
	}
	return runs.Runs[0]
}

func waitResult(t *testing.T, c *Client, runID string) protocol.ScheduledResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		res, err := c.GetScheduledResult(context.Background(), protocol.ScheduledRunRequest{RunID: runID})
		if err == nil {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatalf("no result for %s: %v", runID, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func unusedRunner(t *testing.T, name string) scheduledRunner {
	return func(context.Context, config.Config, protocol.ScheduleBinding, protocol.ScheduledRun, string, func(string) error) protocol.ScheduledReceipt {
		t.Errorf("%s runner called", name)
		return protocol.ScheduledReceipt{Outcome: "failed"}
	}
}

// Each supported controller harness schedules work that the daemon runs in
// a same-harness worker while the controller is gone; only the originating
// controller is notified, once, with a bounded copy.
func TestDaemonRunsScheduledWorkForEveryHarness(t *testing.T) {
	for agent, native := range nativeIDs {
		t.Run(string(agent), func(t *testing.T) {
			ctx := context.Background()
			e := newSchedEnv(t, "")
			owner, other := newToken(t), newToken(t)
			c := e.client(owner)
			cwd := t.TempDir()
			if err := c.BindSchedule(ctx, protocol.ScheduleBinding{Agent: agent, Cwd: cwd}); err != nil {
				t.Fatal(err)
			}
			// Another controller's future run, to probe credential scope.
			otherAt := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
			if _, err := e.client(other).ScheduleTask(ctx, protocol.ScheduleTaskRequest{CommandID: "o", Prompt: "theirs", RunAt: &otherAt}); err != nil {
				t.Fatal(err)
			}
			otherRuns, err := e.client(other).ListScheduledRuns(ctx, protocol.ListScheduledRunsRequest{})
			if err != nil {
				t.Fatal(err)
			}
			run := scheduleNow(t, c, "do the thing")
			// The controller is closed from here on: nothing uses c until the
			// result exists.
			long := strings.Repeat("r", 3*store.NoticeTextLimit)
			var token string
			var calls int
			var mu sync.Mutex
			runner := func(rctx context.Context, _ config.Config, b protocol.ScheduleBinding, r protocol.ScheduledRun, tok string, admit func(string) error) protocol.ScheduledReceipt {
				mu.Lock()
				calls++
				token = tok
				mu.Unlock()
				if b.Agent != agent || b.Cwd != cwd || r.RunID != run.RunID || r.Prompt != "do the thing" || r.AttemptID == "" {
					t.Errorf("dispatch: %+v %+v", b, r)
				}
				if err := admit("../" + native); err == nil {
					t.Error("admitted a path")
				}
				if err := admit(native); err != nil {
					t.Errorf("admit: %v", err)
					return protocol.ScheduledReceipt{Outcome: "failed", Error: err.Error()}
				}
				if agent == protocol.AgentOMP {
					if len(tok) != 64 || tok == owner {
						t.Errorf("worker credential %d chars", len(tok))
					}
					w := e.client(tok)
					got, err := w.GetScheduledRun(rctx, protocol.ScheduledRunRequest{RunID: r.RunID})
					if err != nil || got.State != "admitted" || got.WorkerSessionID != native || got.TurnID != "omp-worker:"+native {
						t.Errorf("worker read: %+v (%v)", got, err)
					}
					if _, err := w.GetScheduledRun(rctx, protocol.ScheduledRunRequest{RunID: otherRuns.Runs[0].RunID}); protocol.CodeOf(err) != protocol.ErrRunNotFound {
						t.Errorf("worker read another owner: %v", err)
					}
					if _, err := w.ScheduleTask(rctx, protocol.ScheduleTaskRequest{CommandID: "w", Prompt: "x", RunAt: &otherAt}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
						t.Errorf("worker scheduled: %v", err)
					}
					if _, err := w.TakeNotice(rctx); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
						t.Errorf("worker took a notice: %v", err)
					}
					if err := w.BindSchedule(rctx, protocol.ScheduleBinding{Agent: agent, Cwd: "/"}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
						t.Errorf("worker rebound: %v", err)
					}
					if _, err := w.CancelScheduledRun(rctx, protocol.CancelScheduledRunRequest{CommandID: "w", RunID: r.RunID}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
						t.Errorf("worker mutated: %v", err)
					}
				} else if tok != "" {
					t.Errorf("%s worker got a credential", agent)
				}
				return protocol.ScheduledReceipt{Outcome: "replied", Text: long, RunID: "forged", WorkerSessionID: "forged", TurnID: "forged"}
			}
			e.svc.sched.omp, e.svc.sched.native = unusedRunner(t, "omp"), unusedRunner(t, "native")
			if agent == protocol.AgentOMP {
				e.svc.sched.omp = runner
			} else {
				e.svc.sched.native = runner
			}
			stop := e.start(t)
			res := waitResult(t, c, run.RunID)
			stop()
			if calls != 1 {
				t.Fatalf("runner called %d times", calls)
			}
			want := protocol.WorkerTurn(agent, native)
			if res.Outcome != "replied" || res.Text != long || res.Agent != agent || res.WorkerSessionID != native || res.TurnID != want ||
				res.ScheduleID != run.ScheduleID || res.AttemptID == "" || res.Prompt != "do the thing" {
				t.Fatalf("result: %+v", res)
			}
			got, err := c.GetScheduledRun(ctx, protocol.ScheduledRunRequest{RunID: run.RunID})
			if err != nil || got.State != "replied" || got.WorkerSessionID != native {
				t.Fatalf("run: %+v (%v)", got, err)
			}
			if n, err := e.client(other).TakeNotice(ctx); err != nil || n.RunID != "" {
				t.Fatalf("notice reached another controller: %+v (%v)", n, err)
			}
			n, err := c.TakeNotice(ctx)
			if err != nil || n.RunID != run.RunID || n.AttemptID != res.AttemptID || n.WorkerSessionID != native || n.Agent != agent ||
				n.Outcome != "replied" || len(n.Text) > store.NoticeTextLimit || len(n.Text) == 0 {
				t.Fatalf("notice: %+v (%v)", n.RunID, err)
			}
			if n, err := c.TakeNotice(ctx); err != nil || n.RunID != "" {
				t.Fatalf("notice delivered twice: %+v (%v)", n, err)
			}
			if agent == protocol.AgentOMP {
				w := e.client(token)
				if _, err := w.GetScheduledRun(ctx, protocol.ScheduledRunRequest{RunID: run.RunID}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
					t.Fatalf("worker credential outlived its attempt: %v", err)
				}
				if _, err := w.ListSchedules(ctx); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
					t.Fatalf("expired worker credential became an owner: %v", err)
				}
			}
		})
	}
}

func TestBindRejectsUnsupportedControllers(t *testing.T) {
	e := newSchedEnv(t, "")
	for _, a := range []protocol.AgentType{protocol.AgentCline, protocol.AgentHermes} {
		err := e.client(newToken(t)).BindSchedule(context.Background(), protocol.ScheduleBinding{Agent: a, Cwd: "/"})
		if protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
			t.Fatalf("%s: %v", a, err)
		}
	}
	if err := e.client("").BindSchedule(context.Background(), protocol.ScheduleBinding{Agent: protocol.AgentClaude, Cwd: "/"}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
		t.Fatalf("unauthenticated bind: %v", err)
	}
}

// A worker that cannot start never reports a native session: the failure is
// recorded without one and the owner is notified.
func TestDaemonRecordsStartupFailure(t *testing.T) {
	ctx := context.Background()
	e := newSchedEnv(t, "")
	c := e.client(newToken(t))
	if err := c.BindSchedule(ctx, protocol.ScheduleBinding{Agent: protocol.AgentCodex, Cwd: "/"}); err != nil {
		t.Fatal(err)
	}
	run := scheduleNow(t, c, "x")
	e.svc.sched.native = func(context.Context, config.Config, protocol.ScheduleBinding, protocol.ScheduledRun, string, func(string) error) protocol.ScheduledReceipt {
		return protocol.ScheduledReceipt{Outcome: "failed", Error: "codex: not found"}
	}
	stop := e.start(t)
	res := waitResult(t, c, run.RunID)
	stop()
	if res.Outcome != "failed" || res.WorkerSessionID != "" || res.TurnID != "" || res.Error != "codex: not found" {
		t.Fatalf("result: %+v", res)
	}
	if n, err := c.TakeNotice(ctx); err != nil || n.RunID != run.RunID || n.Outcome != "failed" {
		t.Fatalf("notice: %+v (%v)", n, err)
	}
}

// Attempts left in flight by a previous daemon are settled as ambiguous and
// never replayed; their worker credentials stop working; other due work of
// the same owners runs normally afterwards.
func TestDaemonRestartSettlesOrphansWithoutReplay(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "m.db")
	a, b := newToken(t), newToken(t)
	var admitted, dispatching, next string
	workerKey := newToken(t)
	func() {
		e := newSchedEnv(t, path)
		ca, cb := e.client(a), e.client(b)
		for _, c := range []*Client{ca, cb} {
			if err := c.BindSchedule(ctx, protocol.ScheduleBinding{Agent: protocol.AgentOMP, Cwd: "/"}); err != nil {
				t.Fatal(err)
			}
		}
		scheduleNow(t, ca, "admitted-before-crash")
		scheduleNow(t, cb, "dispatching-before-crash")
		err := e.st.InTx(ctx, func(tx *store.Tx) error {
			for range 2 {
				d, ok, err := tx.ClaimNext(protocol.NewID("attempt"), time.Now())
				if err != nil || !ok {
					t.Fatalf("claim: %v %v", ok, err)
				}
				if d.Run.Prompt == "admitted-before-crash" {
					admitted = d.Run.RunID
					if _, err := tx.AdmitRun(d.Run.RunID, d.Run.AttemptID, nativeIDs[protocol.AgentOMP]); err != nil {
						return err
					}
					raw, _ := hex.DecodeString(workerKey)
					if err := tx.AddWorkerKey(keyDigest(raw), d.Owner, d.Run.RunID); err != nil {
						return err
					}
				} else {
					dispatching = d.Run.RunID
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.client(workerKey).GetScheduledRun(ctx, protocol.ScheduledRunRequest{RunID: admitted}); err != nil {
			t.Fatalf("live worker credential: %v", err)
		}
		next = scheduleNow(t, ca, "after-restart").RunID
		// The daemon dies here: nothing settles the claimed attempts.
		if err := e.st.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	e := newSchedEnv(t, path)
	var mu sync.Mutex
	ran := map[string]int{}
	e.svc.sched.omp = func(_ context.Context, _ config.Config, _ protocol.ScheduleBinding, r protocol.ScheduledRun, _ string, admit func(string) error) protocol.ScheduledReceipt {
		mu.Lock()
		ran[r.RunID]++
		mu.Unlock()
		if err := admit(nativeIDs[protocol.AgentOMP]); err != nil {
			return protocol.ScheduledReceipt{Outcome: "failed", Error: err.Error()}
		}
		return protocol.ScheduledReceipt{Outcome: "no_text"}
	}
	e.svc.sched.native = unusedRunner(t, "native")
	stop := e.start(t)
	ca, cb := e.client(a), e.client(b)
	if res := waitResult(t, ca, next); res.Outcome != "no_text" {
		t.Fatalf("next: %+v", res)
	}
	stop()
	if len(ran) != 1 || ran[next] != 1 {
		t.Fatalf("replayed or skipped: %v", ran)
	}
	for _, c := range []struct {
		cl  *Client
		run string
	}{{ca, admitted}, {cb, dispatching}} {
		res, err := c.cl.GetScheduledResult(ctx, protocol.ScheduledRunRequest{RunID: c.run})
		if err != nil || res.Outcome != "ambiguous" || res.Error == "" {
			t.Fatalf("orphan %s: %+v (%v)", c.run, res, err)
		}
	}
	if res, _ := ca.GetScheduledResult(ctx, protocol.ScheduledRunRequest{RunID: admitted}); res.WorkerSessionID != nativeIDs[protocol.AgentOMP] {
		t.Fatalf("orphan lost its worker id: %+v", res)
	}
	if _, err := e.client(workerKey).GetScheduledRun(ctx, protocol.ScheduledRunRequest{RunID: admitted}); protocol.CodeOf(err) != protocol.ErrCapabilityUnsupported {
		t.Fatalf("pre-restart worker credential still works: %v", err)
	}
	var got []string
	for {
		n, err := ca.TakeNotice(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n.RunID == "" {
			break
		}
		got = append(got, n.RunID)
	}
	if len(got) != 2 || got[0] != admitted || got[1] != next {
		t.Fatalf("owner A notices: %v", got)
	}
	if n, err := cb.TakeNotice(ctx); err != nil || n.RunID != dispatching {
		t.Fatalf("owner B notice: %+v (%v)", n, err)
	}
}

// Owners run concurrently, each with at most one attempt in flight, and
// every claimed run executes exactly once.
func TestDaemonOneAttemptPerOwnerConcurrentAcrossOwners(t *testing.T) {
	ctx := context.Background()
	e := newSchedEnv(t, "")
	owners := map[string]*Client{}
	var runs []protocol.ScheduledRun
	ownerOf := map[string]string{} // schedule -> owner
	for _, name := range []string{"A", "B"} {
		c := e.client(newToken(t))
		owners[name] = c
		if err := c.BindSchedule(ctx, protocol.ScheduleBinding{Agent: protocol.AgentClaude, Cwd: "/"}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			r := scheduleNow(t, c, "p")
			runs = append(runs, r)
			ownerOf[r.ScheduleID] = name
		}
	}
	var mu sync.Mutex
	active := map[string]int{}
	ran := map[string]int{}
	both := make(chan struct{})
	release := make(chan struct{})
	var bothOnce sync.Once
	e.svc.sched.omp = unusedRunner(t, "omp")
	e.svc.sched.native = func(_ context.Context, _ config.Config, _ protocol.ScheduleBinding, r protocol.ScheduledRun, _ string, admit func(string) error) protocol.ScheduledReceipt {
		o := ownerOf[r.ScheduleID]
		mu.Lock()
		active[o]++
		ran[r.RunID]++
		if active[o] > 1 {
			t.Errorf("owner %s has %d attempts in flight", o, active[o])
		}
		if active["A"] == 1 && active["B"] == 1 {
			bothOnce.Do(func() { close(both) })
		}
		mu.Unlock()
		defer func() { mu.Lock(); active[o]--; mu.Unlock() }()
		if err := admit(nativeIDs[protocol.AgentClaude]); err != nil {
			return protocol.ScheduledReceipt{Outcome: "failed", Error: err.Error()}
		}
		<-release
		return protocol.ScheduledReceipt{Outcome: "replied", Text: r.RunID}
	}
	stop := e.start(t)
	select {
	case <-both:
	case <-time.After(10 * time.Second):
		t.Fatal("owners did not run concurrently")
	}
	close(release)
	for _, r := range runs {
		res := waitResult(t, owners[ownerOf[r.ScheduleID]], r.RunID)
		if res.Outcome != "replied" || res.Text != r.RunID {
			t.Fatalf("result: %+v", res)
		}
	}
	stop()
	for _, r := range runs {
		if ran[r.RunID] != 1 {
			t.Fatalf("run %s executed %d times", r.RunID, ran[r.RunID])
		}
	}
}
