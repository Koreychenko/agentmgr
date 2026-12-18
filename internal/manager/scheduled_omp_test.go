//go:build linux

package manager

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/protocol"
	"github.com/koreychenko/agentmgr/receiver"
)

// fakeOMP records how it was started and behaves per FAKE_OMP_MODE. It
// refuses to do anything unless admission was stored first.
const fakeOMP = `#!/bin/sh
out="$FAKE_OMP_OUT"
test -e "$out/admitted" || { echo "started before admission" >&2; exit 9; }
printf '%s\n' "$@" > "$out/args"
env > "$out/env"
pwd > "$out/cwd"
prev=
for a in "$@"; do
  if [ "$prev" = "-e" ]; then cp "$a" "$out/ext"; ls -ld "$(dirname "$a")" > "$out/extdir"; fi
  prev=$a
done
cat <&3 > "$out/key"
cat > "$out/stdin"
case "$FAKE_OMP_MODE" in
  reply) printf 'the answer\n\n' ;;
  empty) printf '\n' ;;
  fail) printf 'half'; echo "model refused" >&2; exit 2 ;;
  hang) sleep 300 & echo $! > "$out/child"; touch "$out/running"; wait ;;
  big) head -c 1100000 /dev/zero | tr '\0' x ;;
esac
`

type ompFixture struct {
	cfg     config.Config
	binding protocol.ScheduleBinding
	run     protocol.ScheduledRun
	token   string
	out     string
	admits  []string
}

func newOMPFixture(t *testing.T, mode string) *ompFixture {
	t.Helper()
	root := t.TempDir()
	bin := filepath.Join(root, "omp")
	if err := os.WriteFile(bin, []byte(fakeOMP), 0o700); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "out")
	runtimeDir := filepath.Join(root, "run")
	cwd := filepath.Join(root, "project")
	for _, d := range []string{out, runtimeDir, cwd} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("FAKE_OMP_OUT", out)
	t.Setenv("FAKE_OMP_MODE", mode)
	// Daemon environment that must never reach the worker.
	t.Setenv("AGENTMGR_CONTROLLER", "controller-secret")
	t.Setenv(scheduledWorkerArgsEnv, `["--model=test/model","--offline"]`)
	return &ompFixture{
		cfg:     config.Config{OMPBinary: bin, ManagerSocket: filepath.Join(runtimeDir, "manager.sock")},
		binding: protocol.ScheduleBinding{Agent: protocol.AgentOMP, Cwd: cwd, SessionDir: filepath.Join(root, "sessions")},
		run:     protocol.ScheduledRun{RunID: "run_1", ScheduleID: "sch_1", AttemptID: "attempt_1", Prompt: "Summarize the logs"},
		token:   strings.Repeat("ab", 32),
		out:     out,
	}
}

func (f *ompFixture) start(ctx context.Context) protocol.ScheduledReceipt {
	return runScheduledOMP(ctx, f.cfg, f.binding, f.run, f.token, func(worker string) error {
		f.admits = append(f.admits, worker)
		return os.WriteFile(filepath.Join(f.out, "admitted"), []byte(worker), 0o600)
	})
}

func (f *ompFixture) read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(f.out, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestScheduledOMPRunsAdmittedFreshSavedWorker(t *testing.T) {
	f := newOMPFixture(t, "reply")
	got := f.start(t.Context())
	if got != (protocol.ScheduledReceipt{Outcome: "replied", Text: "the answer"}) {
		t.Fatalf("receipt: %+v", got)
	}
	if len(f.admits) != 1 {
		t.Fatalf("admitted %d times", len(f.admits))
	}
	worker := f.admits[0]
	args := strings.Split(strings.TrimSpace(f.read(t, "args")), "\n")
	want := []string{"--session-id", worker, "-p", "--mode", "text", "--no-title", "--wait-async", "--session-dir=" + f.binding.SessionDir, "-e"}
	if len(args) != len(want)+3 || strings.Join(args[:len(want)], " ") != strings.Join(want, " ") {
		t.Fatalf("args: %q", args)
	}
	if args[len(want)+1] != "--model=test/model" || args[len(want)+2] != "--offline" {
		t.Fatalf("operator worker flags: %q", args)
	}
	for _, a := range args {
		if a == "--resume" || strings.HasPrefix(a, "--resume=") || a == "--no-session" {
			t.Fatalf("worker must be a fresh saved session: %q", args)
		}
	}
	// The embedded receiver is loaded explicitly from a private, removed dir.
	if !bytes.Equal([]byte(f.read(t, "ext")), receiver.Source) {
		t.Fatal("worker did not load the embedded receiver")
	}
	if !strings.HasPrefix(f.read(t, "extdir"), "drwx------") {
		t.Fatalf("receiver directory is not private: %s", f.read(t, "extdir"))
	}
	if _, err := os.Stat(args[len(want)]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("private receiver copy left behind: %v", err)
	}
	if !strings.HasPrefix(args[len(want)], filepath.Dir(f.cfg.ManagerSocket)+"/") {
		t.Fatalf("receiver outside the private runtime dir: %s", args[len(want)])
	}
	if strings.TrimSpace(f.read(t, "cwd")) != f.binding.Cwd {
		t.Fatalf("cwd: %s", f.read(t, "cwd"))
	}
	// The credential arrives only on fd 3.
	if f.read(t, "key") != f.token {
		t.Fatalf("fd 3 credential: %q", f.read(t, "key"))
	}
	env := f.read(t, "env")
	for _, leak := range []string{f.token, "controller-secret", scheduledWorkerArgsEnv + "="} {
		if strings.Contains(env, leak) || strings.Contains(f.read(t, "args"), leak) || strings.Contains(f.read(t, "stdin"), leak) {
			t.Fatalf("%q leaked into the worker's env, argv or prompt", leak)
		}
	}
	self, _ := os.Executable()
	for _, kv := range []string{
		"AGENTMGR_BIN=" + self, "AGENTMGR_TOOLS=1", "AGENTMGR_SOCKET=" + f.cfg.ManagerSocket,
		"AGENTMGR_SCHEDULE_RUN_ID=run_1", "AGENTMGR_SCHEDULE_ATTEMPT_ID=attempt_1", "AGENTMGR_CONTROLLER_FD=3",
	} {
		if !strings.Contains(env, kv+"\n") {
			t.Fatalf("worker env lacks %s", kv)
		}
	}
	prompt := f.read(t, "stdin")
	if !strings.Contains(prompt, "Summarize the logs") || !strings.Contains(prompt, "run run_1 · attempt attempt_1") {
		t.Fatalf("prompt: %s", prompt)
	}
}

func TestScheduledOMPOutcomes(t *testing.T) {
	for mode, want := range map[string]protocol.ScheduledReceipt{
		"empty": {Outcome: "no_text"},
		"fail":  {Outcome: "failed", Text: "half", Error: "worker exited 2: model refused"},
	} {
		t.Run(mode, func(t *testing.T) {
			f := newOMPFixture(t, mode)
			if got := f.start(t.Context()); got != want {
				t.Fatalf("receipt: %+v", got)
			}
		})
	}
	t.Run("bounded", func(t *testing.T) {
		f := newOMPFixture(t, "big")
		got := f.start(t.Context())
		if got.Outcome != "replied" || len(got.Text) > scheduledOutputLimit+100 || !strings.HasSuffix(got.Text, "[truncated by agentmgr]") {
			t.Fatalf("outcome %s, %d bytes", got.Outcome, len(got.Text))
		}
	})
}

func TestScheduledOMPNeverStartsWithoutAdmission(t *testing.T) {
	f := newOMPFixture(t, "reply")
	got := runScheduledOMP(t.Context(), f.cfg, f.binding, f.run, f.token, func(string) error { return errors.New("store closed") })
	if got.Outcome != "failed" || !strings.Contains(got.Error, "admission failed: store closed") {
		t.Fatalf("receipt: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(f.out, "args")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("worker started without admission")
	}
}

func TestScheduledOMPRejectsUnsafeInputsBeforeAdmission(t *testing.T) {
	for name, mutate := range map[string]func(*testing.T, *ompFixture){
		"agent":       func(_ *testing.T, f *ompFixture) { f.binding.Agent = protocol.AgentClaude },
		"token":       func(_ *testing.T, f *ompFixture) { f.token = "not-hex" },
		"cwd":         func(_ *testing.T, f *ompFixture) { f.binding.Cwd = "relative" },
		"missing cwd": func(_ *testing.T, f *ompFixture) { f.binding.Cwd = filepath.Join(f.out, "gone") },
		"session dir": func(_ *testing.T, f *ompFixture) { f.binding.SessionDir = "relative" },
		"resume flag": func(t *testing.T, _ *ompFixture) { t.Setenv(scheduledWorkerArgsEnv, `["--resume=abc"]`) },
		"extension":   func(t *testing.T, _ *ompFixture) { t.Setenv(scheduledWorkerArgsEnv, `["-e","/tmp/x.ts"]`) },
		"config":      func(t *testing.T, _ *ompFixture) { t.Setenv(scheduledWorkerArgsEnv, `["--config=/tmp/x.yml"]`) },
		"malformed":   func(t *testing.T, _ *ompFixture) { t.Setenv(scheduledWorkerArgsEnv, `--model x`) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newOMPFixture(t, "reply")
			mutate(t, f)
			got := f.start(t.Context())
			if got.Outcome != "failed" || !strings.HasPrefix(got.Error, "worker not started") || len(f.admits) != 0 {
				t.Fatalf("receipt %+v, admits %d", got, len(f.admits))
			}
		})
	}
}

func TestScheduledOMPInterruptKillsWorkerGroup(t *testing.T) {
	f := newOMPFixture(t, "hang")
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		for i := 0; i < 500; i++ {
			if _, err := os.Stat(filepath.Join(f.out, "running")); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	got := f.start(ctx)
	if got.Outcome != "interrupted" {
		t.Fatalf("receipt: %+v", got)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(f.read(t, "child")))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; syscall.Kill(pid, 0) == nil; i++ {
		if i == 200 {
			t.Fatal("worker's child survived the interrupt")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
