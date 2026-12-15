package supervisor

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/link"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Interactive returns the official interactive CLI (binary name or path,
// resolved on this host) and its arguments that continue native session
// nativeID in the current directory.
type Interactive func(nativeID string) (binary string, args []string)

// SetInteractive enables manual takeover for an agent type.
func (s *Supervisor) SetInteractive(agent protocol.AgentType, fn Interactive) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.interactive[agent] = fn
}

// manualCLI is an interactive CLI run by a handoff launcher. The supervisor
// follows the CLI process itself (PID and start time), not the terminal or
// an SSH connection, so its exit is confirmed on this host.
type manualCLI struct {
	sessionID, launchID, nativeID string
	launcherPID                   int
	launcherStart                 uint64
	cliPID                        int
	cliStart                      uint64
	exclude                       map[int]bool // launcher, its ancestors and the CLI: not "other" users
	done                          chan struct{}
}

// expectation is an authorized launch waiting for its launcher.
type expectation struct {
	link.HandoffExpect
	until time.Time
}

// defaultExpectTTL bounds an authorization whose manager set no TTL.
const defaultExpectTTL = 3 * time.Minute

// pruneExpectLocked drops expired launch authorizations. s.mu must be held.
func (s *Supervisor) pruneExpectLocked() {
	now := time.Now()
	for id, e := range s.expect {
		if !now.Before(e.until) {
			delete(s.expect, id)
		}
	}
}

// handoffConflictLocked rejects using nativeID while a terminal launch is
// authorized or a tracked CLI runs, or while other processes name it.
// s.mu must be held.
func (s *Supervisor) handoffConflictLocked(nativeID string, procs []int) error {
	s.pruneExpectLocked()
	for _, e := range s.expect {
		if e.NativeID == nativeID {
			return protocol.Errorf(protocol.ErrBusy, "a terminal launch for this native session is pending")
		}
	}
	for _, m := range s.manual {
		if m.nativeID == nativeID {
			return protocol.Errorf(protocol.ErrBusy, "the interactive CLI still uses this native session")
		}
	}
	if len(procs) > 0 {
		return protocol.Errorf(protocol.ErrBusy, "other processes use this native session on the host (pids %v)", procs)
	}
	return nil
}

// otherProcs lists processes naming nativeID, minus the workers and
// tracked launchers that legitimately do. s.mu must not be held.
func (s *Supervisor) otherProcs(nativeID string) []int {
	found := s.procs(nativeID)
	if len(found) == 0 {
		return nil
	}
	s.mu.Lock()
	s.pruneExpectLocked()
	skip := map[int]bool{os.Getpid(): true}
	for _, ws := range s.workers {
		if ws.nativeID == nativeID {
			ws.mu.Lock()
			if ws.w != nil {
				skip[ws.w.PID()] = true
			}
			ws.mu.Unlock()
		}
	}
	var launches []string
	for _, m := range s.manual {
		for pid := range m.exclude {
			skip[pid] = true
		}
		launches = append(launches, m.launchID)
	}
	for _, e := range s.expect {
		launches = append(launches, e.LaunchID)
	}
	s.mu.Unlock()
	var out []int
	for _, pid := range found {
		if skip[pid] {
			continue
		}
		ours := false
		for _, l := range launches {
			ours = ours || argvHas(pid, l)
		}
		if !ours {
			out = append(out, pid)
		}
	}
	return out
}

// handoffExpect authorizes one launcher for a session whose worker exited.
func (s *Supervisor) handoffExpect(in link.HandoffExpect) error {
	if in.SessionID == "" || in.LaunchID == "" || in.NativeID == "" {
		return protocol.Errorf(protocol.ErrInvalidArgument, "session_id, launch_id and native_id are required")
	}
	if s.interactive[in.AgentType] == nil {
		return protocol.Errorf(protocol.ErrCapabilityUnsupported, "manual takeover is not available for %s on this host", in.AgentType)
	}
	procs := s.otherProcs(in.NativeID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.workers[in.SessionID]; ok {
		return protocol.Errorf(protocol.ErrBusy, "the worker has not exited yet")
	}
	for _, ws := range s.workers {
		if ws.nativeID == in.NativeID {
			return protocol.Errorf(protocol.ErrBusy, "native session is used by worker %s", ws.sessionID)
		}
	}
	if m := s.manual[in.SessionID]; m != nil {
		return protocol.Errorf(protocol.ErrBusy, "an interactive CLI for this session is still running (launch %s)", m.launchID)
	}
	delete(s.expect, in.SessionID) // a newer launch replaces an unused one
	if err := s.handoffConflictLocked(in.NativeID, procs); err != nil {
		return err
	}
	ttl := time.Duration(in.TTLMillis) * time.Millisecond
	if ttl <= 0 {
		ttl = defaultExpectTTL
	}
	s.expect[in.SessionID] = expectation{HandoffExpect: in, until: time.Now().Add(ttl)}
	return nil
}

// handoffRevoke withdraws an unused launch authorization, so that the
// manager can confirm no launcher will run for it.
func (s *Supervisor) handoffRevoke(in link.HandoffRevoke) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.manual[in.SessionID]; m != nil && m.launchID == in.LaunchID {
		return protocol.Errorf(protocol.ErrBusy, "the launcher of this launch has already registered")
	}
	if e, ok := s.expect[in.SessionID]; ok && e.LaunchID == in.LaunchID {
		delete(s.expect, in.SessionID)
	}
	return nil
}

// handoffStatus reports what owns a session's native session on this host.
func (s *Supervisor) handoffStatus(in link.HandoffQuery) link.HandoffStatus {
	var procs []int
	if in.NativeID != "" {
		procs = s.otherProcs(in.NativeID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneExpectLocked()
	st := link.HandoffStatus{Instance: s.instance, Procs: procs}
	if ws := s.workers[in.SessionID]; ws != nil {
		ws.mu.Lock()
		st.Worker, st.WorkerGen, st.WorkerClosing, st.WorkerReady = true, ws.generation, ws.closing, ws.ready
		ws.mu.Unlock()
		if st.WorkerReady {
			st.WorkerNative = ws.nativeID
		}
	}
	if m := s.manual[in.SessionID]; m != nil {
		st.LaunchID, st.CLIPID = m.launchID, m.cliPID
	}
	if e, ok := s.expect[in.SessionID]; ok {
		st.Expected = e.LaunchID
	}
	return st
}

// handoffRegister admits a launcher. A fresh launch (CLIPID 0) must match
// the authorized launch, which it consumes, so one launch ID runs at most
// one CLI. A launcher whose CLI already runs re-attaches after a supervisor
// restart; the manager accepts it only for the launch it persisted.
func (s *Supervisor) handoffRegister(in link.HandoffRegister) (link.HandoffGo, error) {
	if in.SessionID == "" || in.LaunchID == "" || in.NativeID == "" || in.LauncherPID <= 0 {
		return link.HandoffGo{}, protocol.Errorf(protocol.ErrInvalidArgument, "incomplete registration")
	}
	m := &manualCLI{sessionID: in.SessionID, launchID: in.LaunchID, nativeID: in.NativeID,
		launcherPID: in.LauncherPID, launcherStart: procStart(in.LauncherPID), exclude: ancestors(in.LauncherPID), done: make(chan struct{})}
	if in.CLIPID > 0 {
		m.cliPID, m.cliStart = in.CLIPID, procStart(in.CLIPID)
		m.exclude[in.CLIPID] = true
		if m.cliStart == 0 {
			return link.HandoffGo{}, protocol.Errorf(protocol.ErrSessionNotFound, "process %d is not running", in.CLIPID)
		}
	}
	found := s.procs(in.NativeID)
	s.mu.Lock()
	s.pruneExpectLocked()
	var agent protocol.AgentType
	if in.CLIPID == 0 {
		e, ok := s.expect[in.SessionID]
		if !ok || e.LaunchID != in.LaunchID || e.NativeID != in.NativeID {
			s.mu.Unlock()
			return link.HandoffGo{}, protocol.Errorf(protocol.ErrBusy, "this launch is not (or no longer) authorized; take control again from the panel")
		}
		agent = e.AgentType
	}
	if old := s.manual[in.SessionID]; old != nil {
		if old.launchID != in.LaunchID || in.CLIPID == 0 {
			s.mu.Unlock()
			return link.HandoffGo{}, protocol.Errorf(protocol.ErrBusy, "another interactive CLI is registered for this session")
		}
		s.mu.Unlock()
		return link.HandoffGo{}, nil // the same launcher re-attaching twice
	}
	for _, ws := range s.workers {
		if ws.sessionID == in.SessionID || ws.nativeID == in.NativeID {
			s.mu.Unlock()
			return link.HandoffGo{}, protocol.Errorf(protocol.ErrBusy, "a worker uses this native session")
		}
	}
	var others []int
	for _, pid := range found {
		// Another launcher of this same launch (a terminal opened twice)
		// is not another user: the authorization below admits only one.
		if !m.exclude[pid] && pid != os.Getpid() && !argvHas(pid, in.LaunchID) {
			others = append(others, pid)
		}
	}
	if in.CLIPID == 0 && len(others) > 0 {
		s.mu.Unlock()
		return link.HandoffGo{}, protocol.Errorf(protocol.ErrBusy, "other processes use this native session on the host (pids %v)", others)
	}
	delete(s.expect, in.SessionID)
	s.manual[in.SessionID] = m
	fn := s.interactive[agent]
	s.mu.Unlock()
	go s.followManual(m)
	if in.CLIPID > 0 {
		s.emit(in.SessionID, "", 0, protocol.EvHandoffCLIStarted, "reattached", protocol.HandoffCLIPayload{LaunchID: in.LaunchID, PID: in.CLIPID})
		return link.HandoffGo{}, nil
	}
	bin, args := fn(in.NativeID)
	path, err := exec.LookPath(bin)
	if err != nil {
		s.finishManual(m, nil, "cannot find "+bin+": "+err.Error())
		return link.HandoffGo{}, protocol.Errorf(protocol.ErrInvalidArgument, "cannot find %s on this host: %v", bin, err)
	}
	return link.HandoffGo{Binary: path, Args: args, Env: profileEnv()}, nil
}

// handoffUpdate records the CLI's PID, or its exit as seen by the launcher.
func (s *Supervisor) handoffUpdate(in link.HandoffUpdate) error {
	s.mu.Lock()
	m := s.manual[in.SessionID]
	if m == nil || m.launchID != in.LaunchID {
		s.mu.Unlock()
		return protocol.Errorf(protocol.ErrSessionNotFound, "no such launch")
	}
	if !in.Exited {
		if m.cliPID != 0 || in.CLIPID <= 0 {
			s.mu.Unlock()
			return nil
		}
		m.cliPID, m.cliStart = in.CLIPID, procStart(in.CLIPID)
		m.exclude[in.CLIPID] = true
		gone := m.cliStart == 0
		s.mu.Unlock()
		s.emit(in.SessionID, "", 0, protocol.EvHandoffCLIStarted, "started", protocol.HandoffCLIPayload{LaunchID: in.LaunchID, PID: in.CLIPID})
		if gone {
			// Already ended (or a zombie): the process table cannot follow it.
			s.finishManual(m, nil, "the CLI process ended")
		}
		return nil
	}
	s.mu.Unlock()
	s.finishManual(m, in.ExitCode, in.Detail)
	return nil
}

// finishManual records the end of a tracked CLI once.
func (s *Supervisor) finishManual(m *manualCLI, code *int, detail string) {
	s.mu.Lock()
	if s.manual[m.sessionID] != m {
		s.mu.Unlock()
		return
	}
	delete(s.manual, m.sessionID)
	close(m.done)
	s.mu.Unlock()
	s.emit(m.sessionID, "", 0, protocol.EvHandoffCLIExited, "", protocol.HandoffCLIPayload{LaunchID: m.launchID, PID: m.cliPID, ExitCode: code, Detail: detail})
}

// followManual confirms the CLI's exit from the process table: the CLI
// process (or, before it started, the launcher) is gone or was replaced.
func (s *Supervisor) followManual(m *manualCLI) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-m.done:
			return
		case <-t.C:
		}
		s.mu.Lock()
		pid, start := m.cliPID, m.cliStart
		s.mu.Unlock()
		switch {
		case pid > 0 && procStart(pid) != start:
			s.finishManual(m, nil, "the CLI process ended")
		case pid == 0 && procStart(m.launcherPID) != m.launcherStart:
			s.finishManual(m, nil, "the launcher ended before starting the CLI")
		}
	}
}

// profileEnv is the part of the supervisor's environment that selects the
// agents' binaries and profiles, so the CLI uses the worker's storage.
func profileEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		switch {
		case k == "PATH", k == "HOME", k == "CODEX_HOME", k == "CLAUDE_CONFIG_DIR", k == "OPENCODE_CONFIG_DIR",
			k == "OPENCODE_DB", k == "HERMES_HOME", k == "CLINE_DIR", strings.HasPrefix(k, "XDG_") && k != "XDG_RUNTIME_DIR" && k != "XDG_SESSION_ID":
			out = append(out, kv)
		}
	}
	return out
}

// scanProcs lists this user's processes with an argument naming nativeID
// (as a whole argument or as --flag=ID).
func scanProcs(nativeID string) []int {
	ents, err := os.ReadDir("/proc")
	if err != nil || nativeID == "" {
		return nil
	}
	uid := uint32(os.Getuid())
	want := []byte(nativeID)
	var out []int
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		var st syscall.Stat_t
		if syscall.Stat(filepath.Join("/proc", e.Name()), &st) != nil || st.Uid != uid {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		for _, arg := range bytes.Split(b, []byte{0}) {
			if bytes.Equal(arg, want) || bytes.HasSuffix(arg, append([]byte{'='}, want...)) {
				out = append(out, pid)
				break
			}
		}
	}
	return out
}

// argvHas reports whether a process has arg as one of its arguments (the
// launcher and the terminal that started it carry their launch ID).
func argvHas(pid int, arg string) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil || arg == "" {
		return false
	}
	for _, a := range bytes.Split(b, []byte{0}) {
		if string(a) == arg {
			return true
		}
	}
	return false
}

// procStart returns a process's start time (clock ticks since boot), or 0
// if it does not exist; with the PID it identifies one process.
func procStart(pid int) uint64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return 0
	}
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 20 || f[0] == "Z" {
		return 0
	}
	v, _ := strconv.ParseUint(f[19], 10, 64)
	return v
}

// ancestors returns pid and its ancestors (the terminal, ssh session and
// shells that started the launcher), which name the session in their argv.
func ancestors(pid int) map[int]bool {
	out := map[int]bool{}
	for i := 0; pid > 1 && i < 32 && !out[pid]; i++ {
		out[pid] = true
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			break
		}
		j := bytes.LastIndexByte(b, ')')
		f := strings.Fields(string(b[j+1:]))
		if len(f) < 2 {
			break
		}
		pid, _ = strconv.Atoi(f[1])
	}
	return out
}
