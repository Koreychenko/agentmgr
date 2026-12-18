// Package turnsched binds scheduler calls of native controllers (Claude Code,
// Codex, OpenCode) to the native session that made them, and delivers the
// daemon's scheduled-run notices back to that session only.
//
// Identity never comes from tool arguments, the model, the last prompt or
// the worker-event cursor. Each native session gets its own 32-byte owner
// capability, kept only in a private key file; the manager stores its digest.
// The capability is never put in argv, the environment, the model's context
// or a log. A session's project directory is registered by a trusted
// observer (a Claude hook, the Codex or OpenCode bridge), never by the model.
//
// Scheduled work itself runs in the daemon as a fresh isolated worker of the
// same harness. Nothing here injects that work into the controller: a
// controller only receives a bounded notice of a stored result.
package turnsched

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/koreychenko/agentmgr/internal/manager"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Sessions is the private registry of one harness's controller sessions:
// Dir/<agent>/<native id> holds the owner key, <id>.json its registration.
type Sessions struct {
	Dir   string
	Agent protocol.AgentType
}

// Native reports whether agent is a controller this package serves.
func Native(agent protocol.AgentType) bool {
	switch agent {
	case protocol.AgentClaude, protocol.AgentCodex, protocol.AgentOpenCode:
		return true
	}
	return false
}

var errIdentity = protocol.Errorf(protocol.ErrCapabilityUnsupported, "scheduling needs the identity of a top-level native controller session started by agentmgr (agentmgr claude|codex|opencode)")

// Path returns the key path of a native session. IDs are validated as native
// session IDs, so they can never escape the directory.
func (s Sessions) Path(id string) (string, error) {
	if s.Dir == "" || id == "" || !Native(s.Agent) || protocol.ValidateResume(s.Agent, id) != nil {
		return "", errIdentity
	}
	return filepath.Join(s.Dir, string(s.Agent), id), nil
}

// key returns the session's owner capability, creating it if create is set.
// Only complete keys are published (link, never overwrite), so simultaneous
// first calls agree on one capability, even across restarts.
func (s Sessions) key(id string, create bool) (string, error) {
	path, err := s.Path(id)
	if err != nil {
		return "", err
	}
	key, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) && create {
		var secret [32]byte
		if _, err = rand.Read(secret[:]); err != nil {
			return "", err
		}
		if err = publish(path, []byte(hex.EncodeToString(secret[:])), false); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
		key, err = os.ReadFile(path)
	}
	if err != nil {
		return "", err
	}
	if _, derr := hex.DecodeString(string(key)); len(key) != 64 || derr != nil {
		return "", errors.New("invalid controller key file")
	}
	return string(key), nil
}

// Owner returns a manager client authenticated as the native session.
func (s Sessions) Owner(c *manager.Client, id string) (*manager.Client, error) {
	key, err := s.key(id, true)
	if err != nil {
		return nil, err
	}
	return c.WithController(key), nil
}

// Registration is what a trusted observer knows about a session.
type Registration struct {
	Cwd        string `json:"cwd"`
	SessionDir string `json:"session_dir,omitempty"`
}

// Register records the session's absolute project directory. It is written
// only by trusted observers of the native harness.
func (s Sessions) Register(id string, r Registration) error {
	path, err := s.Path(id)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(r.Cwd) {
		return errors.New("controller project directory must be absolute")
	}
	r.Cwd = filepath.Clean(r.Cwd)
	if old, err := s.Registration(id); err == nil && old == r {
		return nil
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return publish(path+".json", data, true)
}

// Registration returns the session's registration.
func (s Sessions) Registration(id string) (Registration, error) {
	var r Registration
	path, err := s.Path(id)
	if err != nil {
		return r, err
	}
	data, err := os.ReadFile(path + ".json")
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(data, &r)
}

// Bind authenticates as the session and registers its binding (harness and
// absolute project directory) with the manager. It must succeed before a
// schedule is created, so the daemon can run every occurrence as a fresh
// worker of the same harness in the right project while the controller is
// closed.
func (s Sessions) Bind(ctx context.Context, c *manager.Client, id string) (*manager.Client, error) {
	reg, err := s.Registration(id)
	if err != nil || !filepath.IsAbs(reg.Cwd) {
		return nil, protocol.Errorf(protocol.ErrCapabilityUnsupported, "this %s session's project directory is not registered with agentmgr yet; retry in a few seconds", s.Agent)
	}
	owner, err := s.Owner(c, id)
	if err != nil {
		return nil, err
	}
	if err := owner.BindSchedule(ctx, protocol.ScheduleBinding{Agent: s.Agent, Cwd: reg.Cwd, SessionDir: reg.SessionDir}); err != nil {
		return nil, err
	}
	return owner, nil
}

// Locked runs fn as the session's owner under an exclusive lock on its key.
// A session without a key never scheduled anything: fn is not run.
func (s Sessions) Locked(c *manager.Client, id string, fn func(*manager.Client) error) error {
	path, err := s.Path(id)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	var key [64]byte
	if _, err = io.ReadFull(f, key[:]); err != nil {
		return err
	}
	return fn(c.WithController(string(key[:])))
}

// TakeNotice consumes the session's next pending notice and hands it to
// deliver. The manager consumes a notice atomically before it is returned, so
// a lost answer or a failed delivery is never retried as a second take; the
// full result stays readable with get_scheduled_result. Callers only take a
// notice while the originating session is present and able to receive it.
func (s Sessions) TakeNotice(ctx context.Context, c *manager.Client, id string, deliver func(protocol.ScheduledResult) error) error {
	return s.Locked(c, id, func(owner *manager.Client) error {
		n, err := owner.TakeNotice(ctx)
		if err != nil || n.RunID == "" {
			return err
		}
		return deliver(n)
	})
}

func publish(path string, data []byte, replace bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".new-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if replace {
		err = os.Rename(f.Name(), path)
	} else {
		err = os.Link(f.Name(), path)
	}
	if err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
