package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/config"
	"github.com/koreychenko/agentmgr/internal/link"
)

// handoffRunCmd is the small lifecycle launcher of a manual takeover. It
// runs in a terminal on the worker's host, as the same user: it asks the
// supervisor to admit this one launch, runs the agent's official
// interactive CLI in the worker's directory with the terminal as its tty,
// reports the CLI's PID, and reports its exit. The supervisor also follows
// the CLI's PID itself, so the exit is confirmed even if this launcher, the
// terminal or an SSH connection dies first.
func handoffRunCmd(ctx context.Context, fs *flag.FlagSet, cfgPath *string, args []string) error {
	session := fs.String("session", "", "agentmgr session id")
	launch := fs.String("launch", "", "launch id authorized by the manager")
	native := fs.String("native", "", "native session id")
	cwd := fs.String("cwd", "", "working directory")
	title := fs.String("title", "", "terminal title")
	_ = fs.Parse(args)
	if *session == "" || *launch == "" || *native == "" || *cwd == "" || fs.NArg() != 0 {
		return errors.New("usage: agentmgr handoff-run -session id -launch id -native id -cwd dir [-title text] (started by the overview panel)")
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return pause(err)
	}
	if *title != "" {
		fmt.Printf("\033]0;%s\007", *title)
	}
	// Keep running through the terminal's signals until the CLI ends; the
	// CLI itself gets them with default handling.
	sigs := make(chan os.Signal, 8)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGQUIT)
	hangup := make(chan struct{})
	go func() {
		var once bool
		for sig := range sigs {
			if sig == syscall.SIGHUP && !once {
				once = true
				close(hangup)
			}
		}
	}()
	ctx = context.WithoutCancel(ctx)
	reg := link.HandoffRegister{SessionID: *session, LaunchID: *launch, NativeID: *native, LauncherPID: os.Getpid()}
	conn, err := dialSupervisor(ctx, cfg.SupervisorSocket)
	if err != nil {
		return pause(err)
	}
	var run link.HandoffGo
	if err := conn.Call(ctx, link.OpHandoffRegister, reg, &run); err != nil {
		return pause(fmt.Errorf("the host did not admit this launch: %w", err))
	}
	cmd := exec.Command(run.Binary, run.Args...)
	cmd.Dir = *cwd
	// The terminal keeps the title the panel finds it by.
	cmd.Env = mergeEnv(os.Environ(), append(run.Env, "CLAUDE_CODE_DISABLE_TERMINAL_TITLE=1"))
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		code := 127
		_ = conn.Call(ctx, link.OpHandoffUpdate, link.HandoffUpdate{SessionID: *session, LaunchID: *launch, Exited: true, ExitCode: &code, Detail: err.Error()}, nil)
		return pause(err)
	}
	reg.CLIPID = cmd.Process.Pid
	update := link.HandoffUpdate{SessionID: *session, LaunchID: *launch, CLIPID: reg.CLIPID}
	_ = conn.Call(ctx, link.OpHandoffUpdate, update, nil)

	// Re-attach after a supervisor restart (it forgets the launch).
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case <-conn.Done():
			}
			for {
				select {
				case <-done:
					return
				case <-time.After(2 * time.Second):
				}
				c, err := dialSupervisor(ctx, cfg.SupervisorSocket)
				if err != nil {
					continue
				}
				if err := c.Call(ctx, link.OpHandoffRegister, reg, nil); err != nil {
					_ = c.Close()
					continue
				}
				conn = c
				break
			}
		}
	}()
	// The terminal (or its SSH connection) is gone: nobody can use or exit
	// the CLI any more, and some CLIs survive the hangup without a tty.
	// End it so its exit can be confirmed, rather than leave an orphan.
	exited := make(chan struct{})
	go func() {
		select {
		case <-exited:
			return
		case <-hangup:
		}
		for _, sig := range []syscall.Signal{syscall.SIGHUP, syscall.SIGTERM, syscall.SIGKILL} {
			_ = cmd.Process.Signal(sig)
			select {
			case <-exited:
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	werr := cmd.Wait()
	close(exited)
	close(done)
	update = link.HandoffUpdate{SessionID: *session, LaunchID: *launch, Exited: true}
	if st := cmd.ProcessState; st != nil {
		if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			update.Detail = "killed by signal " + ws.Signal().String()
		} else {
			code := st.ExitCode()
			update.ExitCode = &code
		}
	} else if werr != nil {
		update.Detail = werr.Error()
	}
	// The supervisor also notices the exit from the process table; this
	// report only adds the exit status.
	for i := 0; i < 5; i++ {
		c, err := dialSupervisor(ctx, cfg.SupervisorSocket)
		if err == nil {
			err = c.Call(ctx, link.OpHandoffUpdate, update, nil)
			_ = c.Close()
			if err == nil {
				break
			}
		}
		time.Sleep(time.Second)
	}
	fmt.Println("\nThe CLI has exited. Return control to agentmgr from the overview panel.")
	return nil
}

func dialSupervisor(ctx context.Context, socket string) (*link.Conn, error) {
	var d net.Dialer
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c, err := d.DialContext(dctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("connect supervisor %s: %w", socket, err)
	}
	conn := link.NewConn(c, c, c)
	go func() { _ = conn.Serve(ctx, nil) }()
	return conn, nil
}

// mergeEnv overrides base with the supervisor's profile variables.
func mergeEnv(base, over []string) []string {
	keys := map[string]bool{}
	for _, kv := range over {
		k, _, _ := strings.Cut(kv, "=")
		keys[k] = true
	}
	out := make([]string, 0, len(base)+len(over))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if !keys[k] {
			out = append(out, kv)
		}
	}
	return append(out, over...)
}

// pause shows an error in the terminal until Enter, so it is not lost when
// the window closes.
func pause(err error) error {
	fmt.Fprintln(os.Stderr, "agentmgr:", err)
	fmt.Fprintln(os.Stderr, "Press Enter to close.")
	ch := make(chan struct{})
	go func() { _, _ = bufio.NewReader(os.Stdin).ReadString('\n'); close(ch) }()
	select {
	case <-ch:
	case <-time.After(10 * time.Minute):
	}
	return err
}
