package overview

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Control is the privileged manual-takeover capability. Only the local
// manager client implements it; a panel following a web overview (Remote)
// never has it, so remote viewers stay read-only.
type Control interface {
	TakeControl(ctx context.Context, sessionID string) (protocol.HandoffResponse, error)
	ReturnControl(ctx context.Context, sessionID string) (protocol.HandoffResponse, error)
	CheckControl(ctx context.Context, sessionID string) (protocol.HandoffResponse, error)
	// DismissSession removes a card: it closes an idle worker and waits for
	// its confirmed exit, or confirms a closed session has no worker.
	DismissSession(ctx context.Context, sessionID string) (protocol.DismissResponse, error)
}

// terminals are system terminals the panel can open, in order of
// preference, with how each sets the window title and runs a command.
// AGENTMGR_TERMINAL selects one by name.
var terminals = []struct {
	name string
	argv func(title string, cmd []string) []string
}{
	{"kitty", func(t string, c []string) []string { return append([]string{"kitty", "--title", t}, c...) }},
	{"konsole", func(t string, c []string) []string {
		return append([]string{"konsole", "--separate", "-p", "tabtitle=" + t, "-e"}, c...)
	}},
	{"gnome-terminal", func(t string, c []string) []string {
		return append([]string{"gnome-terminal", "--title", t, "--"}, c...)
	}},
	{"xfce4-terminal", func(t string, c []string) []string {
		return []string{"xfce4-terminal", "--title", t, "--command", shellJoin(c)}
	}},
	{"alacritty", func(t string, c []string) []string { return append([]string{"alacritty", "--title", t, "-e"}, c...) }},
	{"xterm", func(t string, c []string) []string { return append([]string{"xterm", "-T", t, "-e"}, c...) }},
	{"x-terminal-emulator", func(t string, c []string) []string {
		return append([]string{"x-terminal-emulator", "-T", t, "-e"}, c...)
	}},
}

// TerminalCommand is the system terminal command that runs cmd in a new
// window titled title.
func TerminalCommand(title string, cmd []string, lookPath func(string) (string, error)) ([]string, error) {
	want := os.Getenv("AGENTMGR_TERMINAL")
	for _, t := range terminals {
		if want != "" && t.name != want {
			continue
		}
		if _, err := lookPath(t.name); err == nil {
			return t.argv(title, cmd), nil
		}
	}
	if want != "" {
		return nil, errors.New("AGENTMGR_TERMINAL=" + want + " is not a known terminal on PATH")
	}
	return nil, errors.New("no supported terminal found (kitty, konsole, gnome-terminal, xfce4-terminal, alacritty, xterm)")
}

// OpenTerminal starts the terminal detached from the panel: closing the
// panel never ends the terminal or the CLI in it.
func OpenTerminal(title string, cmd []string) error {
	argv, err := TerminalCommand(title, cmd, exec.LookPath)
	if err != nil {
		return err
	}
	c := exec.Command(argv[0], argv[1:]...)
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Start(); err != nil {
		return err
	}
	go func() { _ = c.Wait() }()
	return nil
}

// FocusTerminal raises the window titled title. It returns false when the
// desktop offers no supported way (X11 with wmctrl or xdotool) or no such
// window exists.
func FocusTerminal(title string) bool {
	if os.Getenv("DISPLAY") == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := exec.LookPath("wmctrl"); err == nil {
		if exec.CommandContext(ctx, "wmctrl", "-F", "-a", title).Run() == nil {
			return true
		}
	}
	if _, err := exec.LookPath("xdotool"); err == nil {
		out, err := exec.CommandContext(ctx, "xdotool", "search", "--name", "^"+regexpQuote(title)+"$").Output()
		if ids := strings.Fields(string(out)); err == nil && len(ids) > 0 {
			return exec.CommandContext(ctx, "xdotool", "windowactivate", ids[0]).Run() == nil
		}
	}
	return false
}

func regexpQuote(s string) string {
	var b strings.Builder
	for _, r := range s {
		if strings.ContainsRune(`\.+*?()|[]{}^$`, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func shellJoin(c []string) string {
	q := make([]string, len(c))
	for i, a := range c {
		q[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(q, " ")
}

// RunAction performs one takeover action for the panel and returns a short
// note for the card. A take opens a terminal only when the manager offers a
// launch and no window of that session is open already.
func RunAction(ctx context.Context, ctl Control, kind, sessionID string) string {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	switch kind {
	case "take":
		resp, err := ctl.TakeControl(ctx, sessionID)
		if err != nil {
			return errText(err)
		}
		switch {
		case resp.Control == protocol.ControlManual:
			if FocusTerminal(resp.Title) {
				return ""
			}
			return "The CLI runs in the terminal titled “" + resp.Title + "”; switch to it (focusing is not supported here)."
		case len(resp.Launch) > 0:
			if FocusTerminal(resp.Title) {
				return ""
			}
			if err := OpenTerminal(resp.Title, resp.Launch); err != nil {
				return "Could not open a terminal: " + err.Error()
			}
			return ""
		case resp.Control == protocol.ControlReleasing:
			return "The worker is still exiting; try again in a moment."
		}
		return string(resp.Control)
	case "return":
		resp, err := ctl.ReturnControl(ctx, sessionID)
		if err != nil {
			return errText(err)
		}
		if resp.Control == protocol.ControlReturning {
			return "The worker is still starting."
		}
		return ""
	case "check":
		resp, err := ctl.CheckControl(ctx, sessionID)
		if err != nil {
			return errText(err)
		}
		return resp.Detail
	case "dismiss":
		// The card goes away with the next snapshot; a refusal stays on it.
		if _, err := ctl.DismissSession(ctx, sessionID); err != nil {
			return errText(err)
		}
		return ""
	}
	return ""
}

func errText(err error) string {
	var pe *protocol.Error
	if errors.As(err, &pe) {
		return pe.Message
	}
	return err.Error()
}
