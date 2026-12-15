package overview

import (
	"fmt"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// PanelView is everything the native panel shows, derived from the hub with
// the same rules as the web page (overview.js). It is plain data, so the
// rules are tested without a window toolkit.
type PanelView struct {
	State  string // Connecting, Live, Polling or Stale
	Tone   string // good, warn or bad
	AsOf   string
	Notice string
	Counts string
	Stale  bool // the list is not known to be current
	Groups []PanelGroup
	Empty  bool // a snapshot with no sessions
}

type PanelGroup struct {
	Title     string
	Attention bool
	Cards     []PanelCard
}

type PanelCard struct {
	Key       string
	Title     string
	ID        string
	Meta      string
	Badges    []PanelBadge
	Contact   string
	Milestone string // the latest recorded milestone of the current turn
	Source    string // who recorded it, and when
	Attention bool
	// Actions are the manual-takeover controls; the panel shows them only
	// when it follows the local manager (never for a remote viewer).
	Actions []PanelAction
	Hint    string // why taking control is not possible right now
	// Dismiss is the × in the corner that removes the card (local panel
	// only), nil when the session cannot be dismissed at all. The manager
	// decides again. DismissName is its accessible name and tooltip.
	Dismiss     *PanelAction
	DismissName string
}

// PanelAction is one manual-takeover button.
type PanelAction struct {
	Kind    string // take, return or check
	Label   string
	Enabled bool
}

type PanelBadge struct {
	Text string
	Tone string // "", good, warn or bad
}

var (
	adapterNames = map[protocol.AgentType]string{protocol.AgentOMP: "OMP", protocol.AgentClaude: "Claude",
		protocol.AgentCline: "Cline", protocol.AgentCodex: "Codex", protocol.AgentOpenCode: "OpenCode", protocol.AgentHermes: "Hermes"}
	turnNames = map[protocol.RunState]string{protocol.RunRunning: "Running", protocol.RunIdle: "Idle",
		protocol.RunCompleted: "Turn complete", protocol.RunCancelled: "Turn cancelled", protocol.RunFailed: "Turn failed",
		protocol.RunWaitingInput: "Needs input", protocol.RunWaitingPermission: "Needs permission", protocol.RunStalled: "Turn stalled"}
)

func orRaw[K ~string](m map[K]string, k K) string {
	if v, ok := m[k]; ok {
		return v
	}
	return string(k)
}

// BuildPanel derives the panel from the hub state at local time now.
// failed is true once a connection attempt has failed.
func BuildPanel(snap *protocol.Overview, st Status, failed bool, now time.Time) PanelView {
	v := PanelView{}
	current := snap != nil && st.Connected
	confirmed := ""
	if st.ConfirmedAt != nil {
		confirmed = st.ConfirmedAt.Local().Format("15:04:05")
		v.AsOf = "As of " + confirmed
	}
	switch {
	case current && st.Live:
		v.State, v.Tone = "Live", "good"
	case current:
		v.State, v.Tone = "Polling", "warn"
		v.Notice = "This manager predates live updates and is polled every 10 seconds."
	case snap == nil:
		v.State, v.Tone = "Connecting", "bad"
		if failed {
			v.Notice = "Cannot reach the manager. Retrying automatically."
		}
	default:
		v.State, v.Tone = "Stale", "bad"
		v.Notice = "Disconnected. Showing the snapshot from " + confirmed + "; session states may have changed."
	}
	v.Stale = !current
	if snap == nil {
		return v
	}
	var attention, active, lost, idle []PanelCard
	for _, s := range snap.Sessions {
		c := panelCard(s, now)
		switch {
		case c.Attention:
			attention = append(attention, c)
		case activeSession(s):
			active = append(active, c)
		case !s.Closed && s.Stale && (s.Run == protocol.RunRunning || s.Background != ""):
			// Last known busy, but not observed now. (A manager marks a lost
			// host link for attention; older managers also mark quiet as stale.)
			lost = append(lost, c)
		default:
			idle = append(idle, c)
		}
	}
	groups := []PanelGroup{{Title: "Needs attention", Attention: true, Cards: attention}, {Title: "Active", Cards: active}}
	if len(lost) > 0 {
		groups = append(groups, PanelGroup{Title: "No recent contact", Cards: lost})
	}
	groups = append(groups, PanelGroup{Title: "Idle & finished", Cards: idle})
	var counts []string
	for _, g := range groups {
		counts = append(counts, fmt.Sprintf("%d %s", len(g.Cards), strings.ToLower(g.Title)))
		if len(g.Cards) > 0 {
			v.Groups = append(v.Groups, g)
		}
	}
	v.Counts = strings.Join(counts, " · ")
	v.Empty = len(snap.Sessions) == 0
	return v
}

// activeSession mirrors isActive in overview.js: a turn runs, or background
// work the worker reliably reports runs across turns. Quiet is not stale: a
// quiet session stays active while its host link is up.
func activeSession(s protocol.OverviewSession) bool {
	return !s.Closed && !s.Stale && (s.Run == protocol.RunRunning || s.Background == protocol.BackgroundRunning)
}

// backgroundBadge mirrors backgroundBadge in overview.js.
func backgroundBadge(s protocol.OverviewSession) (PanelBadge, bool) {
	switch s.Background {
	case protocol.BackgroundRunning:
		switch n := s.BackgroundTasks; {
		case n == 1:
			return PanelBadge{"Background · 1 task", "good"}, true
		case n > 1:
			return PanelBadge{fmt.Sprintf("Background · %d tasks", n), "good"}, true
		}
		return PanelBadge{"Background work", "good"}, true
	case protocol.BackgroundUnknown:
		return PanelBadge{"Background work unknown", "warn"}, true
	}
	return PanelBadge{}, false
}

func panelCard(s protocol.OverviewSession, now time.Time) PanelCard {
	c := PanelCard{Key: s.SessionID, Title: s.Title, Meta: orRaw(adapterNames, s.AgentType) + " · " + s.Host,
		Contact: contactText(s.LastContactAt, now), Attention: !s.Closed && len(s.Attention) > 0, Badges: panelBadges(s)}
	if c.Title == "" {
		c.Title = "Untitled turn"
	}
	id := []rune(s.SessionID)
	c.ID = "…" + string(id[max(0, len(id)-8):])
	c.Actions, c.Hint = panelActions(s)
	c.Dismiss = panelDismiss(s)
	if c.Dismiss != nil {
		c.DismissName = dismissName(s)
	}
	if m := s.Milestone; m != nil && m.RunID != "" && m.RunID == s.RunID {
		c.Milestone = m.Text
		c.Source = m.Source + " · " + m.At.Local().Format("02 Jan 15:04")
	}
	return c
}

func contactText(at *time.Time, now time.Time) string {
	if at == nil {
		return "No worker contact recorded"
	}
	switch minutes := int(now.Sub(*at).Minutes()); {
	case minutes < 1:
		return "Last contact less than a minute ago"
	case minutes < 60:
		return fmt.Sprintf("Last contact %d min ago", minutes)
	default:
		return "Last contact " + at.Local().Format("02 Jan 15:04")
	}
}

// controlBadges mirrors controls in overview.js.
var controlBadges = map[protocol.Control]PanelBadge{
	protocol.ControlReleasing: {"Releasing worker", "warn"}, protocol.ControlParked: {"Taken over · no process", "warn"},
	protocol.ControlLaunching: {"Opening terminal", "warn"}, protocol.ControlManual: {"Manual control", "warn"},
	protocol.ControlReturning: {"Returning to worker", "warn"}, protocol.ControlUncertain: {"Ownership uncertain", "bad"},
}

// dismissName says what the × does: an open session is closed first.
func dismissName(s protocol.OverviewSession) string {
	if s.Closed {
		return "Dismiss session"
	}
	return "Close and dismiss session"
}

// panelDismiss decides the × of a card. Active sessions, sessions under
// manual control or in a handoff, and open turns, requests or background work
// get none; a lost host or a worker that is not responsive gets a disabled
// one, because their exit cannot be confirmed. On an open idle session the ×
// first closes its worker. The label is only the icon.
func panelDismiss(s protocol.OverviewSession) *PanelAction {
	const label = "×"
	busy := s.Run == protocol.RunRunning || s.Run == protocol.RunStalled || s.Run == protocol.RunWaitingInput || s.Run == protocol.RunWaitingPermission
	open := false
	for _, a := range s.Attention {
		open = open || a == "input" || a == "permission"
	}
	switch {
	case activeSession(s) || s.Control != protocol.ControlWorker:
		return nil
	case !s.Closed && (busy || open || s.Background.Active()):
		return nil
	case s.Stale || s.HostLost || s.Health == protocol.HealthUnreachable:
		return &PanelAction{"dismiss", label, false}
	case !s.Closed && s.Health != protocol.HealthResponsive:
		return &PanelAction{"dismiss", label, false}
	}
	return &PanelAction{"dismiss", label, true}
}

// panelActions decides the takeover buttons from the sanitized overview.
// The manager re-checks every condition; these only avoid useless clicks.
func panelActions(s protocol.OverviewSession) ([]PanelAction, string) {
	if s.Closed {
		return nil, ""
	}
	take := func(label string, on bool) PanelAction { return PanelAction{"take", label, on} }
	ret := func(on bool) PanelAction { return PanelAction{"return", "Return control", on} }
	switch s.Control {
	case protocol.ControlWorker:
	case protocol.ControlReleasing:
		return nil, "Waiting for the worker to exit…"
	case protocol.ControlLaunching:
		return []PanelAction{take("Open terminal", true)}, "Waiting for the CLI to start in the terminal…"
	case protocol.ControlManual:
		return []PanelAction{take("Focus terminal", true), ret(false)}, "Exit the CLI in the terminal to return control."
	case protocol.ControlParked:
		return []PanelAction{take("Open terminal", true), ret(true)}, ""
	case protocol.ControlReturning:
		return nil, "Resuming the worker…"
	case protocol.ControlUncertain:
		return []PanelAction{{"check", "Check again", true}}, "Ownership is not confirmed; nothing is sent to this session until it is."
	default:
		return nil, ""
	}
	has := func(kind string) bool {
		for _, a := range s.Attention {
			if a == kind {
				return true
			}
		}
		return false
	}
	switch {
	case s.Stale || s.Health == protocol.HealthUnreachable || s.Health == protocol.HealthStarting:
		return nil, ""
	case has("input") || has("permission"):
		return []PanelAction{take("Take control", false)}, "Resolve the open request first."
	case s.Run == protocol.RunRunning || s.Run == protocol.RunStalled || s.Run == protocol.RunWaitingInput || s.Run == protocol.RunWaitingPermission:
		return []PanelAction{take("Take control", false)}, "Available when this turn ends; it is never interrupted."
	case s.Background == protocol.BackgroundRunning:
		return []PanelAction{take("Take control", false)}, "Available when its background work ends; it is never interrupted."
	case s.Background == protocol.BackgroundUnknown:
		return []PanelAction{take("Take control", false)}, "Background work was started and its end is not confirmed."
	case s.Health != protocol.HealthResponsive:
		return nil, ""
	}
	return []PanelAction{take("Take control", true)}, ""
}

// panelBadges mirrors sessionCard in overview.js.
func panelBadges(s protocol.OverviewSession) []PanelBadge {
	var out []PanelBadge
	badge := func(text, tone string) { out = append(out, PanelBadge{text, tone}) }
	has := func(kind string) bool {
		for _, a := range s.Attention {
			if a == kind {
				return true
			}
		}
		return false
	}
	lost := s.Health == protocol.HealthUnreachable
	health := string(s.Health)
	if health != "" {
		health = strings.ToUpper(health[:1]) + health[1:]
	}
	terminal := s.Run == protocol.RunFailed || s.Run == protocol.RunCompleted || s.Run == protocol.RunCancelled
	switch {
	case lost:
		badge("Unreachable · state unknown", "bad")
	case s.Closed && s.Health == protocol.HealthCrashed:
		badge("Crashed", "bad")
	case s.Closed:
		badge("Closed", "")
	default:
		tone := ""
		if s.Health == protocol.HealthUnresponsive {
			tone = "bad"
		}
		if s.Stale {
			badge("Last health: "+health, tone)
		} else {
			badge(health, tone)
		}
	}
	// Don't describe a disconnected or gone worker as currently running.
	if lost || s.Stale {
		badge("Stale", "warn")
	}
	turn := orRaw(turnNames, s.Run)
	switch {
	case lost || (s.Stale && !terminal):
		badge("Last turn state: "+turn, "")
	case !s.Closed || terminal:
		tone := ""
		switch {
		case s.Run == protocol.RunFailed:
			tone = "bad"
		case s.Run == protocol.RunRunning:
			tone = "good"
		case !s.Closed && len(s.Attention) > 0:
			tone = "warn"
		}
		badge(turn, tone)
	}
	// Work that outlives the turn, reported apart from the turn state.
	if b, ok := backgroundBadge(s); ok {
		out = append(out, b)
	}
	if s.Quiet && activeSession(s) {
		badge("Quiet", "")
	}
	// More than one request can remain open even if the run state changes.
	for _, kind := range []string{"input", "permission"} {
		if has(kind) && string(s.Run) != "waiting_"+kind {
			badge("Needs "+kind, "warn")
		}
	}
	if s.Control != "" && !s.Closed {
		b, ok := controlBadges[s.Control]
		if !ok {
			b = PanelBadge{string(s.Control), "warn"}
		}
		out = append(out, b)
	}
	return out
}
