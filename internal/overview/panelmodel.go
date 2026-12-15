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
	var attention, active, quiet, idle []PanelCard
	for _, s := range snap.Sessions {
		c := panelCard(s, now)
		switch {
		case c.Attention:
			attention = append(attention, c)
		case !s.Closed && s.Run == protocol.RunRunning && s.Stale:
			quiet = append(quiet, c)
		case !s.Closed && s.Run == protocol.RunRunning:
			active = append(active, c)
		default:
			idle = append(idle, c)
		}
	}
	groups := []PanelGroup{{Title: "Needs attention", Attention: true, Cards: attention}, {Title: "Active", Cards: active}}
	if len(quiet) > 0 {
		groups = append(groups, PanelGroup{Title: "No recent contact", Cards: quiet})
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

func panelCard(s protocol.OverviewSession, now time.Time) PanelCard {
	c := PanelCard{Key: s.SessionID, Title: s.Title, Meta: orRaw(adapterNames, s.AgentType) + " · " + s.Host,
		Contact: contactText(s.LastContactAt, now), Attention: !s.Closed && len(s.Attention) > 0, Badges: panelBadges(s)}
	if c.Title == "" {
		c.Title = "Untitled turn"
	}
	id := []rune(s.SessionID)
	c.ID = "…" + string(id[max(0, len(id)-8):])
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
	// More than one request can remain open even if the run state changes.
	for _, kind := range []string{"input", "permission"} {
		if has(kind) && string(s.Run) != "waiting_"+kind {
			badge("Needs "+kind, "warn")
		}
	}
	return out
}
