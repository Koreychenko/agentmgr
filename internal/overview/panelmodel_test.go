package overview

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestBuildPanel(t *testing.T) {
	now := time.Now()
	recent, old := now.Add(-30*time.Second), now.Add(-5*time.Minute)
	confirmed := now
	snap := &protocol.Overview{SnapshotAt: now, Sessions: []protocol.OverviewSession{
		{SessionID: "ses_aaaaaaaaaaaa", RunID: "r1", Host: "devbox", AgentType: protocol.AgentCodex, Title: "Busy",
			Run: protocol.RunRunning, Health: protocol.HealthResponsive, LastContactAt: &recent, Attention: []string{},
			Milestone: &protocol.OverviewMilestone{RunID: "r1", Source: "worker", Text: "Task reported complete", At: now}},
		{SessionID: "ses_bbbbbbbbbbbb", RunID: "r2", Host: "local", AgentType: protocol.AgentClaude,
			Run: protocol.RunWaitingInput, Health: protocol.HealthResponsive, LastContactAt: &recent, Attention: []string{"input", "permission"},
			Milestone: &protocol.OverviewMilestone{RunID: "older", Source: "worker", Text: "Task reported complete", At: now}},
		{SessionID: "ses_cccccccccccc", RunID: "r3", Host: "devbox", AgentType: protocol.AgentOMP,
			Run: protocol.RunRunning, Health: protocol.HealthResponsive, LastContactAt: &old, Stale: true, Attention: []string{}},
		{SessionID: "ses_dddddddddddd", RunID: "r4", Host: "local", AgentType: protocol.AgentOMP,
			Run: protocol.RunCompleted, Health: protocol.HealthExited, Closed: true, Attention: []string{}},
		{SessionID: "ses_eeeeeeeeeeee", RunID: "r5", Host: "local", AgentType: protocol.AgentClaude,
			Run: protocol.RunCompleted, Health: protocol.HealthCrashed, Closed: true, Attention: []string{"crashed"}},
	}}
	v := BuildPanel(snap, Status{Connected: true, Live: true, ConfirmedAt: &confirmed}, false, now)
	if v.State != "Live" || v.Stale || v.Notice != "" || !strings.HasPrefix(v.AsOf, "As of ") {
		t.Fatalf("live header: %+v", v)
	}
	var titles []string
	for _, g := range v.Groups {
		titles = append(titles, g.Title)
	}
	if strings.Join(titles, "|") != "Needs attention|Active|No recent contact|Idle & finished" {
		t.Fatalf("groups (attention first): %v", titles)
	}
	need := v.Groups[0].Cards[0]
	if need.Title != "Untitled turn" || need.ID != "…bbbbbbbb" || need.Milestone != "" || !need.Attention {
		t.Fatalf("attention card (milestone of another turn must not show): %+v", need)
	}
	// Needs input is the run state; the second open request still shows.
	if got := badgeTexts(need.Badges); got != "Responsive|Needs input|Needs permission" {
		t.Fatalf("attention badges: %s", got)
	}
	busy := v.Groups[1].Cards[0]
	if busy.Meta != "Codex · devbox" || busy.Milestone != "Task reported complete" || busy.Contact != "Last contact less than a minute ago" ||
		badgeTexts(busy.Badges) != "Responsive|Running" {
		t.Fatalf("active card: %+v", busy)
	}
	if quiet := v.Groups[2].Cards[0]; badgeTexts(quiet.Badges) != "Last health: Responsive|Stale|Last turn state: Running" || quiet.Contact != "Last contact 5 min ago" {
		t.Fatalf("quiet card: %+v", quiet)
	}
	if done := v.Groups[3].Cards[0]; badgeTexts(done.Badges) != "Closed|Turn complete" || done.Contact != "No worker contact recorded" {
		t.Fatalf("closed card: %+v", done)
	}
	if crashed := v.Groups[3].Cards[1]; crashed.Attention || badgeTexts(crashed.Badges) != "Crashed|Turn complete" {
		t.Fatalf("closed crash should stay visible without demanding attention: %+v", crashed)
	}
	if v.Counts != "1 needs attention · 1 active · 1 no recent contact · 2 idle & finished" {
		t.Fatalf("counts: %s", v.Counts)
	}

	// The same snapshot after the connection drops: kept, but stale.
	stale := BuildPanel(snap, Status{Connected: false, Live: true, ConfirmedAt: &confirmed}, true, now)
	if stale.State != "Stale" || !stale.Stale || !strings.Contains(stale.Notice, "Disconnected") || len(stale.Groups) != 4 {
		t.Fatalf("stale: %+v", stale)
	}
	if p := BuildPanel(snap, Status{Connected: true, ConfirmedAt: &confirmed}, false, now); p.State != "Polling" || !strings.Contains(p.Notice, "polled") {
		t.Fatalf("polling: %+v", p)
	}
	if c := BuildPanel(nil, Status{}, false, now); c.State != "Connecting" || c.Notice != "" || !c.Stale {
		t.Fatalf("connecting: %+v", c)
	}
	if c := BuildPanel(nil, Status{}, true, now); !strings.Contains(c.Notice, "Cannot reach") {
		t.Fatalf("unreachable: %+v", c)
	}
	if e := BuildPanel(&protocol.Overview{Sessions: []protocol.OverviewSession{}}, Status{Connected: true, Live: true}, false, now); !e.Empty || len(e.Groups) != 0 {
		t.Fatalf("empty: %+v", e)
	}
	lost := protocol.OverviewSession{SessionID: "s", Health: protocol.HealthUnreachable, Run: protocol.RunRunning, Stale: true, Attention: []string{"unreachable"}}
	if got := badgeTexts(panelBadges(lost)); got != "Unreachable · state unknown|Stale|Last turn state: Running" {
		t.Fatalf("unreachable badges: %s", got)
	}
}

func badgeTexts(bs []PanelBadge) string {
	var out []string
	for _, b := range bs {
		out = append(out, b.Text)
	}
	return strings.Join(out, "|")
}

// Background work keeps a session active across turns; quiet is not stale;
// unknown background work is never shown as active; takeover waits for it.
func TestPanelBackground(t *testing.T) {
	now := time.Now()
	old := now.Add(-time.Hour)
	confirmed := now
	ses := func(id string, f func(*protocol.OverviewSession)) protocol.OverviewSession {
		s := protocol.OverviewSession{SessionID: id, RunID: "r", Host: "local", AgentType: protocol.AgentClaude,
			Run: protocol.RunCompleted, Health: protocol.HealthResponsive, LastContactAt: &old, Quiet: true, Attention: []string{}}
		f(&s)
		return s
	}
	snap := &protocol.Overview{SnapshotAt: now, Sessions: []protocol.OverviewSession{
		ses("ses_background", func(s *protocol.OverviewSession) {
			s.Background, s.BackgroundTasks = protocol.BackgroundRunning, 2
		}),
		ses("ses_followup", func(s *protocol.OverviewSession) { s.Background, s.Quiet = protocol.BackgroundRunning, false }),
		ses("ses_unknown", func(s *protocol.OverviewSession) { s.Background = protocol.BackgroundUnknown }),
		ses("ses_quietidle", func(s *protocol.OverviewSession) {}),
		ses("ses_lost", func(s *protocol.OverviewSession) {
			s.Health, s.Stale, s.Quiet, s.Background, s.Attention = protocol.HealthUnreachable, true, false, protocol.BackgroundUnknown, []string{"unreachable"}
		}),
	}}
	v := BuildPanel(snap, Status{Connected: true, Live: true, ConfirmedAt: &confirmed}, false, now)
	if v.Counts != "1 needs attention · 2 active · 2 idle & finished" {
		t.Fatalf("counts: %s", v.Counts)
	}
	cards := map[string]PanelCard{}
	group := map[string]string{}
	for _, g := range v.Groups {
		for _, c := range g.Cards {
			cards[c.Key], group[c.Key] = c, g.Title
		}
	}
	for _, c := range []struct{ key, group, badges, hint string }{
		{"ses_background", "Active", "Responsive|Turn complete|Background · 2 tasks|Quiet", "Available when its background work ends; it is never interrupted."},
		{"ses_followup", "Active", "Responsive|Turn complete|Background work", "Available when its background work ends; it is never interrupted."},
		{"ses_unknown", "Idle & finished", "Responsive|Turn complete|Background work unknown", "Background work was started and its end is not confirmed."},
		{"ses_quietidle", "Idle & finished", "Responsive|Turn complete", ""},
		{"ses_lost", "Needs attention", "Unreachable · state unknown|Stale|Last turn state: Turn complete|Background work unknown", ""},
	} {
		got := cards[c.key]
		if group[c.key] != c.group || badgeTexts(got.Badges) != c.badges || got.Hint != c.hint {
			t.Errorf("%s: group %q badges %q hint %q", c.key, group[c.key], badgeTexts(got.Badges), got.Hint)
		}
	}
	// Quiet idle sessions can be taken over; nothing with background work can.
	if a := cards["ses_quietidle"].Actions; len(a) != 1 || !a[0].Enabled {
		t.Errorf("quiet idle actions: %+v", a)
	}
	for _, key := range []string{"ses_background", "ses_followup", "ses_unknown"} {
		if a := cards[key].Actions; len(a) != 1 || a[0].Enabled {
			t.Errorf("%s actions: %+v", key, a)
		}
	}
	if a := cards["ses_lost"].Actions; len(a) != 0 {
		t.Errorf("lost actions: %+v", a)
	}
}

// The × is offered only for non-active sessions the manager may dismiss;
// it is disabled where an exit cannot be confirmed.
func TestPanelDismiss(t *testing.T) {
	base := protocol.OverviewSession{SessionID: "s", Run: protocol.RunCompleted, Health: protocol.HealthResponsive, Attention: []string{}}
	for _, c := range []struct {
		name string
		f    func(*protocol.OverviewSession)
		want string // "", "on", "off"; label checked separately
	}{
		{"idle open", func(*protocol.OverviewSession) {}, "on"},
		{"crashed", func(s *protocol.OverviewSession) { s.Closed, s.Health = true, protocol.HealthCrashed }, "on"},
		{"running", func(s *protocol.OverviewSession) { s.Run = protocol.RunRunning }, ""},
		{"stalled", func(s *protocol.OverviewSession) { s.Run, s.Attention = protocol.RunStalled, []string{"stalled"} }, ""},
		{"question", func(s *protocol.OverviewSession) { s.Attention = []string{"input"} }, ""},
		{"background", func(s *protocol.OverviewSession) { s.Background = protocol.BackgroundRunning }, ""},
		{"background unknown", func(s *protocol.OverviewSession) { s.Background = protocol.BackgroundUnknown }, ""},
		{"manual", func(s *protocol.OverviewSession) { s.Control = protocol.ControlManual }, ""},
		{"parked closed", func(s *protocol.OverviewSession) { s.Closed, s.Control = true, protocol.ControlParked }, ""},
		{"unreachable", func(s *protocol.OverviewSession) {
			s.Health, s.Stale, s.Attention = protocol.HealthUnreachable, true, []string{"unreachable"}
		}, "off"},
		{"closed, host lost", func(s *protocol.OverviewSession) { s.Closed, s.Health, s.HostLost = true, protocol.HealthCrashed, true }, "off"},
		{"unresponsive", func(s *protocol.OverviewSession) { s.Health = protocol.HealthUnresponsive }, "off"},
		{"failed turn, idle", func(s *protocol.OverviewSession) { s.Run, s.Attention = protocol.RunFailed, []string{"failed"} }, "on"},
	} {
		s := base
		s.Attention = slices.Clone(base.Attention)
		c.f(&s)
		d := panelDismiss(s)
		got := ""
		if d != nil {
			got = map[bool]string{true: "on", false: "off"}[d.Enabled]
		}
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// Icon only, whatever it does; the accessible name says what.
	for _, closed := range []bool{false, true} {
		s := protocol.OverviewSession{Closed: closed, Run: protocol.RunCompleted, Health: protocol.HealthResponsive}
		if d := panelDismiss(s); d == nil || d.Label != "×" {
			t.Errorf("closed=%v: label %+v, want ×", closed, d)
		}
	}
	if n := dismissName(protocol.OverviewSession{}); n != "Close and dismiss session" {
		t.Errorf("open name %q", n)
	}
	if n := dismissName(protocol.OverviewSession{Closed: true}); n != "Dismiss session" {
		t.Errorf("closed name %q", n)
	}
}
