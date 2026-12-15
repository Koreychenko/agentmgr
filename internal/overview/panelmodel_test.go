package overview

import (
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
