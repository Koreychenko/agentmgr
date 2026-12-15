//go:build gui

package overview

import (
	"context"
	"reflect"
	"strconv"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

// RunNative opens the panel, an ordinary window drawn by MyGo's native UI,
// and returns when it closes or ctx ends. It must be called from the main
// goroutine. The panel reads the same sanitized snapshots and status as the
// web page, from an in-process hub: no listener is opened. When src is the
// local manager (it implements Control), cards get manual-takeover buttons;
// following a web overview (-url) the window stays read-only.
func RunNative(ctx context.Context, src Source) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	hub := NewHub()
	go hub.Run(ctx, src)
	ctl, _ := src.(Control)

	// Crash logs and window state go under the user config dir in this name.
	mygo.App.SetName("agentmgr-overview")
	mygo.App.WhenReady(func() {
		model := ui.NewSignalFunc(BuildPanel(nil, Status{}, false, time.Now()), nil)
		notes := ui.NewSignalFunc(map[string]string{}, nil)
		var win *mygo.Window
		act := func(kind, id string) {
			if ctl == nil {
				return
			}
			setNote := func(text string) {
				win.Update(func() {
					m := map[string]string{}
					for k, v := range notes.Get() {
						m[k] = v
					}
					m[id] = text
					notes.Set(m)
				})
			}
			setNote("Working…")
			go func() { setNote(RunAction(ctx, ctl, kind, id)) }()
		}
		win = mygo.NewWindow(mygo.WindowOptions{
			Title: "agentmgr · Sessions", Width: 380, Height: 900, StateKey: "sessions",
			Content: ui.View(func() { panelView(model, notes, ctl != nil, act) }),
		})
		go feedPanel(ctx, hub, func(v PanelView) { win.Update(func() { model.Set(v) }) })
	})
	stop := context.AfterFunc(ctx, mygo.App.Quit)
	defer stop()
	return mygo.App.Run()
}

// feedPanel pushes a new PanelView whenever the hub changes, and every
// 15 seconds for relative contact times; an unchanged view is not pushed.
func feedPanel(ctx context.Context, hub *Hub, push func(PanelView)) {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	var last *PanelView
	for {
		snap, st, failed, changed := hub.Current()
		v := BuildPanel(snap, st, failed, hub.ServerNow())
		if last == nil || !reflect.DeepEqual(*last, v) {
			push(v)
			last = &v
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-tick.C:
		}
	}
}

var (
	muted    = s.TextColor(s.Palette.TextMuted)
	small    = s.Of(s.FontSize(12), muted)
	cardBase = s.Of(s.Padding(10), s.Gap(4), s.Radius(8), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Surface))
	cardAlert = s.Of(cardBase, s.BorderColor(s.Palette.Danger))
	// dismissStyle is the small icon-only × in a card's top-right corner,
	// square and still large enough to hit.
	dismissStyle = s.Of(s.Width(26), s.Height(26), s.Padding(0), s.Radius(13), s.BorderWidth(0),
		s.FontSize(17), s.LineHeight(1), s.AlignSelf(s.Start), s.Shrink(0), s.Background(s.Transparent),
		s.TextColor(s.Palette.TextMuted), s.Hover(s.Background(s.Palette.Border), s.TextColor(s.Palette.Text)))
	tones = map[string]s.Attr{
		"":     s.Of(s.TextColor(s.Hex("#425b65")), s.Background(s.Hex("#edf2f4"))),
		"good": s.Of(s.TextColor(s.Hex("#17684f")), s.Background(s.Hex("#e4f5ee"))),
		"warn": s.Of(s.TextColor(s.Hex("#87530c")), s.Background(s.Hex("#fff1d9"))),
		"bad":  s.Of(s.TextColor(s.Hex("#963c26")), s.Background(s.Hex("#fcece6"))),
	}
	badgeBase = s.Of(s.FontSize(12), s.FontWeight(s.Semibold), s.PaddingX(6), s.PaddingY(2), s.Radius(5))
)

// panelView is the whole window: a header with the connection state, then a
// scroll view whose content is remade on each change. The scroll view itself
// lasts, so the scroll position survives updates.
func panelView(model *ui.Signal[PanelView], notes *ui.Signal[map[string]string], control bool, act func(kind, id string)) {
	ui.Column().Style(s.Grow(1), s.Padding(12), s.Gap(8)).Children(func() {
		ui.Dynamic(func() { panelHeader(model.Get(), control) })
		ui.ScrollView().Style(s.Grow(1), s.Gap(8)).Children(func() {
			ui.Dynamic(func() { panelList(model.Get(), notes.Get(), control, act) })
		})
		if control {
			ui.Text("Take control opens the agent's own CLI in a terminal on the worker's host. Includes sessions closed in the last 24 hours.").Style(small)
		} else {
			ui.Text("Read only. Includes sessions closed in the last 24 hours.").Style(small)
		}
	})
}

func panelHeader(v PanelView, control bool) {
	ui.Row().Style(s.Gap(8)).Children(func() {
		ui.Column().Style(s.Grow(1)).Children(func() {
			label := "agentmgr · read only"
			if control {
				label = "agentmgr · local control"
			}
			ui.Text(label).Style(s.FontSize(12), s.FontWeight(s.Bold), s.TextColor(s.Hex("#2f8f6f")))
			ui.Text("Sessions").Style(s.FontSize(22), s.FontWeight(s.Bold))
		})
		ui.Column().Style(s.Gap(2)).Children(func() {
			ui.Text(v.State).Style(badgeBase, tones[v.Tone])
			if v.AsOf != "" {
				ui.Text(v.AsOf).Style(small)
			}
		})
	})
	if v.Notice != "" {
		ui.Text(v.Notice).Style(s.FontSize(13), s.Padding(8), s.Radius(6), tones["warn"])
	}
	if v.Counts != "" {
		ui.Text(v.Counts).Style(s.FontSize(13), muted)
	}
}

func panelList(v PanelView, notes map[string]string, control bool, act func(kind, id string)) {
	ui.Column().Style(s.Gap(8), s.When(v.Stale, s.Opacity(0.55))).Children(func() {
		switch {
		case v.Empty:
			ui.Text("No open or recently closed sessions.").Style(muted)
		case len(v.Groups) == 0:
			ui.Text("Waiting for the first snapshot…").Style(muted)
		}
		for _, g := range v.Groups {
			title := ui.Text(g.Title+" · "+strconv.Itoa(len(g.Cards))).Style(s.FontSize(15), s.FontWeight(s.Bold), s.PaddingY(4))
			if g.Attention {
				title.Style(s.TextColor(s.Palette.Danger))
			}
			for _, c := range g.Cards {
				panelCardView(c, notes[c.Key], control, act)
			}
		}
	})
}

func panelCardView(c PanelCard, note string, control bool, act func(kind, id string)) {
	style := cardBase
	if c.Attention {
		style = cardAlert
	}
	ui.Column().Style(style).Children(func() {
		ui.Row().Style(s.Gap(6)).Children(func() {
			ui.Text(c.Title).Style(s.Grow(1), s.Shrink(1), s.FontSize(15), s.FontWeight(s.Bold))
			ui.Text(c.ID).Style(small)
			if d := c.Dismiss; control && d != nil {
				ui.Button(d.Label).Style(dismissStyle).Label(c.DismissName).Tooltip(c.DismissName).
					Disabled(!d.Enabled).OnClick(func() { act(d.Kind, c.Key) })
			}
		})
		ui.Text(c.Meta).Style(small)
		ui.Row().Style(s.Gap(4), s.Wrap(true)).Children(func() {
			for _, b := range c.Badges {
				ui.Text(b.Text).Style(badgeBase, tones[b.Tone])
			}
		})
		ui.Text(c.Contact).Style(small)
		if c.Milestone != "" {
			ui.Text("✓ " + c.Milestone).Style(s.FontSize(13))
			ui.Text(c.Source).Style(small)
		}
		if !control {
			return
		}
		if len(c.Actions) > 0 {
			ui.Row().Style(s.Gap(6), s.Wrap(true)).Children(func() {
				for _, a := range c.Actions {
					ui.Button(a.Label).Disabled(!a.Enabled).OnClick(func() { act(a.Kind, c.Key) })
				}
			})
		}
		if c.Hint != "" {
			ui.Text(c.Hint).Style(small)
		}
		if note != "" {
			ui.Text(note).Style(s.FontSize(12), s.Padding(6), s.Radius(6), tones["warn"])
		}
	})
}
