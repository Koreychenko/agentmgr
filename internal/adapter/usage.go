package adapter

import (
	"sort"
	"sync"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

// UsageTracker accumulates a worker's token use by model and its subagents.
// It is safe for concurrent use.
type UsageTracker struct {
	// SubagentsCounted means the agent's own per-model counts already include
	// its subagents (Claude); otherwise subagent tokens are added to their model.
	SubagentsCounted bool

	mu      sync.Mutex
	model   string
	base    map[string]protocol.Tokens // cumulative counts as last reported
	pending map[string]map[string]protocol.Tokens
	order   []string
	subs    map[string]*protocol.SubagentUsage
}

func (u *UsageTracker) init() {
	if u.base == nil {
		u.base = map[string]protocol.Tokens{}
		u.pending = map[string]map[string]protocol.Tokens{}
		u.subs = map[string]*protocol.SubagentUsage{}
	}
}

// SetModel records the worker's current main model.
func (u *UsageTracker) SetModel(model string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	if model != "" {
		u.model = model
	}
}

// Add adds tokens used by model.
func (u *UsageTracker) Add(model string, t protocol.Tokens) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	u.base[model] = u.base[model].Add(t)
}

// Set replaces the cumulative count of model.
func (u *UsageTracker) Set(model string, t protocol.Tokens) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	u.base[model] = t
}

// SetPending records a provisional count under key (e.g. a message id) that
// is shown until ReplaceAll supersedes it; a repeated key overwrites.
func (u *UsageTracker) SetPending(key, model string, t protocol.Tokens) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	u.pending[key] = map[string]protocol.Tokens{model: t}
}

// ReplaceAll sets the cumulative counts of all models and drops pending counts.
func (u *UsageTracker) ReplaceAll(byModel map[string]protocol.Tokens) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	u.base = map[string]protocol.Tokens{}
	for m, t := range byModel {
		u.base[m] = t
	}
	u.pending = map[string]map[string]protocol.Tokens{}
}

// Subagent updates a subagent by id: empty fields and a zero token count keep
// earlier values.
func (u *UsageTracker) Subagent(s protocol.SubagentUsage) {
	if s.ID == "" {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	cur := u.subs[s.ID]
	if cur == nil {
		cur = &protocol.SubagentUsage{ID: s.ID}
		u.subs[s.ID] = cur
		u.order = append(u.order, s.ID)
	}
	if s.Type != "" {
		cur.Type = s.Type
	}
	if s.Model != "" {
		cur.Model = s.Model
	}
	if s.Status != "" {
		cur.Status = s.Status
	}
	if s.Tokens > 0 {
		cur.Tokens = s.Tokens
	}
}

// HasSubagent reports whether id is a known subagent.
func (u *UsageTracker) HasSubagent(id string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	_, ok := u.subs[id]
	return ok
}

// Snapshot returns the current usage.
func (u *UsageTracker) Snapshot() *protocol.Usage {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.init()
	by := map[string]protocol.Tokens{}
	for m, t := range u.base {
		by[m] = t
	}
	for _, p := range u.pending {
		for m, t := range p {
			by[m] = by[m].Add(t)
		}
	}
	out := &protocol.Usage{Model: u.model, UpdatedAt: time.Now().UTC()}
	for _, id := range u.order {
		s := *u.subs[id]
		out.Subagents = append(out.Subagents, s)
		if !u.SubagentsCounted && s.Tokens > 0 {
			by[s.Model] = by[s.Model].Add(protocol.Tokens{Total: s.Tokens})
		}
	}
	if u.model != "" {
		if _, ok := by[u.model]; !ok {
			by[u.model] = protocol.Tokens{}
		}
	}
	for m, t := range by {
		out.Models = append(out.Models, protocol.ModelUsage{Model: m, Tokens: t})
		out.Total = out.Total.Add(t)
	}
	sort.Slice(out.Models, func(i, j int) bool { return out.Models[i].Model < out.Models[j].Model })
	return out
}
