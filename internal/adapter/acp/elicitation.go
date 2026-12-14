package acp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/koreychenko/agentmgr/internal/adapter"
	"github.com/koreychenko/agentmgr/internal/protocol"
)

// Form elicitation (ACP elicitation/create, mode "form"): the agent asks the
// user to fill a flat JSON-Schema object. agentmgr turns every visible field
// into one question for the controller and answers the request once all of
// them are answered. A companion "<key>_custom" string (OpenCode's "type your
// own answer") is not asked separately: an answer that matches none of the
// field's options goes there. An answer that cannot be used (no matching
// option without a free-text companion, a malformed number or boolean, an
// empty required value) is accepted, and the field is asked again as a new
// question that names the problem, because the controller's answer is final
// once it is recorded.

type elicitField struct {
	key         string
	typ         string // string, number, integer, boolean, array
	title       string
	description string
	options     []elicitOption
	custom      string // companion free-text key, if any
	required    bool
	min, max    *float64
}

type elicitOption struct {
	value string
	title string
}

type elicitation struct {
	id      json.RawMessage
	native  string
	message string
	fields  []*elicitField
	content map[string]any
	open    map[string]string // question native id -> field key
	asked   map[string]int    // field key -> times asked
	done    bool
}

// parseElicitation reads a form request; ok is false for anything agentmgr
// cannot present (a mode other than form, nested schemas).
func parseElicitation(params json.RawMessage) (sessionID, message string, fields []*elicitField, ok bool) {
	var p struct {
		Mode            string          `json:"mode"`
		SessionID       string          `json:"sessionId"`
		Message         string          `json:"message"`
		RequestedSchema json.RawMessage `json:"requestedSchema"`
	}
	if json.Unmarshal(params, &p) != nil || p.Mode != "form" {
		return p.SessionID, p.Message, nil, false
	}
	var schema struct {
		Type       string                     `json:"type"`
		Properties map[string]json.RawMessage `json:"properties"`
		Required   []string                   `json:"required"`
	}
	if json.Unmarshal(p.RequestedSchema, &schema) != nil || (schema.Type != "" && schema.Type != "object") {
		return p.SessionID, p.Message, nil, false
	}
	required := map[string]bool{}
	for _, k := range schema.Required {
		required[k] = true
	}
	keys := objectKeys(p.RequestedSchema, "properties")
	for _, k := range keys {
		if base, found := strings.CutSuffix(k, "_custom"); found {
			if _, ok := schema.Properties[base]; ok {
				continue // asked together with its base field
			}
		}
		var prop struct {
			Type        string          `json:"type"`
			Title       string          `json:"title"`
			Description string          `json:"description"`
			Enum        []any           `json:"enum"`
			OneOf       []enumOption    `json:"oneOf"`
			AnyOf       []enumOption    `json:"anyOf"`
			Items       json.RawMessage `json:"items"`
			Minimum     *float64        `json:"minimum"`
			Maximum     *float64        `json:"maximum"`
		}
		if json.Unmarshal(schema.Properties[k], &prop) != nil {
			return p.SessionID, p.Message, nil, false
		}
		f := &elicitField{key: k, typ: prop.Type, title: prop.Title, description: prop.Description,
			required: required[k], min: prop.Minimum, max: prop.Maximum}
		switch prop.Type {
		case "string":
			f.options = enumOptions(prop.Enum, append(prop.OneOf, prop.AnyOf...))
		case "array":
			var items struct {
				Enum  []any        `json:"enum"`
				OneOf []enumOption `json:"oneOf"`
				AnyOf []enumOption `json:"anyOf"`
			}
			_ = json.Unmarshal(prop.Items, &items)
			f.options = enumOptions(items.Enum, append(items.OneOf, items.AnyOf...))
		case "number", "integer", "boolean":
		default:
			return p.SessionID, p.Message, nil, false
		}
		if c := k + "_custom"; schema.Properties[c] != nil && (f.typ == "string" || f.typ == "array") {
			f.custom = c
		}
		fields = append(fields, f)
	}
	return p.SessionID, p.Message, fields, true
}

type enumOption struct {
	Const any    `json:"const"`
	Title string `json:"title"`
}

func enumOptions(enum []any, titled []enumOption) []elicitOption {
	var out []elicitOption
	for _, v := range enum {
		s := fmt.Sprint(v)
		out = append(out, elicitOption{value: s, title: s})
	}
	for _, o := range titled {
		s := fmt.Sprint(o.Const)
		out = append(out, elicitOption{value: s, title: firstNonEmpty(o.Title, s)})
	}
	return out
}

// objectKeys returns the keys of the object at raw[field] in document order.
func objectKeys(raw json.RawMessage, field string) []string {
	var outer map[string]json.RawMessage
	if json.Unmarshal(raw, &outer) != nil {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(outer[field]))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil
	}
	var keys []string
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return keys
		}
		k, _ := t.(string)
		var skip json.RawMessage
		if dec.Decode(&skip) != nil {
			return keys
		}
		keys = append(keys, k)
	}
	return keys
}

// question renders field f as a controller question; problem explains why it
// is asked again.
func (e *elicitation) question(f *elicitField, problem string) adapter.Event {
	var b strings.Builder
	if problem != "" {
		b.WriteString(problem + "\n\n")
	}
	if e.message != "" {
		b.WriteString(e.message)
		if len(e.fields) > 1 {
			fmt.Fprintf(&b, " (%d fields; this is %q)", len(e.fields), f.key)
		}
		b.WriteString("\n")
	}
	head := firstNonEmpty(f.title, f.key)
	if f.description != "" && f.description != head {
		b.WriteString(head + ": " + f.description)
	} else {
		b.WriteString(head)
	}
	var hint string
	switch {
	case f.typ == "array" && len(f.options) > 0:
		hint = "Choose one or more of the options, separated by commas"
		if f.custom != "" {
			hint += "; anything that matches no option is passed on as your own answer"
		}
	case len(f.options) > 0 && f.custom != "":
		hint = "Choose one of the options or type your own answer"
	case len(f.options) > 0:
		hint = "Choose exactly one of the options"
	case f.typ == "boolean":
		hint = "Answer yes or no"
	case f.typ == "number" || f.typ == "integer":
		hint = "Answer with a number"
		if f.typ == "integer" {
			hint = "Answer with a whole number"
		}
	}
	if hint != "" {
		b.WriteString("\n(" + hint + ".)")
	}
	var opts []string
	switch {
	case len(f.options) > 0:
		for _, o := range f.options {
			opts = append(opts, o.title)
		}
	case f.typ == "boolean":
		opts = []string{"yes", "no"}
	}
	e.asked[f.key]++
	id := fmt.Sprintf("%s/%s", e.native, f.key)
	if n := e.asked[f.key]; n > 1 {
		id = fmt.Sprintf("%s#%d", id, n)
	}
	e.open[id] = f.key
	return adapter.Event{Kind: adapter.Question, NativeID: id, Text: b.String(), Options: opts}
}

// apply records the answer to field f; problem is set when it cannot be used.
func (e *elicitation) apply(f *elicitField, text string) (problem string) {
	t := strings.TrimSpace(text)
	match := func(s string) (string, bool) {
		for _, o := range f.options {
			if strings.EqualFold(s, o.value) || strings.EqualFold(s, o.title) {
				return o.value, true
			}
		}
		return "", false
	}
	switch f.typ {
	case "string":
		if len(f.options) == 0 {
			if t == "" && f.required {
				return "An answer is required."
			}
			e.content[f.key] = text
			return ""
		}
		if v, ok := match(t); ok {
			e.content[f.key] = v
			return ""
		}
		if f.custom != "" && t != "" {
			e.content[f.custom] = text
			return ""
		}
		return fmt.Sprintf("The answer %q matches none of the options.", text)
	case "array":
		var values []string
		var other []string
		for _, part := range strings.FieldsFunc(t, func(r rune) bool { return r == ',' || r == '\n' }) {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if len(f.options) == 0 {
				values = append(values, part)
			} else if v, ok := match(part); ok {
				values = append(values, v)
			} else {
				other = append(other, part)
			}
		}
		if len(other) > 0 {
			if f.custom == "" {
				return fmt.Sprintf("%q matches none of the options.", strings.Join(other, ", "))
			}
			e.content[f.custom] = strings.Join(other, ", ")
		}
		if len(values) == 0 && len(other) == 0 && f.required {
			return "Choose at least one option."
		}
		if values == nil {
			values = []string{}
		}
		e.content[f.key] = values
		return ""
	case "boolean":
		switch strings.ToLower(t) {
		case "yes", "y", "true", "1", "да":
			e.content[f.key] = true
		case "no", "n", "false", "0", "нет":
			e.content[f.key] = false
		default:
			return fmt.Sprintf("%q is not yes or no.", text)
		}
		return ""
	default: // number, integer
		v, err := strconv.ParseFloat(t, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || (f.typ == "integer" && v != math.Trunc(v)) {
			return fmt.Sprintf("%q is not a valid %s.", text, f.typ)
		}
		if (f.min != nil && v < *f.min) || (f.max != nil && v > *f.max) {
			return fmt.Sprintf("%v is out of the allowed range.", v)
		}
		if f.typ == "integer" {
			e.content[f.key] = int64(v)
		} else {
			e.content[f.key] = v
		}
		return ""
	}
}

func (e *elicitation) field(key string) *elicitField {
	for _, f := range e.fields {
		if f.key == key {
			return f
		}
	}
	return nil
}

// elicit handles elicitation/create from the agent.
func (w *worker) elicit(m rpcMessage) {
	sid, message, fields, ok := parseElicitation(m.Params)
	if !ok {
		// Not a form agentmgr can present: the agent continues without it.
		_ = w.reply(m.ID, map[string]any{"action": "decline"})
		return
	}
	key := string(m.ID)
	e := &elicitation{id: m.ID, native: "elicitation-" + nativeID(m.ID), message: message, fields: fields,
		content: map[string]any{}, open: map[string]string{}, asked: map[string]int{}}
	w.mu.Lock()
	if w.interrupting || !w.busy || sid != w.sessionID {
		w.mu.Unlock()
		_ = w.reply(m.ID, map[string]any{"action": "cancel"})
		return
	}
	if len(fields) == 0 {
		w.mu.Unlock()
		_ = w.reply(m.ID, map[string]any{"action": "accept", "content": map[string]any{}})
		return
	}
	w.elicits[key] = e
	events := make([]adapter.Event, 0, len(fields))
	for _, f := range fields {
		events = append(events, e.question(f, ""))
	}
	w.mu.Unlock()
	for _, ev := range events {
		w.emitElicitQuestion(key, ev)
	}
}

func (w *worker) emitElicitQuestion(key string, ev adapter.Event) {
	qid := ev.NativeID
	ev.Respond = func(r adapter.Reply) error { return w.answerElicit(key, qid, r) }
	w.em.Emit(ev)
}

func (w *worker) answerElicit(key, qid string, r adapter.Reply) error {
	w.mu.Lock()
	e := w.elicits[key]
	if e == nil || e.done {
		w.mu.Unlock()
		return protocol.Errorf(protocol.ErrQuestionClosed, "the agent no longer waits for this answer")
	}
	fieldKey, ok := e.open[qid]
	if !ok {
		w.mu.Unlock()
		return protocol.Errorf(protocol.ErrQuestionClosed, "the agent no longer waits for this answer")
	}
	delete(e.open, qid)
	if r.Cancel {
		withdrawn := e.withdraw()
		delete(w.elicits, key)
		w.mu.Unlock()
		w.cancelQuestions(withdrawn)
		return w.reply(e.id, map[string]any{"action": "cancel"})
	}
	f := e.field(fieldKey)
	if problem := e.apply(f, r.Text); problem != "" {
		again := e.question(f, "Your previous answer could not be used: "+problem)
		w.mu.Unlock()
		w.emitElicitQuestion(key, again)
		return nil
	}
	if len(e.open) > 0 {
		w.mu.Unlock()
		return nil
	}
	e.done = true
	delete(w.elicits, key)
	w.mu.Unlock()
	return w.reply(e.id, map[string]any{"action": "accept", "content": e.content})
}

// withdraw closes e and returns the questions still open (w.mu held).
func (e *elicitation) withdraw() []string {
	e.done = true
	ids := make([]string, 0, len(e.open))
	for id := range e.open {
		ids = append(ids, id)
	}
	e.open = map[string]string{}
	return ids
}

func (w *worker) cancelQuestions(ids []string) {
	for _, id := range ids {
		w.em.Emit(adapter.Event{Kind: adapter.QuestionCancelled, NativeID: id})
	}
}

// closeElicits withdraws elicitations the agent can no longer use and answers
// them with the cancel action.
func (w *worker) closeElicits(es map[string]*elicitation) {
	for _, e := range es {
		w.mu.Lock()
		ids := e.withdraw()
		w.mu.Unlock()
		w.cancelQuestions(ids)
		_ = w.reply(e.id, map[string]any{"action": "cancel"})
	}
}
