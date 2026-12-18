package acp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

// fakeAgent is a scripted ACP agent run by re-executing the test binary with
// ACP_FAKE_AGENT=1. Every received line is appended to $ACP_FAKE_LOG.
// ACP_FAKE_MODE selects handshake variants; the prompt text selects a turn.
func fakeAgent() {
	mode := os.Getenv("ACP_FAKE_MODE")
	if p := os.Getenv("ACP_FAKE_ENVLOG"); p != "" {
		_ = os.WriteFile(p, []byte(strings.Join(os.Environ(), "\n")), 0o600)
	}
	logf, _ := os.OpenFile(os.Getenv("ACP_FAKE_LOG"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	var wmu sync.Mutex
	out := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	var mu sync.Mutex
	waiting := map[string]chan json.RawMessage{} // our requests to the client
	cancelled := make(chan struct{}, 1)
	nextID := 0
	ask := func(method string, params any) json.RawMessage {
		mu.Lock()
		nextID++
		id := nextID
		ch := make(chan json.RawMessage, 1)
		waiting[fmt.Sprint(id)] = ch
		mu.Unlock()
		out(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
		return <-ch
	}
	update := func(sid string, u map[string]any) {
		out(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": sid, "update": u}})
	}
	chunk := func(sid, text string) {
		update(sid, map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}})
	}
	sid := "fake-session"
	if mode == "oc" {
		sid = "ses_0123456789abABCDEFGHIJklmn"
	}
	steerCh := make(chan string, 1)
	var steerable bool

	prompt := func(id json.RawMessage, text string) {
		result := map[string]any{"stopReason": "end_turn"}
		switch {
		case strings.Contains(text, "HELLO"):
			chunk(sid, "hello ")
			update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "ls", "kind": "execute", "status": "pending"})
			update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"})
			chunk(sid, "world")
			result["usage"] = map[string]any{"inputTokens": 100, "cachedReadTokens": 20, "outputTokens": 10, "thoughtTokens": 5, "totalTokens": 115}
		case strings.Contains(text, "ELICITWITHDRAW"):
			mu.Lock()
			nextID++
			eid := nextID
			ch := make(chan json.RawMessage, 1)
			waiting[fmt.Sprint(eid)] = ch
			mu.Unlock()
			out(map[string]any{"jsonrpc": "2.0", "id": eid, "method": "elicitation/create", "params": map[string]any{
				"mode": "form", "sessionId": sid, "message": "Pick",
				"requestedSchema": map[string]any{"type": "object", "properties": map[string]any{"x": map[string]any{"type": "string"}}}}})
			time.Sleep(200 * time.Millisecond)
			out(map[string]any{"jsonrpc": "2.0", "method": "$/cancel_request", "params": map[string]any{"requestId": eid}})
			chunk(sid, string(<-ch))
		case strings.Contains(text, "ELICITBAD"):
			r := ask("elicitation/create", map[string]any{"mode": "url", "sessionId": sid, "message": "open", "url": "https://x"})
			chunk(sid, string(r))
		case strings.Contains(text, "ELICIT"):
			// Keys deliberately out of alphabetical order: questions follow the document.
			schema := json.RawMessage(`{"type":"object","required":["color","n"],"properties":{
				"color":{"type":"string","title":"Colour","description":"Pick a colour","oneOf":[{"const":"r","title":"Red"},{"const":"b","title":"Blue"}]},
				"color_custom":{"type":"string"},
				"ok":{"type":"boolean","title":"Proceed?"},
				"n":{"type":"integer","minimum":1,"maximum":5},
				"tags":{"type":"array","items":{"enum":["a","b","c"]}}}}`)
			r := ask("elicitation/create", map[string]any{"mode": "form", "sessionId": sid, "message": "Need input", "requestedSchema": schema})
			chunk(sid, string(r))
		case strings.Contains(text, "OCDENY"):
			r := ask("session/request_permission", map[string]any{"sessionId": sid,
				"toolCall": map[string]any{"toolCallId": "p1", "title": "rm", "kind": "execute"},
				"options": []map[string]any{
					{"optionId": "once", "name": "Allow once", "kind": "allow_once"},
					{"optionId": "always", "name": "Always allow", "kind": "allow_always"},
					{"optionId": "reject", "name": "Reject", "kind": "reject_once"},
				}})
			chunk(sid, "partial ")
			if strings.Contains(string(r), `"reject"`) {
				result["stopReason"] = "cancelled" // OpenCode ends the turn on a plain reject
			}
		case strings.Contains(text, "CHILDREN"):
			childUpdate := func(status string) {
				out(map[string]any{"jsonrpc": "2.0", "method": "opencode/session/child_update", "params": map[string]any{
					"rootSessionId": sid, "childSessionId": "ses_child", "type": "status", "status": status}})
			}
			childUpdate("created")
			childUpdate("running")
			chunk(sid, "launched")
			go func() {
				time.Sleep(300 * time.Millisecond)
				out(map[string]any{"jsonrpc": "2.0", "method": "opencode/session/child_update", "params": map[string]any{
					"rootSessionId": "other-root", "childSessionId": "ses_x", "type": "status", "status": "running"}})
				childUpdate("completed")
			}()
		case strings.Contains(text, "STEERHOLD"):
			mu.Lock()
			steerable = true
			mu.Unlock()
			select {
			case s := <-steerCh:
				update(sid, map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": "m1", "content": map[string]any{"type": "text", "text": "before"}})
				update(sid, map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": "m2", "content": map[string]any{"type": "text", "text": "steered:" + s}})
			case <-time.After(3 * time.Second):
				chunk(sid, "no steer")
			}
			mu.Lock()
			steerable = false
			mu.Unlock()
		case strings.Contains(text, "NOTOTAL"):
			chunk(sid, "counted")
			result["usage"] = map[string]any{"inputTokens": 100, "cachedReadTokens": 20, "outputTokens": 10}
		case strings.Contains(text, "CHILDPERM"):
			cu := func(status string) {
				out(map[string]any{"jsonrpc": "2.0", "method": "opencode/session/child_update", "params": map[string]any{
					"rootSessionId": sid, "childSessionId": "ses_child", "type": "status", "status": status}})
			}
			cu("running")
			go func() {
				// The subagent asks just before the parent's turn ends and
				// finishes once it has its answer.
				r := ask("session/request_permission", map[string]any{"sessionId": sid,
					"_meta":    map[string]any{"opencode/child-session": map[string]any{"sessionId": "ses_child"}},
					"toolCall": map[string]any{"toolCallId": "c1", "title": "touch", "kind": "execute"},
					"options":  []map[string]any{{"optionId": "once", "name": "Allow once", "kind": "allow_once"}, {"optionId": "reject", "name": "Reject", "kind": "reject_once"}}})
				chunk(sid, "child got "+string(r))
				cu("completed")
			}()
			time.Sleep(100 * time.Millisecond)
			chunk(sid, "parent done")
		case strings.Contains(text, "USAGE"):
			chunk(sid, "counted")
			result["usage"] = map[string]any{"inputTokens": 100, "cachedReadTokens": 20, "outputTokens": 10, "totalTokens": 130}
		case strings.Contains(text, "PROVERR"):
			out(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32603, "message": "Internal error",
				"data": map[string]any{"errorName": "provider.internal", "status": 500}}})
			return
		case strings.Contains(text, "PERMNOONCE"):
			r := ask("session/request_permission", map[string]any{"sessionId": sid,
				"toolCall": map[string]any{"toolCallId": "p1", "title": "rm -rf x", "kind": "execute", "rawInput": map[string]any{"command": "rm -rf x"}},
				"options": []map[string]any{
					{"optionId": "aa", "name": "Allow always", "kind": "allow_always"},
					{"optionId": "ra", "name": "Reject always", "kind": "reject_always"},
				}})
			chunk(sid, string(r))
		case strings.Contains(text, "PERM"):
			r := ask("session/request_permission", map[string]any{"sessionId": sid,
				"toolCall": map[string]any{"toolCallId": "p1", "title": "rm -rf x", "kind": "execute", "rawInput": map[string]any{"command": "rm -rf x"}},
				"options": []map[string]any{
					{"optionId": "aa", "name": "Allow always", "kind": "allow_always"},
					{"optionId": "ao", "name": "Allow once", "kind": "allow_once"},
					{"optionId": "ra", "name": "Reject always", "kind": "reject_always"},
					{"optionId": "ro", "name": "Reject", "kind": "reject_once"},
				}})
			chunk(sid, string(r))
			select {
			case <-cancelled:
				result["stopReason"] = "cancelled"
			default:
			}
		case strings.Contains(text, "LATEASK"):
			<-cancelled // a tool call already in flight asks after the cancel
			r := ask("session/request_permission", map[string]any{"sessionId": sid,
				"toolCall": map[string]any{"toolCallId": "p2", "title": "late", "kind": "execute"},
				"options":  []map[string]any{{"optionId": "ao", "name": "Allow once", "kind": "allow_once"}}})
			chunk(sid, string(r))
			result["stopReason"] = "cancelled"
		case strings.Contains(text, "FAILLATE"):
			chunk(sid, "Let me look.")
			update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t2", "title": "ls", "status": "pending"})
			update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t2", "status": "completed"})
			chunk(sid, "\n\nAPI failed: 500")
		case strings.Contains(text, "HOLDREFUSE"):
			time.Sleep(300 * time.Millisecond)
			result["stopReason"] = "refusal"
		case strings.Contains(text, "SLOW"):
			chunk(sid, "working")
			<-cancelled
			result["stopReason"] = "cancelled"
		case strings.Contains(text, "HOLD"):
			time.Sleep(300 * time.Millisecond)
			chunk(sid, "first")
		case strings.Contains(text, "SILENT"):
		case strings.Contains(text, "REFUSE"):
			chunk(sid, "no")
			result["stopReason"] = "refusal"
		case strings.Contains(text, "ERROR"):
			out(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32603, "message": "Internal error",
				"data": map[string]any{"details": "provider exploded"}}})
			return
		case strings.Contains(text, "EXIT"):
			chunk(sid, "bye")
			os.Exit(3)
		case strings.Contains(text, "FS"):
			r := ask("fs/read_text_file", map[string]any{"sessionId": sid, "path": "/etc/hostname"})
			chunk(sid, string(r))
		default:
			chunk(sid, "echo:"+text)
		}
		out(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Bytes()
		_, _ = logf.Write(append(append([]byte{}, line...), '\n'))
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		if m.Method == "" {
			mu.Lock()
			ch := waiting[string(m.ID)]
			delete(waiting, string(m.ID))
			mu.Unlock()
			if ch != nil {
				if m.Error != nil {
					ch <- m.Error
				} else {
					ch <- m.Result
				}
			}
			continue
		}
		switch m.Method {
		case "initialize":
			v := 1
			if mode == "v2" {
				v = 2
			}
			res := map[string]any{"protocolVersion": v,
				"agentCapabilities": map[string]any{"loadSession": true}, "authMethods": []any{}}
			if mode == "oc" {
				res["agentCapabilities"] = map[string]any{"loadSession": true,
					"sessionCapabilities": map[string]any{"resume": map[string]any{}, "close": map[string]any{}}}
				res["_meta"] = map[string]any{"steering": map[string]any{"supported": true}}
			}
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": res})
		case "session/resume":
			var p struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(m.Params, &p)
			if mode != "oc" || p.SessionID != sid {
				out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32602, "message": "Invalid params"}})
				continue
			}
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{
				"configOptions": []map[string]any{{"id": "model", "category": "model", "type": "select", "currentValue": "fake/resumed"}}}})
		case "_session/steering":
			var p struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(m.Params, &p)
			mu.Lock()
			ok := steerable
			mu.Unlock()
			outcome := "promptRequired"
			if ok && len(p.Prompt) > 0 {
				steerCh <- p.Prompt[0].Text
				outcome = "injected"
			}
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"outcome": outcome}})
		case "session/new":
			if mode == "auth" {
				out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32000, "message": "Authentication required"}})
				continue
			}
			res := map[string]any{"sessionId": sid, "models": map[string]any{"currentModelId": "fake:model"}}
			if mode == "oc" {
				res = map[string]any{"sessionId": sid, "configOptions": []map[string]any{
					{"id": "model", "category": "model", "type": "select", "currentValue": "fake/oc-model"}}}
			}
			if mode == "autoapprove" {
				res["configOptions"] = []map[string]any{{"id": "auto_approve", "type": "boolean", "currentValue": true, "name": "Auto-approve"}}
			}
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": res})
		case "session/set_config_option":
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"configOptions": []any{}}})
		case "session/prompt":
			var p struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(m.Params, &p)
			text := ""
			if len(p.Prompt) > 0 {
				text = p.Prompt[0].Text
			}
			go prompt(m.ID, text)
		case "session/cancel":
			select {
			case cancelled <- struct{}{}:
			default:
			}
		default:
			if len(m.ID) > 0 {
				out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32601, "message": "unknown"}})
			}
		}
	}
}
