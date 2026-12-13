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

	prompt := func(id json.RawMessage, text string) {
		result := map[string]any{"stopReason": "end_turn"}
		switch {
		case strings.Contains(text, "HELLO"):
			chunk(sid, "hello ")
			update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "ls", "kind": "execute", "status": "pending"})
			update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"})
			chunk(sid, "world")
			result["usage"] = map[string]any{"inputTokens": 100, "cachedReadTokens": 20, "outputTokens": 10, "thoughtTokens": 5, "totalTokens": 115}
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
			out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"protocolVersion": v,
				"agentCapabilities": map[string]any{"loadSession": true}, "authMethods": []any{}}})
		case "session/new":
			if mode == "auth" {
				out(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32000, "message": "Authentication required"}})
				continue
			}
			res := map[string]any{"sessionId": sid, "models": map[string]any{"currentModelId": "fake:model"}}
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
