package workertools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/link"
)

// Real PermissionRequest hook input from Claude Code 2.1.346 (headless), for
// a Bash call, trimmed to the fields that matter.
const bashHookInput = `{"session_id":"x","cwd":"/tmp/p","permission_mode":"default","hook_event_name":"PermissionRequest",
"tool_name":"Bash","tool_input":{"command":"touch a.txt","description":"Create a.txt"},
"permission_suggestions":[{"type":"addDirectories","directories":["/tmp/p"],"destination":"session"},
{"type":"setMode","mode":"acceptEdits","destination":"session"}]}`

func hookDecision(t *testing.T, input string, call caller) map[string]any {
	t.Helper()
	var in hookInput
	if err := json.Unmarshal([]byte(input), &in); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := writeDecision(&out, decide(context.Background(), call, in)); err != nil {
		t.Fatal(err)
	}
	var env struct {
		HookSpecificOutput struct {
			HookEventName string         `json:"hookEventName"`
			Decision      map[string]any `json:"decision"`
		} `json:"hookSpecificOutput"`
	}
	if err := json.Unmarshal(out.Bytes(), &env); err != nil {
		t.Fatalf("hook output %q: %v", out.String(), err)
	}
	if env.HookSpecificOutput.HookEventName != "PermissionRequest" {
		t.Fatalf("hookEventName = %q", env.HookSpecificOutput.HookEventName)
	}
	return env.HookSpecificOutput.Decision
}

func TestHookForwardsRequestWithNativeSuggestionsVerbatim(t *testing.T) {
	var got link.WorkerRequest
	hookDecision(t, bashHookInput, func(_ context.Context, r link.WorkerRequest) (link.WorkerReply, error) {
		got = r
		return link.WorkerReply{Allow: true}, nil
	})
	if got.Kind != "permission" || got.Action != "Bash" || !strings.Contains(string(got.Input), `"touch a.txt"`) {
		t.Fatalf("request = %+v", got)
	}
	if len(got.PermissionOptions) != 2 {
		t.Fatalf("options = %+v", got.PermissionOptions)
	}
	want := []string{
		`{"type":"addDirectories","directories":["/tmp/p"],"destination":"session"}`,
		`{"type":"setMode","mode":"acceptEdits","destination":"session"}`,
	}
	for i, o := range got.PermissionOptions {
		if string(o.Update) != want[i] {
			t.Fatalf("option %d = %s, want %s", i, o.Update, want[i])
		}
	}
}

func TestHookOneTimeAllowCarriesNoUpdates(t *testing.T) {
	d := hookDecision(t, bashHookInput, func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
		return link.WorkerReply{Allow: true}, nil
	})
	if d["behavior"] != "allow" {
		t.Fatalf("decision = %v", d)
	}
	if _, ok := d["updatedPermissions"]; ok {
		t.Fatalf("one-time allow must not carry permission updates: %v", d)
	}
	if _, ok := d["updatedInput"]; ok {
		t.Fatalf("allow must not rewrite the input: %v", d)
	}
}

func TestHookAllowAppliesOnlyTheChosenUpdate(t *testing.T) {
	chosen := `[{"type":"setMode","mode":"acceptEdits","destination":"session"}]`
	d := hookDecision(t, bashHookInput, func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
		return link.WorkerReply{Allow: true, UpdatedPermissions: json.RawMessage(chosen)}, nil
	})
	var want any
	_ = json.Unmarshal([]byte(chosen), &want)
	if d["behavior"] != "allow" || !reflect.DeepEqual(d["updatedPermissions"], want) {
		t.Fatalf("decision = %v", d)
	}
}

func TestHookDenyAndFailuresDeny(t *testing.T) {
	cases := map[string]caller{
		"deny with message": func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
			return link.WorkerReply{Allow: false, Message: "no"}, nil
		},
		"deny without message": func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
			return link.WorkerReply{}, nil
		},
		"supervisor error": func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
			return link.WorkerReply{}, errors.New("request closed without an answer")
		},
		// A deny never carries updates, even if some were sent.
		"deny ignores updates": func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
			return link.WorkerReply{UpdatedPermissions: json.RawMessage(`[{"type":"setMode","mode":"acceptEdits","destination":"session"}]`)}, nil
		},
	}
	for name, call := range cases {
		d := hookDecision(t, bashHookInput, call)
		if d["behavior"] != "deny" || d["message"] == "" {
			t.Errorf("%s: decision = %v", name, d)
		}
		if _, ok := d["updatedPermissions"]; ok {
			t.Errorf("%s: deny carries updates: %v", name, d)
		}
	}
}

func TestHookRejectsOtherEventsAndMissingTool(t *testing.T) {
	called := false
	call := func(context.Context, link.WorkerRequest) (link.WorkerReply, error) {
		called = true
		return link.WorkerReply{Allow: true}, nil
	}
	for _, in := range []string{
		`{"hook_event_name":"PreToolUse","tool_name":"Bash","tool_input":{}}`,
		`{"hook_event_name":"PermissionRequest","tool_input":{}}`,
		`{"tool_name":"Bash","tool_input":{}}`,
		`{"hook_event_name":"PermissionRequest","tool_name":"Bash","tool_input":null}`,
	} {
		if d := hookDecision(t, in, call); d["behavior"] != "deny" {
			t.Errorf("%s: decision = %v", in, d)
		}
	}
	if called {
		t.Fatal("invalid hook input must not reach the controller")
	}
}

func TestRunPermissionHookDeniesUnreadableInputAndNoSupervisor(t *testing.T) {
	for _, in := range []string{"not json", bashHookInput} {
		var out bytes.Buffer
		err := RunPermissionHook(context.Background(), "s", "/nonexistent/agentmgr.sock", strings.NewReader(in), &out)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), `"behavior":"deny"`) {
			t.Fatalf("input %q: output %q", in, out.String())
		}
	}
}
