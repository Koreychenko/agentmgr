package claude

import (
	"encoding/json"
	"os/exec"
	"strings"
	"testing"

	"github.com/koreychenko/agentmgr/internal/adapter"
)

func TestHookSettingsOnlyAddPermissionRequestHook(t *testing.T) {
	spec := adapter.StartSpec{SessionID: "ses_1", Prompt: "p", SelfBinary: "/opt/agent mgr/it's/agentmgr", SupervisorSocket: "/run/sup.sock"}
	b, _ := json.Marshal(hookSettings(spec))
	var got map[string]any
	_ = json.Unmarshal(b, &got)
	if len(got) != 1 || got["hooks"] == nil {
		t.Fatalf("settings must only add hooks (no permissions, mode or other keys): %s", b)
	}
	hooks := got["hooks"].(map[string]any)
	if len(hooks) != 1 || hooks["PermissionRequest"] == nil {
		t.Fatalf("only a PermissionRequest hook expected: %s", b)
	}
	entry := hooks["PermissionRequest"].([]any)[0].(map[string]any)
	h := entry["hooks"].([]any)[0].(map[string]any)
	if entry["matcher"] != "*" || h["type"] != "command" || h["timeout"].(float64) != permissionHookTimeout {
		t.Fatalf("hook = %s", b)
	}
	// The command must survive the shell with every argument intact.
	cmd := h["command"].(string)
	out, err := exec.Command("sh", "-c", "printf '%s\\n' "+cmd).Output()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{spec.SelfBinary, "worker-tools", "--permission-hook", "--session", "ses_1", "--socket", "/run/sup.sock"}
	if got := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n"); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("shell words = %q, want %q", got, want)
	}
}

// A prompt-less resume (return after a manual takeover) also gets a no-op
// SessionStart hook, whose frames confirm the resumed session ID.
func TestHookSettingsPromptlessResumeAddsSessionStart(t *testing.T) {
	spec := adapter.StartSpec{SessionID: "ses_1", ResumeSessionID: "bf93b17c-f870-4822-a59e-fdb58daaa208", SelfBinary: "/x", SupervisorSocket: "/s"}
	hooks := hookSettings(spec)["hooks"].(map[string]any)
	if _, ok := hooks["SessionStart"]; !ok || hooks["PermissionRequest"] == nil {
		t.Fatalf("hooks: %v", hooks)
	}
}
