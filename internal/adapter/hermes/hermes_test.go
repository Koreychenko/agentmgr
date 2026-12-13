package hermes

import (
	"reflect"
	"testing"
	"time"
)

func TestHermesProfile(t *testing.T) {
	p := profile()
	if want := []string{"acp"}; !reflect.DeepEqual(p.Args, want) {
		t.Fatalf("argv = %q, want %q", p.Args, want)
	}
	if !p.WorkerTools {
		t.Fatal("Hermes registers session/new mcpServers; worker-tools must be attached")
	}
	if !p.UsageCumulative || p.PermissionTimeout != 60*time.Second || p.SilentFailures || p.FailureText == nil {
		t.Fatalf("profile = %+v", p)
	}
}

func TestFailureText(t *testing.T) {
	for text, want := range map[string]bool{
		"API call failed after 3 retries: HTTP 500: boom":    true,
		"Billing or credits exhausted: add credits":          true,
		"The API call failed after 3 retries, so I gave up.": false,
		"Done.": false,
	} {
		if got := isFailure(text); got != want {
			t.Errorf("isFailure(%q) = %v", text, got)
		}
	}
}

func TestEnvDropsYOLO(t *testing.T) {
	got := profile().Env([]string{"HOME=/h", "HERMES_YOLO_MODE=1", "PATH=/bin", "HERMES_HOME=/x"})
	if want := []string{"HOME=/h", "PATH=/bin", "HERMES_HOME=/x"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("env = %q, want %q", got, want)
	}
}
