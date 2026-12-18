package opencodectl

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

const (
	rootSession  = "ses_0123456789abABCDEFGHIJKLMN"
	childSession = "ses_0123456789acOPQRSTUVWXYZab"
)

// TestNoticesRegisterRootsAndQueueOnce checks the OpenCode side of scheduled
// results: only root sessions get a project registration (so subagent
// sessions cannot bind schedules), and a notice is queued, never sent as an
// interrupting prompt, with one message id across retries.
func TestNoticesRegisterRootsAndQueueOnce(t *testing.T) {
	var mu sync.Mutex
	var posts []map[string]any
	fail := 1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pw, ok := r.BasicAuth(); !ok || pw != "pw" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/session/"+rootSession:
			_, _ = io.WriteString(w, `{"data":{"id":"`+rootSession+`","directory":"/work/project"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/session/"+childSession:
			_, _ = io.WriteString(w, `{"data":{"id":"`+childSession+`","parentID":"`+rootSession+`","directory":"/work/project"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/session/"+rootSession+"/prompt":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			posts = append(posts, body)
			f := fail
			fail--
			mu.Unlock()
			if f > 0 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			_, _ = io.WriteString(w, `{}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	state := t.TempDir()
	b := &Bridge{URL: srv.URL, Password: "pw", HTTP: srv.Client(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), StateDir: state, Dir: "/fallback"}
	ctx := context.Background()

	if err := b.registerSession(ctx, rootSession); err != nil {
		t.Fatal(err)
	}
	if r, err := b.sessions().Registration(rootSession); err != nil || r.Cwd != "/work/project" {
		t.Fatalf("root registration %+v %v", r, err)
	}
	if err := b.registerSession(ctx, childSession); err == nil {
		t.Fatal("child session registered")
	}
	if _, err := b.sessions().Registration(childSession); err == nil {
		t.Fatal("child session has a registration")
	}

	b.postNotice(ctx, rootSession, protocol.ScheduledResult{RunID: "run_1", AttemptID: "attempt_1", Outcome: "replied", Text: "done"})
	mu.Lock()
	defer mu.Unlock()
	if len(posts) != 2 {
		t.Fatalf("posts %d, want a failed post and one retry", len(posts))
	}
	if posts[0]["id"] != posts[1]["id"] || posts[0]["id"] == "" {
		t.Fatalf("retry changed the message id: %v / %v", posts[0]["id"], posts[1]["id"])
	}
	if posts[1]["delivery"] != "queue" {
		t.Fatalf("delivery %v", posts[1]["delivery"])
	}
	text, _ := posts[1]["text"].(string)
	if !strings.HasPrefix(text, "[agentmgr scheduled result · run run_1 · attempt attempt_1]") || !strings.Contains(text, "get_scheduled_result") {
		t.Fatalf("notice %q", text)
	}
}
