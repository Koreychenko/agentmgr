package overview

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func TestReadOnlyBoundary(t *testing.T) {
	calls := 0
	h := handler("desk.example.ts.net", func(ctx context.Context) (protocol.Overview, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("unbounded socket call")
		}
		return protocol.Overview{SnapshotAt: time.Now(), Sessions: []protocol.OverviewSession{}}, nil
	}, NewHub())
	request := func(host, method, path string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, path, nil)
		r.Host = host
		r.Header.Set("X-Forwarded-Host", "localhost")
		r.Header.Set("Origin", "https://elsewhere.example")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Access-Control-Allow-Origin") != "" || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s %s %s: %d %v", host, method, path, w.Code, w.Header())
		}
	}
	for _, path := range []string{"/", "/overview.css", "/overview.js", "/api/overview"} {
		request("127.0.0.1:8787", "GET", path, 200)
		for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD", "CONNECT"} {
			request("localhost", method, path, 405)
		}
	}
	for _, path := range []string{"/v1/sessions", "/v1/snapshot", "/v1/stream", "/v1/events", "/v1/ack", "/v1/hosts/reload",
		"/v1/messages", "/v1/answers", "/v1/permissions", "/v1/interrupts", "/v1/closures", "/v1/runs/r/result", "/v1/overview",
		"/api/overview?all=1", "/api/overview/", "/api/overview/stream?after=0", "/api/overview/stream/", "/v1/overview/stream", "/api/%6fverview", "//api/overview", "/api/../v1/events", "http://agentmgr/api/overview"} {
		request("localhost:8787", "GET", path, 404)
		request("localhost:8787", "POST", path, 405)
	}
	request("desk.example.ts.net", "GET", "/api/overview", 200)
	for _, host := range []string{"evil.example", "localhost.attacker.test", "other.example.ts.net", "desk.example.ts.net.evil.example", "0.0.0.0"} {
		request(host, "GET", "/api/overview", 403)
	}
	if calls != 2 {
		t.Fatalf("%d manager calls; expected only the two allowed snapshot requests", calls)
	}
}

func TestManagerErrorIsPrivate(t *testing.T) {
	h := handler("", func(context.Context) (protocol.Overview, error) {
		return protocol.Overview{}, errors.New("dial unix /private/manager.sock")
	}, NewHub())
	r := httptest.NewRequest(http.MethodGet, "/api/overview", nil)
	r.Host = "127.0.0.1"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 503 || strings.Contains(w.Body.String(), "private") {
		t.Fatalf("manager error response: %d %q", w.Code, w.Body.String())
	}
}
