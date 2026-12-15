// Package overview serves a read-only page and the native panel. Its only
// manager capability is a typed, sanitized snapshot Source: no HTTP request is
// ever forwarded to the Unix socket.
package overview

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

//go:embed index.html
var page []byte

//go:embed overview.css
var style []byte

//go:embed overview.js
var script []byte

type snapshotFunc func(context.Context) (protocol.Overview, error)

var hostname = regexp.MustCompile(`(?i)^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$`)

// Serve binds only to IPv4 loopback. serveHost allows a proxy to preserve its
// external Host header; it never changes the listen address.
func Serve(ctx context.Context, port int, serveHost string, src Source) error {
	if port < 1 || port > 65535 {
		return errors.New("overview port must be between 1 and 65535")
	}
	if serveHost != "" && (len(serveHost) > 253 || !hostname.MatchString(serveHost)) {
		return errors.New("-serve-host must be a fully qualified hostname without scheme, port or path")
	}
	l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	hub := NewHub()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go hub.Run(ctx, src)
	srv := &http.Server{
		Handler: handler(serveHost, src.Overview, hub), BaseContext: func(net.Listener) context.Context { return ctx },
		DisableGeneralOptionsHandler: true,
		ReadTimeout:                  5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
	}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func handler(serveHost string, snapshot snapshotFunc, hub *Hub) http.Handler {
	// The manager serializes database access. Don't queue an unbounded
	// number of socket calls behind it if a client floods this listener.
	pending := make(chan struct{}, 4)
	// Streams share one manager subscription; only bound open connections.
	streams := make(chan struct{}, 16)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		host := r.Host
		if name, _, err := net.SplitHostPort(host); err == nil {
			host = name
		}
		if host != "127.0.0.1" && !strings.EqualFold(host, "localhost") && (serveHost == "" || !strings.EqualFold(host, serveHost)) {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		if r.Method != http.MethodGet {
			h.Set("Allow", "GET")
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// Match the entire request target. No path cleaning, query parameters,
		// encoded aliases, filesystem traversal or absolute proxy requests.
		switch r.RequestURI {
		case "/":
			h.Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(page)
		case "/overview.css":
			h.Set("Content-Type", "text/css; charset=utf-8")
			_, _ = w.Write(style)
		case "/overview.js":
			h.Set("Content-Type", "text/javascript; charset=utf-8")
			_, _ = w.Write(script)
		case "/api/overview":
			select {
			case pending <- struct{}{}:
				defer func() { <-pending }()
			default:
				http.Error(w, "Overview busy", http.StatusServiceUnavailable)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			v, err := snapshot(ctx)
			if err != nil {
				http.Error(w, "Overview unavailable", http.StatusServiceUnavailable)
				return
			}
			h.Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(v)
		case "/api/overview/stream":
			select {
			case streams <- struct{}{}:
				defer func() { <-streams }()
			default:
				http.Error(w, "Too many viewers", http.StatusServiceUnavailable)
				return
			}
			rc := http.NewResponseController(w)
			h.Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			deadline := func() error { return rc.SetWriteDeadline(time.Now().Add(10 * time.Second)) }
			_ = deadline()
			_, _ = fmt.Fprint(w, "retry: 2000\n\n")
			_ = hub.WriteStream(r.Context(), deadlineWriter{w, deadline}, func() error {
				if err := rc.Flush(); err != nil {
					return err
				}
				return deadline()
			})
		default:
			http.NotFound(w, r)
		}
	})
}

// deadlineWriter extends the write deadline before each write, so one slow
// viewer cannot hold a stream open forever but an idle one is not cut off.
type deadlineWriter struct {
	w        http.ResponseWriter
	deadline func() error
}

func (d deadlineWriter) Write(p []byte) (int, error) {
	if err := d.deadline(); err != nil {
		return 0, err
	}
	return d.w.Write(p)
}
