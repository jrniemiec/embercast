package web

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

// logRequests logs one line per request once it is served: what was asked,
// by whom, and how it went, and whether the public listener served it; there
// also the name the visitor gave (empty when refused) and the visitor ID
// (empty before the notice is accepted).
// Prometheus scrapes are counted but not logged.
func (s *Server) logRequests(next http.Handler, public bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var v *visit
		if public {
			v = &visit{}
			r = r.WithContext(context.WithValue(r.Context(), visitKey{}, v))
		}
		rw := &recorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)
		route := r.Pattern // set by the mux on r itself
		if route == "" {
			route = "none"
		}
		requestsTotal.WithLabelValues(route, strconv.Itoa(rw.status)).Inc()
		if r.URL.Path != "/updates" {
			requestDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
		}
		if r.URL.Path == "/metrics" {
			return // a scrape every 15 s would drown the log
		}
		s.log.Info(elog.MsgRequestServed,
			elog.Method, r.Method, elog.URL, logURL(r.URL),
			elog.Status, rw.status, elog.Bytes, rw.bytes,
			elog.Took, time.Since(start).Round(time.Millisecond).String(),
			elog.Remote, clientIP(r, public), elog.Public, public, elog.User, userOf(r), elog.Visitor, visitorOf(r),
			elog.UserAgent, r.UserAgent(), elog.Referer, r.Referer())
	})
}

// clientIP is who asked. On the public listener every request comes from
// the local Tailscale proxy, which puts the visitor's address first in
// X-Forwarded-For; only that proxy can reach the public listener, so the
// header is trusted there and nowhere else.
func clientIP(r *http.Request, public bool) string {
	if public {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			first, _, _ := strings.Cut(xff, ",")
			if ip := strings.TrimSpace(first); ip != "" {
				return ip
			}
		}
	}
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return ip
}

// recorder keeps the status and body size a handler wrote.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int
	wrote  bool
}

func (rw *recorder) WriteHeader(code int) {
	if !rw.wrote {
		rw.status, rw.wrote = code, true
	}
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *recorder) Write(b []byte) (int, error) {
	rw.wrote = true
	n, err := rw.ResponseWriter.Write(b)
	rw.bytes += n
	return n, err
}

// Flush keeps SSE streaming working through the recorder.
func (rw *recorder) Flush() {
	if f, ok := rw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
