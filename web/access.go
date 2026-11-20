package web

import (
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

// logRequests logs one line per request once it is served: what was asked,
// by whom, and how it went. Prometheus scrapes are counted but not logged.
func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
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
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		s.log.Info(elog.MsgRequestServed,
			elog.Method, r.Method, elog.URL, r.URL.RequestURI(),
			elog.Status, rw.status, elog.Bytes, rw.bytes,
			elog.Took, time.Since(start).Round(time.Millisecond).String(),
			elog.Remote, ip, elog.UserAgent, r.UserAgent(), elog.Referer, r.Referer())
	})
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
