package web

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRequestMetrics(t *testing.T) {
	s := &Server{log: elog.Default()}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /event/{id}", func(w http.ResponseWriter, r *http.Request) {})
	h := s.logRequests(mux, false)
	// The counters are global; other tests serve requests too.
	event, none := requestsTotal.WithLabelValues("GET /event/{id}", "200"), requestsTotal.WithLabelValues("none", "404")
	event0, none0 := testutil.ToFloat64(event), testutil.ToFloat64(none)
	for _, path := range []string{"/event/e1", "/event/e2", "/nowhere"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
	}
	if got := testutil.ToFloat64(event) - event0; got != 2 {
		t.Errorf("event requests = %v, want 2: the route, not the URL", got)
	}
	if got := testutil.ToFloat64(none) - none0; got != 1 {
		t.Errorf("unmatched requests = %v, want 1", got)
	}
}
