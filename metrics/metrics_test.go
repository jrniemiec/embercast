package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricsAndLevel(t *testing.T) {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "embercast_test_items_total", Help: "Test items."})
	Register(c)
	Init("work test", "test", "v1")
	c.Add(3)
	late := prometheus.NewCounter(prometheus.CounterOpts{Name: "embercast_test_late_total", Help: "Registered after Init."})
	Register(late) // as a command registers its own metrics
	late.Inc()
	mux := http.NewServeMux()
	Mount(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	body, ctype := fetch(t, req)
	if !strings.HasPrefix(ctype, "application/openmetrics-text") {
		t.Errorf("Content-Type = %q, want OpenMetrics", ctype)
	}
	for _, want := range []string{
		`embercast_build_info{component="work test",env="test",version="v1"} 1`,
		`embercast_test_items_total{component="work test",env="test"} 3`,
		`embercast_test_late_total{component="work test",env="test"} 1`,
		`go_goroutines{component="work test",env="test"}`,
		"# EOF",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}

	defer elog.SetLevel(elog.CurrentLevel())
	req, _ = http.NewRequest("PUT", srv.URL+"/debug/level", strings.NewReader("debug\n"))
	if body, _ := fetch(t, req); strings.TrimSpace(body) != "debug" || !elog.IsDebug() {
		t.Errorf("PUT /debug/level debug = %q, level %s", body, elog.LevelName(elog.CurrentLevel()))
	}
	req, _ = http.NewRequest("PUT", srv.URL+"/debug/level", strings.NewReader("loud"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("PUT /debug/level loud = %d, want 400", resp.StatusCode)
	}
}

func fetch(t *testing.T, req *http.Request) (body, ctype string) {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s = %d: %s", req.Method, req.URL.Path, resp.StatusCode, b)
	}
	return string(b), resp.Header.Get("Content-Type")
}
