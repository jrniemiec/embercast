package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef"

func TestPublic(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(story("e1", "news", "sports", 60, true))
	s, err := NewServer(Config{Grafana: "http://g/d/x", PublicToken: testToken, PublicCookie: 48 * time.Hour}, l, elog.Default())
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	pub, priv := s.routes(true), s.routes(false)
	get := func(h http.Handler, url string, cookie *http.Cookie) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", url, nil)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// No token, a wrong key, a wrong cookie, two keys: 404.
	for _, c := range []struct {
		url    string
		cookie *http.Cookie
	}{
		{"/", nil}, {"/front/e1", nil}, {"/static/front.css", nil}, {"/updates", nil},
		{"/?key=wrong", nil}, {"/?key=" + testToken + "&key=" + testToken, nil},
		{"/", &http.Cookie{Name: tokenCookie, Value: "wrong"}},
		{"/", &http.Cookie{Name: tokenCookie, Value: testToken}}, // the token itself is not the cookie
	} {
		if w := get(pub, c.url, c.cookie); w.Code != 404 {
			t.Errorf("%s cookie %v: %d, want 404", c.url, c.cookie, w.Code)
		}
	}

	// The key sets the cookie and redirects to the same URL without it.
	w := get(pub, "/front?day=2026-11-19&key="+testToken, nil)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/front?day=2026-11-19" {
		t.Fatalf("key: %d to %q", w.Code, w.Header().Get("Location"))
	}
	tc := cookieNamed(w, tokenCookie)
	if tc == nil || !tc.HttpOnly || !tc.Secure || tc.Value == testToken || tc.MaxAge != 48*3600 {
		t.Fatalf("cookie: %+v", w.Result().Cookies())
	}
	cookie := &http.Cookie{Name: tokenCookie, Value: tc.Value}

	// The cookie lets the pages through; the table has no Grafana link.
	for _, c := range []struct{ url, want, not string }{
		{"/", `href="/front/e1"`, ""},
		{"/front/e1", "In figures", ""},
		{"/table", `data-id="e1"`, "http://g/d/x"},
		{"/static/front.css", "", ""},
	} {
		w := get(pub, c.url, cookie)
		body := w.Body.String()
		if w.Code != 200 || !strings.Contains(body, c.want) || (c.not != "" && strings.Contains(body, c.not)) {
			t.Errorf("%s: %d, want %q, not %q", c.url, w.Code, c.want, c.not)
		}
	}
	// No metrics or log level, even with the cookie.
	for _, url := range []string{"/metrics", "/debug/level"} {
		if w := get(pub, url, cookie); w.Code != 404 {
			t.Errorf("public %s: %d, want 404", url, w.Code)
		}
	}

	// The private listener: no token, metrics and the Grafana link.
	if w := get(priv, "/metrics", nil); w.Code != 200 {
		t.Errorf("private /metrics: %d", w.Code)
	}
	if w := get(priv, "/table", nil); w.Code != 200 || !strings.Contains(w.Body.String(), "http://g/d/x") {
		t.Errorf("private /table: %d, no Grafana link", w.Code)
	}
}

func TestLogURLHidesKey(t *testing.T) {
	r := httptest.NewRequest("GET", "/front?day=2026-11-19&key="+testToken, nil)
	if got := logURL(r.URL); strings.Contains(got, testToken) || !strings.Contains(got, "day=2026-11-19") {
		t.Errorf("logURL = %q", got)
	}
	r = httptest.NewRequest("GET", "/front?day=2026-11-19", nil)
	if got := logURL(r.URL); got != "/front?day=2026-11-19" {
		t.Errorf("logURL = %q", got)
	}
}

func TestPublicConfig(t *testing.T) {
	ok := Config{Addr: ":8080", SeriesWindow: time.Hour, StripEvery: time.Second}
	for _, c := range []struct {
		addr, token string
		cookie      time.Duration
		bad         bool
	}{
		{"", "", 0, false},
		{"127.0.0.1:8081", testToken, time.Hour, false},
		{"127.0.0.1:8081", "", time.Hour, true},
		{"127.0.0.1:8081", "short", time.Hour, true},
		{"127.0.0.1:8081", testToken, 0, true},
		{":8080", testToken, time.Hour, true},
	} {
		cfg := ok
		cfg.PublicAddr, cfg.PublicToken, cfg.PublicCookie = c.addr, c.token, c.cookie
		if err := cfg.Validate(); (err != nil) != c.bad {
			t.Errorf("%q %q %s: %v", c.addr, c.token, c.cookie, err)
		}
	}
}

func TestClientIP(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "127.0.0.1:50000"
	r.Header.Set("X-Forwarded-For", "203.0.113.7, 10.0.0.1")
	if got := clientIP(r, true); got != "203.0.113.7" {
		t.Errorf("public: %q, want the forwarded address", got)
	}
	if got := clientIP(r, false); got != "127.0.0.1" {
		t.Errorf("private: %q, want the connection's address: the header is not trusted there", got)
	}
	r.Header.Del("X-Forwarded-For")
	if got := clientIP(r, true); got != "127.0.0.1" {
		t.Errorf("public, no header: %q", got)
	}
}

// cookieNamed returns the cookie w set with that name, or nil.
func cookieNamed(w *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, c := range w.Result().Cookies() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

func TestPublicUser(t *testing.T) {
	var logBuf bytes.Buffer
	s, err := NewServer(Config{PublicToken: testToken, PublicCookie: time.Hour}, NewLive(6*time.Hour, nil, now),
		elog.New(&logBuf, elog.LevelInfo))
	if err != nil {
		t.Fatal(err)
	}
	pub := s.routes(true)
	tok := &http.Cookie{Name: tokenCookie, Value: cookieValue(testToken)}
	get := func(url string, cookies ...*http.Cookie) (*httptest.ResponseRecorder, string) {
		logBuf.Reset()
		r := httptest.NewRequest("GET", url, nil)
		for _, c := range cookies {
			r.AddCookie(c)
		}
		w := httptest.NewRecorder()
		pub.ServeHTTP(w, r)
		var line struct{ User string }
		json.Unmarshal(logBuf.Bytes(), &line)
		return w, line.User
	}

	for _, c := range []struct {
		name, url string
		had       *http.Cookie // a user cookie the browser has
		set       string       // the user cookie set; "" none
		logged    string
	}{
		{"named", "/front?key=" + testToken + "&user=alice", nil, "alice", "alice"},
		{"no user", "/front?key=" + testToken, nil, anonymous, anonymous},
		{"no user keeps the name", "/front?key=" + testToken, &http.Cookie{Name: userCookie, Value: "bob"}, "", "bob"},
		{"rename", "/front?key=" + testToken + "&user=carol", &http.Cookie{Name: userCookie, Value: "bob"}, "carol", "carol"},
		{"bad name", "/front?key=" + testToken + "&user=%3Cb%3Ex", nil, anonymous, anonymous},
		{"refused", "/front?key=wrong&user=alice", nil, "", ""},
	} {
		var cs []*http.Cookie
		if c.had != nil {
			cs = append(cs, c.had)
		}
		w, logged := get(c.url, cs...)
		got := ""
		if uc := cookieNamed(w, userCookie); uc != nil {
			got = uc.Value
			if !uc.HttpOnly || !uc.Secure || uc.MaxAge != 3600 {
				t.Errorf("%s: user cookie %+v", c.name, uc)
			}
		}
		if got != c.set || logged != c.logged {
			t.Errorf("%s: set %q logged %q, want %q %q", c.name, got, logged, c.set, c.logged)
		}
		if loc := w.Header().Get("Location"); c.set != "" && loc != "/front" {
			t.Errorf("%s: redirect to %q, want /front: key and user removed", c.name, loc)
		}
	}

	// Later requests: the name from the cookie, anonymous without one.
	if _, logged := get("/front", tok, &http.Cookie{Name: userCookie, Value: "alice"}); logged != "alice" {
		t.Errorf("cookie alice: logged %q", logged)
	}
	if _, logged := get("/front", tok); logged != anonymous {
		t.Errorf("no user cookie: logged %q", logged)
	}
	if _, logged := get("/front", &http.Cookie{Name: userCookie, Value: "alice"}); logged != "" {
		t.Errorf("no token: logged %q, want empty: refused", logged)
	}
}

func TestCleanUser(t *testing.T) {
	for in, want := range map[string]string{
		"alice": "alice", "Bob_2": "Bob_2", "j.doe-x": "j.doe-x",
		"": anonymous, "a b": anonymous, "<b>": anonymous, "zoë": anonymous,
		strings.Repeat("x", maxUserLen): strings.Repeat("x", maxUserLen), strings.Repeat("x", maxUserLen+1): anonymous,
	} {
		if got := cleanUser(in); got != want {
			t.Errorf("cleanUser(%q) = %q, want %q", in, got, want)
		}
	}
}

// The pushed strip keeps each page's nav and listener: Tech marked on the
// tech table, no Grafana link on the public listener.
func TestPushStripPerPage(t *testing.T) {
	s, err := NewServer(Config{Grafana: "http://g/d/x"}, NewLive(6*time.Hour, nil, now), elog.Default())
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	table := &subscriber{ch: make(chan []byte, 1)}
	tech := &subscriber{f: filter{Focus: techFocus}, ch: make(chan []byte, 1)}
	pubTech := &subscriber{f: filter{Focus: techFocus}, public: true, ch: make(chan []byte, 1)}
	for _, sub := range []*subscriber{table, tech, pubTech} {
		s.subs[sub] = true
	}
	s.pushStrip(now)
	for _, c := range []struct {
		name      string
		sub       *subscriber
		want, not []string
	}{
		{"table", table, []string{"<b>Table</b>", "http://g/d/x"}, []string{"<b>Tech</b>"}},
		{"tech", tech, []string{"<b>Tech</b>", "http://g/d/x"}, []string{"<b>Table</b>"}},
		{"public tech", pubTech, []string{"<b>Tech</b>"}, []string{"http://g/d/x"}},
	} {
		msg := string(<-c.sub.ch)
		for _, w := range c.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%s: no %q", c.name, w)
			}
		}
		for _, n := range c.not {
			if strings.Contains(msg, n) {
				t.Errorf("%s: has %q", c.name, n)
			}
		}
	}
}
