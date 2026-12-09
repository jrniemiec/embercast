package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

const (
	testToken  = "0123456789abcdef0123456789abcdef0123456789abcdef"
	testInvite = "K7QM-3XRP-9WTD"
)

// publicServer is a server with one story, its public and private
// handlers, and a request helper that returns the response and the
// request's log line.
func publicServer(t *testing.T) (pub, priv http.Handler, serve func(h http.Handler, method, url, form string, cookies ...*http.Cookie) (*httptest.ResponseRecorder, logLine)) {
	t.Helper()
	var logBuf bytes.Buffer
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(story("e1", "news", "sports", 60, true))
	s, err := NewServer(Config{Grafana: "http://g/d/x", PublicToken: testToken, PublicCookie: 48 * time.Hour,
		NoticeVersion: 2, InviteCode: testInvite}, l, elog.New(&logBuf, elog.LevelInfo))
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	serve = func(h http.Handler, method, url, form string, cookies ...*http.Cookie) (*httptest.ResponseRecorder, logLine) {
		logBuf.Reset()
		r := httptest.NewRequest(method, url, strings.NewReader(form))
		if form != "" {
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		for _, c := range cookies {
			r.AddCookie(c)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var line logLine
		json.Unmarshal(logBuf.Bytes(), &line)
		return w, line
	}
	return s.routes(true), s.routes(false), serve
}

type logLine struct{ URL, User, Visitor string }

const (
	gateMark   = `name="next"` // the notice's form
	inviteMark = "invite-only for now"
)

// accept posts the notice form as notice.js does and returns the visitor
// cookie it set.
func accept(t *testing.T, pub http.Handler, serve func(http.Handler, string, string, string, ...*http.Cookie) (*httptest.ResponseRecorder, logLine), form string, cookies ...*http.Cookie) *http.Cookie {
	t.Helper()
	w, _ := serve(pub, "POST", "/notice", form, cookies...)
	vc := cookieNamed(w, visitorCookie)
	if w.Code != http.StatusNoContent || vc == nil {
		t.Fatalf("POST /notice %q: %d, cookie %v", form, w.Code, vc)
	}
	return &http.Cookie{Name: visitorCookie, Value: vc.Value}
}

func TestPublicRefused(t *testing.T) {
	pub, _, serve := publicServer(t)
	// Pages without an invitation get the invite-only page; anything else
	// a plain 404. Static files are served to anyone.
	for _, c := range []struct {
		method, url string
		cookie      *http.Cookie
		code        int
		invite      bool
	}{
		{"GET", "/", nil, 404, true}, {"GET", "/front", nil, 404, true}, {"GET", "/table?kind=news", nil, 404, true},
		{"GET", "/front/e1", nil, 404, true}, {"GET", "/?key=wrong", nil, 404, true},
		{"GET", "/?key=" + testToken + "&key=" + testToken, nil, 404, true},
		{"GET", "/invite/AAAA-BBBB-CCCC", nil, 404, true}, {"GET", "/invite/", nil, 404, true},
		{"GET", "/front/edition", nil, 404, false}, {"GET", "/event/e1", nil, 404, false}, {"GET", "/updates", nil, 404, false},
		{"GET", "/1.sql", nil, 404, false}, {"GET", "/front/a/b", nil, 404, false}, {"POST", "/notice", nil, 404, false},
		{"GET", "/metrics", nil, 404, false}, {"GET", "/debug/level", nil, 404, false},
		{"GET", "/", &http.Cookie{Name: tokenCookie, Value: "wrong"}, 404, true},
		{"GET", "/", &http.Cookie{Name: tokenCookie, Value: testToken}, 404, true}, // the token itself is not the cookie
		{"GET", "/", &http.Cookie{Name: visitorCookie, Value: "2.9f3a61c07be24d18.00000000000000000000000000000000.alice"}, 404, true},
		{"GET", "/static/front.css", nil, 200, false}, {"GET", "/static/notice.css", nil, 200, false},
	} {
		var cs []*http.Cookie
		if c.cookie != nil {
			cs = append(cs, c.cookie)
		}
		w, _ := serve(pub, c.method, c.url, "", cs...)
		body := w.Body.String()
		if w.Code != c.code || strings.Contains(body, inviteMark) != c.invite || strings.Contains(body, gateMark) && c.code == 404 {
			t.Errorf("%s %s %v: %d, invite page %v, want %d %v", c.method, c.url, c.cookie, w.Code, strings.Contains(body, inviteMark), c.code, c.invite)
		}
		if got := w.Header().Get("X-Robots-Tag"); got != robots {
			t.Errorf("%s: X-Robots-Tag %q", c.url, got)
		}
	}
}

func TestPublicInvitations(t *testing.T) {
	pub, priv, serve := publicServer(t)
	oldTok := &http.Cookie{Name: tokenCookie, Value: tokenCookieValue(testToken)}
	oldUser := &http.Cookie{Name: userCookie, Value: "bob"}

	// Each invitation shows the page under the notice, with the form to
	// accept it; nothing is set before Continue.
	for _, c := range []struct {
		name, url string
		cookies   []*http.Cookie
		page      string // in the page under the notice
		next      string
		fields    []string // hidden fields in the form
		user      string   // logged
	}{
		{"invite link", "/invite/" + testInvite, nil, `href="/front/e1"`, "/front", []string{`name="invite" value="` + testInvite + `"`, `name="user" value="anonymous"`}, anonymous},
		{"invite link, lower case", "/invite/k7qm-3xrp-9wtd", nil, `href="/front/e1"`, "/front", []string{`name="invite" value="` + testInvite + `"`}, anonymous},
		{"key link", "/table?kind=news&key=" + testToken + "&user=alice", nil, `data-id="e1"`, "/table?kind=news", []string{`name="key" value="` + testToken + `"`, `name="user" value="alice"`}, "alice"},
		{"key link keeps the old name", "/front/e1?key=" + testToken, []*http.Cookie{oldUser}, "In figures", "/front/e1", []string{`name="user" value="bob"`}, "bob"},
		{"key link, bad name", "/?key=" + testToken + "&user=%3Cb%3E", nil, `href="/front/e1"`, "/", []string{`name="user" value="anonymous"`}, anonymous},
		{"old cookie", "/front", []*http.Cookie{oldTok, oldUser}, `href="/front/e1"`, "/front", []string{`name="user" value="bob"`}, "bob"},
	} {
		w, line := serve(pub, "GET", c.url, "", c.cookies...)
		body := w.Body.String()
		if w.Code != 200 || !strings.Contains(body, gateMark) || !strings.Contains(body, c.page) {
			t.Errorf("%s: %d, notice %v, page %v", c.name, w.Code, strings.Contains(body, gateMark), strings.Contains(body, c.page))
			continue
		}
		for _, f := range append(c.fields, `name="next" value="`+strings.ReplaceAll(c.next, "&", "&amp;")+`"`) {
			if !strings.Contains(body, f) {
				t.Errorf("%s: no %s", c.name, f)
			}
		}
		if cookieNamed(w, visitorCookie) != nil || line.User != c.user || line.Visitor != "" {
			t.Errorf("%s: cookies %v, logged %+v", c.name, w.Result().Cookies(), line)
		}
		if strings.Contains(line.URL, testToken) || strings.Contains(line.URL, testInvite) || strings.Contains(strings.ToUpper(line.URL), testInvite) {
			t.Errorf("%s: logged URL %q", c.name, line.URL)
		}
	}
	// The page's parts pass with the old cookie; with a key link only the
	// page itself does, until Continue.
	if w, _ := serve(pub, "GET", "/front/edition", "", oldTok); w.Code != 200 {
		t.Errorf("old cookie /front/edition: %d", w.Code)
	}

	// The private listener: no notice, no X-Robots-Tag, metrics.
	if w, _ := serve(priv, "GET", "/front", ""); strings.Contains(w.Body.String(), gateMark) || w.Header().Get("X-Robots-Tag") != "" {
		t.Error("private /front: notice or X-Robots-Tag")
	}
	if w, _ := serve(priv, "GET", "/metrics", ""); w.Code != 200 {
		t.Errorf("private /metrics: %d", w.Code)
	}
	if w, _ := serve(priv, "GET", "/table", ""); !strings.Contains(w.Body.String(), "http://g/d/x") {
		t.Error("private /table: no Grafana link")
	}
}

func TestPublicContinue(t *testing.T) {
	pub, _, serve := publicServer(t)
	oldTok := &http.Cookie{Name: tokenCookie, Value: tokenCookieValue(testToken)}

	// Continue with each invitation sets one signed visitor cookie, which
	// then lets every page and part in without the notice, as that user.
	for _, c := range []struct {
		name, form string
		cookies    []*http.Cookie
		user       string
	}{
		{"invite", "invite=" + testInvite + "&user=anonymous", nil, anonymous},
		{"key", "key=" + testToken + "&user=alice", nil, "alice"},
		{"old cookie", "user=bob", []*http.Cookie{oldTok}, "bob"},
	} {
		w, line := serve(pub, "POST", "/notice", c.form, c.cookies...)
		vc := cookieNamed(w, visitorCookie)
		if w.Code != http.StatusNoContent || vc == nil || !vc.HttpOnly || !vc.Secure || vc.MaxAge != 48*3600 {
			t.Fatalf("%s: %d, cookie %+v", c.name, w.Code, vc)
		}
		parts := strings.Split(vc.Value, ".")
		if len(parts) != 4 || parts[0] != "2" || len(parts[1]) != 16 || parts[3] != c.user || line.Visitor != parts[1] || line.User != c.user {
			t.Errorf("%s: cookie %q, logged %+v", c.name, vc.Value, line)
		}
		for _, name := range []string{tokenCookie, userCookie} { // an old key link's cookies go
			if oc := cookieNamed(w, name); oc == nil || oc.MaxAge >= 0 {
				t.Errorf("%s: %s not removed: %+v", c.name, name, oc)
			}
		}
		cookie := &http.Cookie{Name: visitorCookie, Value: vc.Value}
		for _, u := range []string{"/", "/table", "/front/e1", "/front/edition", "/event/e1"} {
			w, line := serve(pub, "GET", u, "", cookie)
			if w.Code != 200 || strings.Contains(w.Body.String(), gateMark) || line.Visitor != parts[1] || line.User != c.user {
				t.Errorf("%s %s: %d, notice %v, logged %+v", c.name, u, w.Code, strings.Contains(w.Body.String(), gateMark), line)
			}
		}
	}

	// A wrong invitation in the form, or none: refused.
	for _, form := range []string{"invite=AAAA-BBBB-CCCC", "key=wrong", "user=alice", ""} {
		if w, _ := serve(pub, "POST", "/notice", form); w.Code != 404 || cookieNamed(w, visitorCookie) != nil {
			t.Errorf("POST /notice %q: %d", form, w.Code)
		}
	}

	// A browser that has a cookie keeps it.
	cookie := accept(t, pub, serve, "invite="+testInvite)
	if w, _ := serve(pub, "POST", "/notice", "", cookie); w.Code != http.StatusNoContent || cookieNamed(w, visitorCookie) != nil {
		t.Errorf("POST /notice with a cookie: %d, set %v", w.Code, cookieNamed(w, visitorCookie))
	}
	// A key or invite link with a cookie: in, no notice.
	for _, u := range []string{"/front?key=" + testToken, "/invite/" + testInvite} {
		if w, _ := serve(pub, "GET", u, "", cookie); strings.Contains(w.Body.String(), gateMark) {
			t.Errorf("%s with a cookie: notice", u)
		}
	}

	// A tampered cookie (another user, version or ID) is refused.
	parts := strings.Split(cookie.Value, ".")
	for _, v := range []string{
		parts[0] + "." + parts[1] + "." + parts[2] + ".mallory",
		"1." + parts[1] + "." + parts[2] + "." + parts[3],
		parts[0] + ".0000000000000000." + parts[2] + "." + parts[3],
		parts[0] + "." + parts[1] + "." + parts[3],
	} {
		if w, _ := serve(pub, "GET", "/front", "", &http.Cookie{Name: visitorCookie, Value: v}); w.Code != 404 {
			t.Errorf("tampered %q: %d", v, w.Code)
		}
	}

	// Continue from the form without script: back to the page, on this site only.
	for next, want := range map[string]string{
		"/front/e1": "/front/e1", "/table?kind=news": "/table?kind=news",
		"https://evil.example/": "/", "//evil.example/": "/", `/\evil.example`: "/",
	} {
		w, _ := serve(pub, "POST", "/notice", "invite="+testInvite+"&next="+url.QueryEscape(next))
		if w.Code != http.StatusSeeOther || w.Header().Get("Location") != want {
			t.Errorf("next %q: %d to %q, want %q", next, w.Code, w.Header().Get("Location"), want)
		}
	}
}

func TestValidInviteCode(t *testing.T) {
	for code, ok := range map[string]bool{
		testInvite: true, "ABCD-EFGH-JK23": true,
		"k7qm-3xrp-9wtd": false, "K7QM3XRP9WTD": false, "K7QM-3XRP-9WT": false, "K0QM-3XRP-9WTD": false,
		"K1QM-3XRP-9WTD": false, "KOQM-3XRP-9WTD": false, "KIQM-3XRP-9WTD": false, "": false,
	} {
		if ValidInviteCode(code) != ok {
			t.Errorf("ValidInviteCode(%q) = %v", code, !ok)
		}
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
	r = httptest.NewRequest("GET", "/invite/"+testInvite+"?x=1", nil)
	if got := logURL(r.URL); got != "/invite/hidden?x=1" {
		t.Errorf("logURL = %q", got)
	}
}

func TestPublicConfig(t *testing.T) {
	ok := Config{Addr: ":8080", SeriesWindow: time.Hour, StripEvery: time.Second, NoticeVersion: 1}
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
	bad := ok
	bad.PublicAddr, bad.PublicToken, bad.PublicCookie, bad.NoticeVersion = "127.0.0.1:8081", testToken, time.Hour, 0
	if bad.Validate() == nil {
		t.Error("notice_version 0 with public_addr: no error")
	}
	for code, isBad := range map[string]bool{"": false, testInvite: false, "k7qm-3xrp-9wtd": true, "short": true} {
		cfg := ok
		cfg.PublicAddr, cfg.PublicToken, cfg.PublicCookie, cfg.InviteCode = "127.0.0.1:8081", testToken, time.Hour, code
		if err := cfg.Validate(); (err != nil) != isBad {
			t.Errorf("invite_code %q: %v", code, err)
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
