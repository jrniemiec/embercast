package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/elog"
)

// adult returns story(id, kind) flagged adult.
func adult(id, kind string) *event.Event {
	e := story(id, kind, "other", 40, true)
	e.Adult = true
	return e
}

// Adult events are left out of every list unless the page asks for them
// with adult=1: table, day table, front page, panels and the updates stream.
func TestAdultHidden(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now) // Nov 19, 3 pm
	l.ApplyEvent(story("news", "news", "world", 50, true))
	l.ApplyEvent(adult("admeme", "meme"))
	l.ApplyEvent(adult("adspam", "spam"))
	d18 := time.Date(2026, 11, 18, 0, 0, 0, 0, time.Local)
	past := closedOn("adpast", "meme", 30, d18.Add(9*time.Hour), d18.Add(10*time.Hour))
	past.Adult = true
	l.ApplyEvent(past)
	s, err := NewServer(Config{}, l, elog.Default())
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	mux := s.routes(false)
	get := func(url string) string {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		if w.Code != 200 {
			t.Errorf("%s: %d", url, w.Code)
		}
		return w.Body.String()
	}
	for _, c := range []struct {
		url       string
		want, not []string
	}{
		{"/table", []string{`data-id="news"`, `class="f" href="/table?adult=1"`}, []string{`data-id="admeme"`, `class="adult"`}},
		{"/table?kind=unfiltered", []string{`data-id="news"`}, []string{`data-id="admeme"`, `data-id="adspam"`}},
		{"/table?adult=1", []string{`data-id="news"`, `data-id="admeme"`, `class="adult"`, `class="f on" href="/table"`,
			`href="/table?adult=1&amp;kind=news"`, `href="/table?adult=1&amp;view=closed"`, `sse-connect="/updates?adult=1&amp;since=`},
			[]string{`data-id="adspam"`}}, // spam stays under its own kind filter
		{"/table?adult=1&kind=unfiltered", []string{`data-id="admeme"`, `data-id="adspam"`}, nil},
		{"/table?day=2026-11-18", []string{"Wednesday, November 18, 2026"}, []string{`data-id="adpast"`}},
		{"/table?day=2026-11-18&adult=1", []string{`data-id="adpast"`, `href="/table?day=2026-11-18"`}, nil},
		{"/", []string{`data-ids="news"`}, []string{"admeme"}},
		{"/front", []string{`data-ids="news"`}, []string{"admeme"}},
		{"/front?day=2026-11-18", nil, []string{"adpast"}},
	} {
		body := get(c.url)
		for _, w := range c.want {
			if !strings.Contains(body, w) {
				t.Errorf("%s: no %s", c.url, w)
			}
		}
		for _, n := range c.not {
			if strings.Contains(body, n) {
				t.Errorf("%s: has %s", c.url, n)
			}
		}
	}

	if p := l.panels(filter{View: ViewOpen, Kind: KindAll}, now); p.Open != 1 {
		t.Errorf("panels count %d open events, want 1 (adult left out)", p.Open)
	}
	if p := l.panels(filter{View: ViewOpen, Kind: KindAll, Adult: true}, now); p.Open != 3 {
		t.Errorf("panels with adult count %d open events, want 3", p.Open)
	}
	day := midnight(now)
	ad := adult("x", "meme")
	if (filter{View: ViewOpen, Kind: KindStories}).match(ad, day) {
		t.Error("the updates stream of a default page sends an adult event")
	}
	if !(filter{View: ViewOpen, Kind: KindStories, Adult: true}).match(ad, day) {
		t.Error("the updates stream of an adult=1 page leaves an adult event out")
	}
}

// The public listener never shows adult events: no adult chip, adult=1
// ignored, an adult story's page and detail as if gone. Nor the unfiltered
// kinds: no chip, kind=unfiltered shows the stories.
func TestAdultPublic(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(story("news", "news", "world", 50, true))
	l.ApplyEvent(story("spam", "spam", "other", 40, true))
	l.ApplyEvent(adult("admeme", "meme"))
	s, err := NewServer(Config{PublicToken: testToken, PublicCookie: time.Hour, NoticeVersion: 1}, l, elog.Default())
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	pub, priv := s.routes(true), s.routes(false)
	ver, id, user := "1", "9f3a61c07be24d18", "alice"
	cookie := &http.Cookie{Name: visitorCookie, Value: ver + "." + id + "." + s.signature(ver, id, user) + "." + user}
	get := func(h http.Handler, url string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", url, nil)
		r.AddCookie(cookie)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for _, url := range []string{"/table", "/table?adult=1", "/table?adult=1&kind=unfiltered"} {
		body := get(pub, url).Body.String()
		if strings.Contains(body, `data-id="admeme"`) || strings.Contains(body, "adult=1") || !strings.Contains(body, `data-id="news"`) {
			t.Errorf("public %s: adult row or chip shown", url)
		}
		if strings.Contains(body, `data-id="spam"`) || strings.Contains(body, "unfiltered") {
			t.Errorf("public %s: spam row or unfiltered chip shown", url)
		}
	}
	if w := get(pub, "/front/admeme"); w.Code != 404 || strings.Contains(w.Body.String(), "In figures") {
		t.Errorf("public adult story: %d", w.Code)
	}
	if w := get(pub, "/event/admeme"); w.Code != 404 {
		t.Errorf("public adult detail: %d", w.Code)
	}
	if w := get(pub, "/front/news"); w.Code != 200 {
		t.Errorf("public story: %d", w.Code)
	}
	// The private listener keeps the chip and the pages.
	if body := get(priv, "/table?adult=1").Body.String(); !strings.Contains(body, `data-id="admeme"`) {
		t.Error("private adult=1: no adult row")
	}
	if body := get(priv, "/table?kind=unfiltered").Body.String(); !strings.Contains(body, `data-id="spam"`) {
		t.Error("private unfiltered: no spam row")
	}
	if w := get(priv, "/front/admeme"); w.Code != 200 {
		t.Errorf("private adult story: %d", w.Code)
	}
}
