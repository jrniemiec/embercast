package web

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/elog"
)

// story returns an open event with one Bluesky sighting.
func story(id, kind, category string, voices int, active bool) *event.Event {
	e := ev(id, event.Unconfirmed, kind, now.Add(-time.Hour))
	e.Title, e.Category, e.FirstSource = "Title "+id, category, "bsky"
	e.Sightings = []event.Sighting{{Source: "bsky", Ref: id, Title: id, FirstSeen: e.FirstSeen, LastSeen: now,
		Size: 2 * voices, Voices: voices, Burst: 2, Active: active,
		Posts: []event.Post{{Text: "a post long enough to quote <b>", URL: "https://bsky.app/x"}}}}
	return e
}

func TestSentence(t *testing.T) {
	e := story("a", "news", "", 52, true)
	if got, want := sentence(e, tallyOf(e), now), "Since 2:00 pm. Twice the usual chatter; 52 voices."; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	e.Sightings = append(e.Sightings, event.Sighting{Source: "wiki", Ref: "P", Voices: 2, Size: 9, Active: true},
		event.Sighting{Source: "bsky", Ref: "b", Voices: 900, Size: 900, Burst: 9})
	if got, want := sentence(e, tallyOf(e), now), "Since 2:00 pm. Twice the usual chatter; 52 voices on the largest topic. Two editors at work on Wikipedia."; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	q := story("q", "news", "", 52, false)
	if got, want := sentence(q, tallyOf(q), now), "Since 2:00 pm. Quiet now."; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestFrontLayout(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(story("small", "news", "sports", 30, true)) // ranks first among news, too small to lead
	l.ApplyEvent(story("meme", "meme", "sports", 400, true))
	l.ApplyEvent(story("quiet", "news", "sports", 900, false))
	l.ApplyEvent(story("spam", "spam", "sports", 999, true))
	w := ev("wiki", event.Unconfirmed, "", now)
	w.Sightings = []event.Sighting{{Source: "wiki", Ref: "P", Title: "P", Voices: 99, Active: true, LastSeen: now}}
	l.ApplyEvent(w)
	if got, want := strings.Join(l.frontIDs(), " "), "meme small quiet wiki"; got != want {
		t.Errorf("order %q, want %q", got, want)
	}
	// Wikipedia joining makes a small one fit to lead.
	s := story("small", "news", "sports", 30, true)
	s.Sightings = append(s.Sightings, event.Sighting{Source: "wiki", Ref: "Q", Title: "Q", Voices: 2, Active: true})
	l.ApplyEvent(s)
	if got := l.frontIDs(); got[0] != "small" {
		t.Errorf("lead %q, want small", got[0])
	}
}

func TestFrontSections(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	for i := range 9 {
		l.ApplyEvent(story("top"+string(rune('0'+i)), "news", "x", 900, true))
	}
	for _, id := range []string{"a", "b", "c"} {
		l.ApplyEvent(story(id, "news", "sports", 10, true))
	}
	l.ApplyEvent(story("d", "news", "science", 10, true)) // alone in its category
	v := l.front(stripView{}, now)
	if len(v.Side) != 4 || len(v.Mid) != 4 || v.Count != 13 {
		t.Fatalf("side %d, mid %d, count %d", len(v.Side), len(v.Mid), v.Count)
	}
	if len(v.Sections) != 2 || v.Sections[0].Name != "sports" || v.Sections[1].Name != "other" {
		t.Errorf("sections: %+v", v.Sections)
	}
}

func TestWeather(t *testing.T) {
	w := weather(panelsView{NewHour: 8, PerHour: []int{2, 4, 6, 1}}, stripView{})
	if w.Word != "Blazing" || w.Average != "4" || len(w.Bars) != 4 || w.Bars[2].Height != 24 {
		t.Errorf("%+v", w)
	}
	if w := weather(panelsView{NewHour: 8, PerHour: []int{1}}, stripView{}); w.Word != "Steady" || w.Average != "" {
		t.Errorf("first hour: %+v", w)
	}
}

// The pages render, escape post text, and answer 404 for a story not held.
func TestFrontPages(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(story("e1", "news", "sports", 60, true))
	e2 := story("e2", "news", "sports", 50, true)
	e2.Focus = "tech"
	l.ApplyEvent(e2)
	s, err := NewServer(Config{Grafana: "http://g/d/x"}, l, elog.Default())
	if err != nil {
		t.Fatal(err)
	}
	s.tickStrip(now)
	mux := s.routes(false)
	get := func(url string) (int, string) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		return w.Code, w.Body.String()
	}
	for _, c := range []struct {
		url  string
		code int
		want []string
	}{
		{"/", 200, []string{`data-ids="e1 e2"`, `<a href="/table">Table</a> | <a href="/table?focus=tech">Tech</a>`}},
		{"/table", 200, []string{`<a href="/front">Front page</a>`, `<b>Table</b> | <a href="/table?focus=tech"`, `<a href="http://g/d/x" target="_blank" rel="noopener"`, `data-id="e1"`, `href="/table?view=closed"`, `href="/table?focus=tech"`}},
		{"/table?focus=tech", 200, []string{`<a href="/table">Table</a> | <b>Tech</b>`, `data-id="e2"`, `href="/table?focus=tech&amp;view=closed"`, `class="f on" href="/table"`}},
		{"/event/e1", 200, []string{`href="/front/e1"`}},
		{"/front", 200, []string{`data-ids="e1 e2"`, `href="/front/e1"`, "quote &lt;b&gt;", `<a href="/table">Table</a>`, "</html>"}},
		{"/front/edition", 200, []string{"e1 e2"}},
		{"/front/e1", 200, []string{"In figures", `href="/front/e2"`, `<a href="/table#e1">Table</a> | <a href="/table?focus=tech">Tech</a>`, "quote &lt;b&gt;", "</html>"}},
		{"/front?day=2026-11-19", 200, []string{"Thursday, November 19, 2026", `href="/front/e1"`, "stories · the day", `href="/front?day=2026-11-20"`, "</html>"}},
		{"/front?day=bad", 200, []string{`data-ids="e1 e2"`}},
		{"/front/nope", 404, []string{"This story has ended", `<a href="/table">Table</a>`, "</html>"}},
	} {
		code, body := get(c.url)
		if code != c.code {
			t.Errorf("%s: code %d, want %d", c.url, code, c.code)
		}
		for _, w := range c.want {
			if !strings.Contains(body, w) {
				t.Errorf("%s: no %q", c.url, w)
			}
		}
	}
}

// closedOn returns a closed, unconfirmed story that ran from first to last.
func closedOn(id, kind string, voices int, first, last time.Time) *event.Event {
	e := story(id, kind, "sports", voices, false)
	e.State, e.Expired, e.FirstSeen, e.ClosedAt = event.Closed, true, first, last
	return e
}

func TestDayLayout(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now) // Nov 19, 3 pm
	d18 := time.Date(2026, 11, 18, 0, 0, 0, 0, time.Local)
	d19 := d18.AddDate(0, 0, 1)
	l.ApplyEvent(closedOn("meme", "meme", 900, d18.Add(10*time.Hour), d18.Add(14*time.Hour)))
	l.ApplyEvent(closedOn("news", "news", 20, d18.Add(9*time.Hour), d18.Add(12*time.Hour))) // news ranks first
	l.ApplyEvent(closedOn("late", "news", 10, d18.Add(22*time.Hour), d19.Add(3*time.Hour))) // over midnight
	l.ApplyEvent(story("open", "news", "sports", 30, true))                                 // since Nov 19, 2 pm
	stale := closedOn("stale", "news", 99, d18.Add(9*time.Hour), d18.Add(11*time.Hour))
	stale.Stale = true
	l.ApplyEvent(stale)
	merged := closedOn("merged", "news", 99, d18.Add(9*time.Hour), d18.Add(11*time.Hour))
	merged.MergedInto = "news"
	l.ApplyEvent(merged)
	old := closedOn("old", "news", 99, d18.AddDate(0, 0, -40), d18.AddDate(0, 0, -40).Add(time.Hour))
	l.ApplyEvent(old)

	ids := func(day time.Time) string { return strings.Join(l.dayLayout(day).ids(), " ") }
	if got, want := ids(d18), "meme news late"; got != want { // meme leads: 900 voices
		t.Errorf("Nov 18: %q, want %q", got, want)
	}
	if got, want := ids(d19), "open late"; got != want {
		t.Errorf("Nov 19: %q, want %q", got, want)
	}
	if got := ids(d18.AddDate(0, 0, -1)); got != "" {
		t.Errorf("Nov 17: %q, want none", got)
	}

	v := l.frontDay(d18, now)
	if v.Prev != "" || v.Next != "/front" || v.Lead == nil || v.Lead.Sentence != "Since 10:00 am. Ended 2:00 pm." {
		t.Errorf("Nov 18 page: prev %q, next %q, lead %+v", v.Prev, v.Next, v.Lead)
	}
	if lv := l.front(stripView{}, now); lv.Prev != "/front?day=2026-11-18" {
		t.Errorf("live page prev %q", lv.Prev)
	}
	if _, ok := l.story("meme", now); !ok {
		t.Error("a closed story's page is gone")
	}

	l.Prune(d18.AddDate(0, 0, 40)) // Nov 18 is now past pastDays
	if got := ids(d18); got != "" {
		t.Errorf("after prune: %q, want none", got)
	}
}

func TestPastDay(t *testing.T) {
	for q, want := range map[string]bool{"": false, "bad": false, "2026-11-19": false, "2026-11-20": false, "2026-11-18": true} {
		if _, ok := pastDay(q, now); ok != want {
			t.Errorf("%q: %v, want %v", q, ok, want)
		}
	}
}

func TestDayTable(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now) // Nov 19, 3 pm
	d18 := time.Date(2026, 11, 18, 0, 0, 0, 0, time.Local)
	l.ApplyEvent(closedOn("meme", "meme", 900, d18.Add(10*time.Hour), d18.Add(14*time.Hour)))
	news := closedOn("news", "news", 20, d18.Add(9*time.Hour), d18.Add(12*time.Hour))
	news.Focus = "tech"
	l.ApplyEvent(news)
	l.ApplyEvent(closedOn("d17", "news", 5, d18.Add(-20*time.Hour), d18.Add(-19*time.Hour))) // Nov 17: the day before exists
	l.ApplyEvent(story("open", "news", "sports", 30, true))                                  // today: not on Nov 18
	delete(l.events, "meme")                                                                 // pruned from the live events, still held for the day pages
	s, err := NewServer(Config{Grafana: "http://g/d/x"}, l, elog.Default())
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
		{"/table?day=2026-11-18", []string{
			"Wednesday, November 18, 2026", `data-id="meme"`, `data-id="news"`, // newest first: meme 10:00, news 09:00
			`<td class="r">900</td>`, `<td class="r hide-m">14:00</td>`, ">Voices<",
			`href="/table?day=2026-11-17">‹ Day before`, `href="/table?day=2026-11-19">Day after ›`, // handlers use the real date
			`href="/front?day=2026-11-18">Front page`, `href="/table?day=2026-11-18&amp;focus=tech"`,
			`href="/table?day=2026-11-18&amp;kind=news"`}, // the kind chips keep the day
			[]string{`data-id="open"`, `data-id="d17"`, "sse-connect", "new since", ">Burst<", `href="/table?view=closed"`}},
		{"/table?day=2026-11-18&focus=tech", []string{`data-id="news"`, "<b>Tech</b>", `href="/table?day=2026-11-18">Table`},
			[]string{`data-id="meme"`}},
		{"/table?day=2026-11-17", []string{`data-id="d17"`, `href="/table?day=2026-11-18">Day after ›`}, []string{"Day before"}},
		{"/table?day=bad", []string{"sse-connect"}, []string{"dayhead"}},
		{"/front?day=2026-11-18", []string{`href="/table?day=2026-11-18">Table`, `href="/table?day=2026-11-18&amp;focus=tech">Tech`}, nil},
		{"/event/meme", []string{"Title meme"}, nil}, // a day table's row expands from the held events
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
	// The day after yesterday is the live table, keeping kind and focus.
	if prev, next, today := l.dayNav(filter{View: ViewOpen, Focus: "tech", Day: "2026-11-18"}, d18, now); prev != "/table?day=2026-11-17&focus=tech" || next != "/table?focus=tech" || !today {
		t.Errorf("Nov 18 nav: %q %q %v", prev, next, today)
	}

	// The day table leaves the live table's "new since" cookie alone.
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/table?day=2026-11-18", nil))
	if cookieNamed(w, seenCookie) != nil {
		t.Error("day table set the seen cookie")
	}
}
