package web

import (
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/event"
)

var now = time.Date(2026, 11, 19, 15, 0, 0, 0, time.Local)

func ev(id, state, kind string, first time.Time) *event.Event {
	return &event.Event{ID: id, State: state, Kind: kind, FirstSeen: first, UpdatedAt: first}
}

func TestSSE(t *testing.T) {
	got := string(sse("row-e1", []byte("<tr>\n  <td>a</td>\n</tr>")))
	want := "event: row-e1\ndata: <tr>\ndata:   <td>a</td>\ndata: </tr>\n\n"
	if got != want {
		t.Errorf("sse = %q, want %q", got, want)
	}
}

func TestFilterMatch(t *testing.T) {
	day := midnight(now)
	closed := ev("c", event.Closed, "news", now.Add(-5*time.Hour))
	closed.ConfirmedAt, closed.ClosedAt = now.Add(-4*time.Hour), now.Add(-time.Hour)
	stale := *closed
	stale.Stale = true
	expired := ev("x", event.Closed, "news", now.Add(-13*time.Hour))
	expired.Expired, expired.ClosedAt = true, now.Add(-time.Hour)
	for _, c := range []struct {
		name string
		f    filter
		e    *event.Event
		want bool
	}{
		{"open news, stories", filter{View: ViewOpen, Kind: KindStories}, ev("a", event.Unconfirmed, "news", now), true},
		{"open page only, stories", filter{View: ViewOpen, Kind: KindStories}, ev("a", event.Unconfirmed, "", now), true},
		{"open spam, stories", filter{View: ViewOpen, Kind: KindStories}, ev("a", event.Unconfirmed, "spam", now), false},
		{"open spam, all", filter{View: ViewOpen, Kind: KindAll}, ev("a", event.Unconfirmed, "spam", now), true},
		{"open meme, news", filter{View: ViewOpen, Kind: "news"}, ev("a", event.Unconfirmed, "meme", now), false},
		{"closed confirmed, open view", filter{View: ViewOpen, Kind: KindStories}, closed, false},
		{"closed confirmed, closed view", filter{View: ViewClosed, Kind: KindStories}, closed, true},
		{"closed by a restart", filter{View: ViewClosed, Kind: KindStories}, &stale, false},
		{"expired", filter{View: ViewClosed, Kind: KindAll}, expired, false},
		{"nil", filter{View: ViewOpen, Kind: KindAll}, nil, false},
		{"tech filter, general event", filter{View: ViewOpen, Kind: KindStories, Focus: "tech"}, ev("a", event.Unconfirmed, "news", now), false},
		{"tech filter, tech event", filter{View: ViewOpen, Kind: KindStories, Focus: "tech"}, focused(ev("a", event.Unconfirmed, "news", now), "tech"), true},
		{"tech filter, tech spam", filter{View: ViewOpen, Kind: KindStories, Focus: "tech"}, focused(ev("a", event.Unconfirmed, "spam", now), "tech"), false},
		{"no filter, tech event", filter{View: ViewOpen, Kind: KindStories}, focused(ev("a", event.Unconfirmed, "news", now), "tech"), true},
	} {
		if got := c.f.match(c.e, day); got != c.want {
			t.Errorf("%s: match = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestRowsNewestFirstAndPrune(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(ev("old", event.Unconfirmed, "news", now.Add(-3*time.Hour)))
	l.ApplyEvent(ev("new", event.Unconfirmed, "news", now.Add(-time.Hour)))
	l.ApplyEvent(ev("gone", event.Unconfirmed, "news", now.Add(-2*time.Hour)))
	if old := l.ApplyEvent(ev("gone", event.Closed, "news", now.Add(-2*time.Hour))); old == nil {
		t.Error("closing gone: old = nil, want the open event")
	}
	rows := l.rows(filter{View: ViewOpen, Kind: KindStories}, now, now)
	var ids []string
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	if got := strings.Join(ids, ","); got != "new,old" {
		t.Errorf("rows = %s, want new,old", got)
	}

	l.ApplyCluster(bus.Cluster{ID: "c1", At: now.Add(-7 * time.Hour), Burst: 3, Rising: true})
	l.ApplyCluster(bus.Cluster{ID: "c1", At: now.Add(-time.Hour), Burst: 5, Rising: true})
	l.Prune(now)
	if n := len(l.series["c1"]); n != 1 {
		t.Errorf("after prune: %d points, want 1", n)
	}
	if n := len(l.rising); n != 0 {
		t.Errorf("after prune: %d rising, want 0 (last message an hour ago)", n)
	}
}

// An open event's numbers count active sightings only; a closed one's, all.
func TestRowCountsActive(t *testing.T) {
	now := time.Now()
	e := &event.Event{ID: "e", State: event.Unconfirmed, FirstSeen: now, UpdatedAt: now, Sightings: []event.Sighting{
		{Source: "bsky", Ref: "a", Size: 100, Burst: 2, Active: true},
		{Source: "bsky", Ref: "b", Size: 900, Burst: 20},
		{Source: "wiki", Ref: "P", Title: "P", Size: 7, Burst: 5},
	}}
	l := NewLive(6*time.Hour, nil, now)
	if r := l.rowOf(e, now, now); r.Posts != "100" || r.Edits != "" || r.Burst != "2.0" || r.BurstHi || !r.HasW || r.WActive {
		t.Errorf("open: %+v", r)
	}
	e.Sightings[0].Active = false
	if r := l.rowOf(e, now, now); r.Posts != "" || r.Burst != "" {
		t.Errorf("open, quiet: posts %q burst %q", r.Posts, r.Burst)
	}
	e.State = event.Closed
	if r := l.rowOf(e, now, now); r.Posts != "1,000" || r.Edits != "7" || r.Burst != "20.0" {
		t.Errorf("closed: posts %q edits %q burst %q", r.Posts, r.Edits, r.Burst)
	}
}

func TestComma(t *testing.T) {
	for n, want := range map[int]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567", -1234: "-1,234"} {
		if got := comma(n); got != want {
			t.Errorf("comma(%d) = %s, want %s", n, got, want)
		}
	}
}

func focused(e *event.Event, name string) *event.Event {
	e.Focus = name
	return e
}

func TestFilterQueryFocus(t *testing.T) {
	f := filterFrom(url.Values{"focus": {"tech"}, "kind": {"news"}})
	if f.Focus != "tech" || f.query() != "?focus=tech&kind=news" {
		t.Fatalf("filter %+v query %q", f, f.query())
	}
}

func TestFocusesListed(t *testing.T) {
	l := NewLive(6*time.Hour, nil, now)
	l.ApplyEvent(ev("a", event.Unconfirmed, "news", now))
	l.ApplyEvent(focused(ev("b", event.Unconfirmed, "news", now), "tech"))
	l.ApplyEvent(focused(ev("c", event.Unconfirmed, "news", now), "climate"))
	if got := l.focuses(""); !slices.Equal(got, []string{"climate", "tech"}) {
		t.Fatalf("focuses %q", got)
	}
	if got := l.focuses("space"); !slices.Equal(got, []string{"climate", "space", "tech"}) {
		t.Fatalf("with the page's own: %q", got)
	}
}
