package web

import (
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
		{"open news, stories", filter{ViewOpen, KindStories}, ev("a", event.Unconfirmed, "news", now), true},
		{"open page only, stories", filter{ViewOpen, KindStories}, ev("a", event.Unconfirmed, "", now), true},
		{"open spam, stories", filter{ViewOpen, KindStories}, ev("a", event.Unconfirmed, "spam", now), false},
		{"open spam, all", filter{ViewOpen, KindAll}, ev("a", event.Unconfirmed, "spam", now), true},
		{"open meme, news", filter{ViewOpen, "news"}, ev("a", event.Unconfirmed, "meme", now), false},
		{"closed confirmed, open view", filter{ViewOpen, KindStories}, closed, false},
		{"closed confirmed, closed view", filter{ViewClosed, KindStories}, closed, true},
		{"closed by a restart", filter{ViewClosed, KindStories}, &stale, false},
		{"expired", filter{ViewClosed, KindAll}, expired, false},
		{"nil", filter{ViewOpen, KindAll}, nil, false},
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
	rows := l.rows(filter{ViewOpen, KindStories}, now, now)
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
