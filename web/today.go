package web

import (
	"cmp"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// Views and kind filters.
const (
	ViewOpen   = "open"
	ViewClosed = "closed" // confirmed events closed today

	KindStories = ""           // the default: storyKinds
	KindAll     = "unfiltered" // every kind, spam and bots too
)

// storyKinds are shown by default. "" is an event with no social sighting:
// Wikipedia pages only.
var storyKinds = map[string]bool{"news": true, "live_event": true, "broadcast": true, "discussion": true, "meme": true, "": true}

// kindChips are the kind filters on the page, in order.
var kindChips = []struct{ Kind, Label, Tip string }{
	{KindStories, "stories", "All five kinds, plus Wikipedia-only events"},
	{"news", "news", "Something happened or was reported"},
	{"live_event", "live", "A game, match or ceremony happening now"},
	{"broadcast", "broadcast", "Reactions to a TV, radio or stream as it airs"},
	{"discussion", "discussion", "Opinion or debate, not tied to an event"},
	{"meme", "meme", "A joke or phrase copied and shared"},
	{KindAll, "unfiltered", "Every kind, spam and bots too"},
}

// filter is what a page shows: a view, a kind and a focus area ("" for
// every event, focus or not); on a day table, the day (YYYY-MM-DD) instead
// of the view.
type filter struct {
	View, Kind, Focus string
	Day               string // checked by the page; "" on the live table
	Adult             bool   // show adult events (event.Event.Adult); hidden by default
}

// filterOf is r's filter; the public listener never shows adult events,
// nor the unfiltered kinds (spam, bots).
func filterOf(r *http.Request) filter {
	f := filterFrom(r.URL.Query())
	if isPublic(r) {
		f.Adult = false
		if f.Kind == KindAll {
			f.Kind = KindStories
		}
	}
	return f
}

// filterFrom reads a filter from a request's query, defaulting bad values.
func filterFrom(q url.Values) filter {
	f := filter{View: q.Get("view"), Kind: q.Get("kind"), Focus: q.Get("focus"), Day: q.Get("day"), Adult: q.Get("adult") == "1"}
	if f.View != ViewClosed {
		f.View = ViewOpen
	}
	return f
}

// query renders f as a query string, leaving out defaults.
func (f filter) query() string {
	v := url.Values{}
	if f.View != ViewOpen {
		v.Set("view", f.View)
	}
	if f.Kind != KindStories {
		v.Set("kind", f.Kind)
	}
	if f.Focus != "" {
		v.Set("focus", f.Focus)
	}
	if f.Day != "" {
		v.Set("day", f.Day)
	}
	if f.Adult {
		v.Set("adult", "1")
	}
	if len(v) == 0 {
		return ""
	}
	return "?" + v.Encode()
}

// kindOK reports whether e's kind passes f. An adult event passes only
// when f shows adult events, whatever the kind.
func (f filter) kindOK(e *event.Event) bool {
	if e.Adult && !f.Adult {
		return false
	}
	switch f.Kind {
	case KindAll:
		return true
	case KindStories:
		return storyKinds[e.Kind]
	}
	return e.Kind == f.Kind
}

// match reports whether f shows e.
func (f filter) match(e *event.Event, day time.Time) bool {
	if e == nil || !f.kindOK(e) || (f.Focus != "" && e.Focus != f.Focus) {
		return false
	}
	if f.View == ViewClosed {
		return closedToday(e, day)
	}
	return open(e)
}

// rowView is one table row.
type rowView struct {
	ID, Title, Entities, Category, Kind string
	Adult                               bool
	FirstSeen, FirstSrc                 string
	Wiki, WikiURL, WikiSince            string // the first Wikipedia page and when it started spiking; empty if none
	HasB, BActive, HasW, WActive        bool
	Spark                               template.HTML
	Burst                               string // "" when nothing is counted
	BurstHi                             bool
	Posts, Edits                        string // "" when the event has no such sighting, or (open) none active
	Updated                             string // "3m ago", or "closed 12:55"
	New                                 bool
	// A day table's row: the day's totals instead of the live columns.
	Day                    bool
	Voices, Editors, Ended string // "" when the event has no such sighting; Ended "open" when it has not
}

// clock formats t as local HH:MM, with the date when it is not today's.
func clock(t, now time.Time) string {
	t, now = t.Local(), now.Local() // event times decode in UTC
	if midnight(t).Equal(midnight(now)) {
		return t.Format("15:04")
	}
	return t.Format("Jan 2 15:04")
}

// comma formats n with thousands separators.
func comma(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0 && s[i-1] != '-'; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// row builds e's row; its numbers are tallyOf's. Call it with l.mu held.
func (l *Live) row(e *event.Event, now, lastVisit time.Time) rowView {
	r := rowView{ID: e.ID, Title: e.Title, Category: e.Category, Kind: e.Kind, Adult: e.Adult,
		FirstSeen: clock(e.FirstSeen, now), FirstSrc: "B"}
	if e.FirstSource == "wiki" {
		r.FirstSrc = "W"
	}
	ents := e.Entities
	if len(ents) > 5 {
		ents = ents[:5]
	}
	r.Entities = strings.Join(ents, " · ")
	var firstWiki time.Time
	for _, s := range e.Sightings {
		if s.Source == "wiki" && (r.Wiki == "" || s.FirstSeen.Before(firstWiki)) {
			r.Wiki, r.WikiURL, firstWiki = s.Title, s.URL, s.FirstSeen
		}
	}
	if r.Wiki != "" {
		r.WikiSince = clock(firstWiki, now)
	}
	t := tallyOf(e)
	r.HasB, r.BActive, r.HasW, r.WActive = t.HasB, t.BActive, t.HasW, t.WActive
	if t.CountB || t.CountW {
		r.Burst, r.BurstHi = fmt.Sprintf("%.1f", t.Burst), t.Burst > 12
	}
	if t.CountB {
		r.Posts = comma(t.Posts)
	}
	if t.CountW {
		r.Edits = comma(t.Edits)
	}
	if open(e) {
		r.Updated = fmt.Sprintf("%dm ago", int(now.Sub(e.UpdatedAt).Minutes()))
	} else {
		r.Updated = "closed " + clock(e.ClosedAt, now)
	}
	r.New = e.FirstSeen.After(lastVisit)
	r.Spark = l.sparkFor(e, now).svg(150, 22, false)
	return r
}

// rowOf builds e's row.
func (l *Live) rowOf(e *event.Event, now, lastVisit time.Time) rowView {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.row(e, now, lastVisit)
}

// today returns the local midnight the day's numbers count from.
func (l *Live) today() time.Time {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.day
}

// rows builds the rows f shows, newest first: by first seen when open, by
// close when closed.
func (l *Live) rows(f filter, now, lastVisit time.Time) []rowView {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var es []*event.Event
	for _, e := range l.events {
		if f.match(e, l.day) {
			es = append(es, e)
		}
	}
	slices.SortFunc(es, func(a, b *event.Event) int {
		if f.View == ViewClosed {
			return cmp.Or(b.ClosedAt.Compare(a.ClosedAt), cmp.Compare(a.ID, b.ID))
		}
		return cmp.Or(b.FirstSeen.Compare(a.FirstSeen), cmp.Compare(a.ID, b.ID))
	})
	out := make([]rowView, len(es))
	for i, e := range es {
		out[i] = l.row(e, now, lastVisit)
	}
	return out
}

// dayRows builds the rows of the events that ran on the local day starting
// at day and pass f's kind and focus, newest first: the events the day's
// front page is made from, with the day's totals.
func (l *Live) dayRows(f filter, day, now time.Time) []rowView {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var es []*event.Event
	for _, e := range l.past {
		if f.kindOK(e) && (f.Focus == "" || e.Focus == f.Focus) && onDay(e, day) {
			es = append(es, e)
		}
	}
	slices.SortFunc(es, func(a, b *event.Event) int {
		return cmp.Or(b.FirstSeen.Compare(a.FirstSeen), cmp.Compare(a.ID, b.ID))
	})
	out := make([]rowView, len(es))
	for i, e := range es {
		r := l.row(e, now, now)
		t := tallyOf(e)
		r.Day, r.FirstSeen, r.Ended = true, clock(e.FirstSeen, day), "open"
		if t.HasB {
			r.Voices = comma(t.Voices)
		}
		if t.HasW {
			r.Editors = comma(t.Editors)
		}
		if !open(e) {
			r.Ended = clock(e.ClosedAt, day)
		}
		out[i] = r
	}
	return out
}

// dayNav returns the links to the day before and after day, keeping f's
// kind and focus: none before the oldest day held, the live table after
// yesterday. today: the after link is the live table.
func (l *Live) dayNav(f filter, day, now time.Time) (prev, next string, today bool) {
	l.mu.RLock()
	first := l.firstDay()
	l.mu.RUnlock()
	if day.After(first) {
		g := f
		g.Day = day.AddDate(0, 0, -1).Format(time.DateOnly)
		prev = "/table" + g.query()
	}
	g := f
	g.View, g.Day = ViewOpen, ""
	if d := day.AddDate(0, 0, 1); d.Before(midnight(now)) {
		g.Day = d.Format(time.DateOnly)
	}
	return prev, "/table" + g.query(), g.Day == ""
}

// detailView is a row's expanded space.
type detailView struct {
	ID, Title, Summary string
	Mixed              bool
	Spark              template.HTML
	Sightings          []sightingView
}

type sightingView struct {
	Wiki             bool
	Title, URL, Desc string
	Active           bool
	Voices, Size     string
	Burst            string // "" when nothing is counted
	Posts            []postView
	Links            []linkView
	Edits            []editView
	More             int // items past shown in the longer of posts and edits
}

type postView struct {
	Text, URL, CardURL, CardTitle string
	Hidden                        bool
}

type linkView struct {
	URL, Title, Host string
	Shares           int
}

type editView struct {
	At, User, Comment, Bytes string
	Neg, Hidden              bool
}

// shown is how many posts and edits a sighting shows before "+N more".
const shown = 3

// host returns u's host name without "www.".
func host(u string) string {
	p, err := url.Parse(u)
	if err != nil {
		return ""
	}
	return strings.TrimPrefix(p.Hostname(), "www.")
}

// editViewOf is an edit as the pages show it.
func editViewOf(ed event.Edit, now time.Time) editView {
	b := fmt.Sprint(ed.Bytes)
	if ed.Bytes > 0 {
		b = "+" + b
	}
	return editView{At: clock(ed.At, now), User: ed.User, Comment: ed.Comment, Bytes: b, Neg: ed.Bytes < 0}
}

// detail builds the expanded space of the event id, false if not held.
func (l *Live) detail(id string, now time.Time) (detailView, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	e := l.events[id]
	if e == nil {
		e = l.past[id] // a day table's row, pruned from the live events
	}
	if e == nil {
		return detailView{}, false
	}
	d := detailView{ID: e.ID, Title: e.Title, Summary: e.Summary, Mixed: e.Mixed, Spark: l.sparkFor(e, now).svg(600, 90, true)}
	for _, s := range e.Sightings {
		sv := sightingView{Wiki: s.Source == "wiki", Title: s.Title, URL: s.URL, Desc: s.Description, Active: s.Active,
			Voices: comma(s.Voices), Size: comma(s.Size), Burst: fmt.Sprintf("%.1f", s.Burst)}
		for i, p := range s.Posts {
			pv := postView{Text: p.Text, URL: p.URL, Hidden: i >= shown}
			if p.Card != nil {
				pv.CardURL, pv.CardTitle = p.Card.URL, cmp.Or(p.Card.Title, host(p.Card.URL))
			}
			sv.Posts = append(sv.Posts, pv)
		}
		for _, k := range s.Links {
			sv.Links = append(sv.Links, linkView{URL: k.URL, Title: cmp.Or(k.Title, k.URL), Host: host(k.URL), Shares: k.Shares})
		}
		for i, ed := range s.Edits {
			v := editViewOf(ed, now)
			v.Hidden = i >= shown
			sv.Edits = append(sv.Edits, v)
		}
		sv.More = max(len(s.Posts), len(s.Edits)) - shown
		d.Sightings = append(d.Sightings, sv)
	}
	return d, true
}

// panelsView is the four panels under the strip.
type panelsView struct {
	Open, NewHour, WithWiki int
	PerHour                 []int         // events opened in each hour today
	Rate                    template.HTML // PerHour as bars
}

// newWithin is how recent a "new" event in the panels is.
const newWithin = time.Hour

// panels builds the panels over the events whose kind passes f: open ones,
// those opened within newWithin, those with a Wikipedia page, and how many
// opened in each hour today.
func (l *Live) panels(f filter, now time.Time) panelsView {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var p panelsView
	for _, e := range l.events {
		if !open(e) || !f.kindOK(e) {
			continue
		}
		p.Open++
		if now.Sub(e.FirstSeen) <= newWithin {
			p.NewHour++
		}
		for _, s := range e.Sightings {
			if s.Source == "wiki" {
				p.WithWiki++
				break
			}
		}
	}
	hours := int(now.Sub(l.day)/time.Hour) + 1
	perHour := make([]int, hours)
	for _, o := range l.opened {
		if !f.kindOK(&event.Event{Kind: o.kind, Adult: o.adult}) {
			continue
		}
		if h := int(o.at.Sub(l.day) / time.Hour); h >= 0 && h < hours {
			perHour[h]++
		}
	}
	top := 2
	for _, n := range perHour {
		top = max(top, n)
	}
	var b strings.Builder
	w := 240.0 / float64(hours)
	for i, n := range perHour {
		fill := "#2a3a44"
		if i == hours-1 {
			fill = "#ffb000"
		}
		ht := float64(n) / float64(top) * 24
		// The transparent full-height rect makes an empty hour hoverable too;
		// page.js shows data-tip in the panel's label.
		fmt.Fprintf(&b, `<g data-tip="%02d:00–%02d:00 · %d new"><rect x="%.1f" y="0" width="%.1f" height="26" fill="transparent"/><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s"/></g>`,
			i, i+1, n, float64(i)*w, w, float64(i)*w+1, 26-ht, max(w-2, 1), ht, fill)
	}
	p.PerHour = perHour
	p.Rate = template.HTML(b.String()) // built from numbers only
	return p
}

// stripView is the top strip.
type stripView struct {
	PostsPerSec, EditsPerSec string
	Rising                   int
	Cost, Lag, Clock         string
	LagHigh                  bool
	Grafana                  string // URL; "" for no link
	Tech                     bool   // the page is the tech table: the nav marks Tech, not Table
	Day                      string // a day table's day, YYYY-MM-DD: the nav links stay on it
}

// risingCount returns how many clusters are rising.
func (l *Live) risingCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.rising)
}

// todayCost returns the dollars spent on LLM calls today.
func (l *Live) todayCost() float64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.cost
}

// focuses returns the focus areas of the events held, sorted, with on (the
// page's own, if any) among them even when no event has it now.
func (l *Live) focuses(on string) []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []string
	if on != "" {
		out = append(out, on)
	}
	for _, e := range l.events {
		if e.Focus != "" && !slices.Contains(out, e.Focus) {
			out = append(out, e.Focus)
		}
	}
	slices.Sort(out)
	return out
}
