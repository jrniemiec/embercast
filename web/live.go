package web

import (
	"strings"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/event"
)

// risingFor is how long a rising cluster counts without a new message: a
// rising cluster publishes every bucket (5 min), and its end message can be
// lost to a restart.
const risingFor = 30 * time.Minute

// pastDays is how many days back the day pages (/front?day=) go: events
// that started earlier are dropped at midnight.
const pastDays = 30

// point is one burst score of a cluster, at the event time of its message.
type point struct {
	at    time.Time
	burst float64
}

// opening is one event opened today, for the panels.
type opening struct {
	at    time.Time
	kind  string
	adult bool
}

// Live is the page's model, built from the topics: the events to show, the
// sparkline data, and the numbers in the top strip and panels. Every method
// is safe for concurrent use.
type Live struct {
	mu     sync.RWMutex
	window time.Duration
	prices map[string]classify.Price

	events map[string]*event.Event // open, and confirmed events closed today (see keep)
	past   map[string]*event.Event // every event for the day pages, open or closed (see keepPast)
	opened map[string]opening      // event ID → opened today, closed or not; merged-away ones left out
	series map[string][]point      // cluster ID → burst scores within window
	rising map[string]time.Time    // rising cluster ID → its last message
	edits  map[string][]time.Time  // page title → edit times within window

	posts, wikiEdits int64     // messages read, for the rates
	newestPost       time.Time // event time of the newest post, for the lag
	day              time.Time // local midnight the day's numbers count from
	cost             float64   // dollars of LLM calls since day
}

// NewLive returns an empty model keeping window of sparkline data and
// pricing LLM calls with prices (classify.prices).
func NewLive(window time.Duration, prices map[string]classify.Price, now time.Time) *Live {
	return &Live{window: window, prices: prices, day: midnight(now),
		events: map[string]*event.Event{}, past: map[string]*event.Event{}, opened: map[string]opening{},
		series: map[string][]point{}, rising: map[string]time.Time{}, edits: map[string][]time.Time{}}
}

// midnight returns the start of t's local day.
func midnight(t time.Time) time.Time {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, t.Location())
}

// open reports whether e is still running.
func open(e *event.Event) bool { return e.State != event.Closed }

// closedToday reports whether e is a story that ended today: confirmed,
// closed since day, and not expired, merged away or closed by a restart.
func closedToday(e *event.Event, day time.Time) bool {
	return e.State == event.Closed && !e.ConfirmedAt.IsZero() && !e.Expired && e.MergedInto == "" &&
		!e.Stale && !e.ClosedAt.Before(day)
}

// keepPast reports whether e belongs on the day pages: not merged into
// another story, not closed by a restart (the restart rebuilds it under a new
// ID), and started within pastDays of day.
func keepPast(e *event.Event, day time.Time) bool {
	return e.MergedInto == "" && !e.Stale && !e.FirstSeen.Before(day.AddDate(0, 0, -pastDays))
}

// ApplyEvent stores e, the newest message for its ID, and returns the one it
// replaces (nil if none was held). Events neither open nor closed today are
// dropped.
func (l *Live) ApplyEvent(e *event.Event) (old *event.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	old = l.events[e.ID]
	if open(e) || closedToday(e, l.day) {
		l.events[e.ID] = e
	} else {
		delete(l.events, e.ID)
	}
	if keepPast(e, l.day) {
		l.past[e.ID] = e
	} else {
		delete(l.past, e.ID)
	}
	if e.MergedInto != "" || e.FirstSeen.Before(l.day) {
		delete(l.opened, e.ID)
	} else {
		l.opened[e.ID] = opening{e.FirstSeen, e.Kind, e.Adult}
	}
	return old
}

// ApplyCluster adds c's burst score to its series and tracks whether it is
// rising.
func (l *Live) ApplyCluster(c bus.Cluster) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.series[c.ID] = append(l.series[c.ID], point{c.At, c.Burst})
	if c.Rising {
		l.rising[c.ID] = c.At
	} else {
		delete(l.rising, c.ID)
	}
}

// ApplyEdit counts an edit and keeps its time for the page's sparkline ticks.
func (l *Live) ApplyEdit(title string, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.wikiEdits++
	l.edits[title] = append(l.edits[title], at)
}

// ApplyPost counts a post; at is its event time.
func (l *Live) ApplyPost(at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.posts++
	if at.After(l.newestPost) {
		l.newestPost = at
	}
}

// ApplyLLMCall adds the call's cost to today's, if it was made today. Its
// model is "provider:name"; prices are keyed by name.
func (l *Live) ApplyLLMCall(c bus.LLMCall) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if c.At.Before(l.day) {
		return
	}
	_, name, ok := strings.Cut(c.Model, ":")
	if !ok {
		name = c.Model
	}
	p := l.prices[name]
	l.cost += (float64(c.TokensIn)*p.In + float64(c.TokensOut)*p.Out) / 1e6
}

// Prune drops sparkline data older than the window and stale rising
// clusters, and at a new day the closed events, openings and cost of
// the old one.
func (l *Live) Prune(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	from := now.Add(-l.window)
	for id, ps := range l.series {
		i := 0
		for i < len(ps) && ps[i].at.Before(from) {
			i++
		}
		if i == len(ps) {
			delete(l.series, id)
		} else {
			l.series[id] = ps[i:]
		}
	}
	for title, ts := range l.edits {
		i := 0
		for i < len(ts) && ts[i].Before(from) {
			i++
		}
		if i == len(ts) {
			delete(l.edits, title)
		} else {
			l.edits[title] = ts[i:]
		}
	}
	for id, at := range l.rising {
		if now.Sub(at) > risingFor {
			delete(l.rising, id)
		}
	}
	if day := midnight(now); day.After(l.day) {
		l.day, l.cost = day, 0
		l.opened = map[string]opening{}
		for id, e := range l.events {
			if !open(e) && !closedToday(e, day) {
				delete(l.events, id)
			}
		}
		for id, e := range l.past {
			if !keepPast(e, day) {
				delete(l.past, id)
			}
		}
	}
}

// counts returns the message counters and the newest post's time, for the
// strip's rates and lag.
func (l *Live) counts() (posts, edits int64, newestPost time.Time) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.posts, l.wikiEdits, l.newestPost
}
