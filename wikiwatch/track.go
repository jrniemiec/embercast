package wikiwatch

import (
	"errors"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/cluster"
)

// Defaults. MinEditors is from the archive (2026-11-10 to 17): a page has 5
// or more distinct human editors in an hour about 40 times a day, a mix of
// news (award shows, a celebrity's name change) and classroom vandalism.
const (
	DefaultWindow     = time.Hour
	DefaultBucket     = 5 * time.Minute
	DefaultMinEditors = 5
	DefaultIdleTTL    = 6 * time.Hour
	DefaultSamples    = 5

	// DefaultReplay is how much of wiki.edits work wikiwatch reads again at
	// every start, to rebuild pages and baselines.
	DefaultReplay = 6 * time.Hour
)

// DefaultBurst is burst tuned for pages: most pages see no edit for days,
// so a low floor lets a few edits count, and min_editors does the real
// filtering.
func DefaultBurst() burst.Config {
	c := burst.DefaultConfig()
	c.Floor = 0.2
	c.MinCount = 5
	return c
}

// Config sets the window, the spike rule and eviction.
type Config struct {
	Window     time.Duration // edits and editors are counted over this much event time
	Bucket     time.Duration // window bucket width
	MinEditors int           // a bursting page spikes only with this many distinct editors in the window
	IdleTTL    time.Duration // a page with no edit for this long, and not spiking, is forgotten
	Samples    int           // recent edits kept per page
}

// DefaultConfig returns the defaults above.
func DefaultConfig() Config {
	return Config{Window: DefaultWindow, Bucket: DefaultBucket, MinEditors: DefaultMinEditors,
		IdleTTL: DefaultIdleTTL, Samples: DefaultSamples}
}

// Validate reports the first setting that would make the tracker misbehave.
func (c Config) Validate() error {
	switch {
	case c.Bucket <= 0:
		return errors.New("bucket must be positive")
	case c.Window < c.Bucket:
		return errors.New("window must be at least one bucket")
	case c.MinEditors < 1:
		return errors.New("min_editors must be at least 1")
	case c.IdleTTL < c.Window:
		return errors.New("idle_ttl must be at least window")
	case c.Samples < 0:
		return errors.New("samples must not be negative")
	}
	return nil
}

// Page is one Wikipedia page's recent activity.
type Page struct {
	Title   string
	Created time.Time   // event time of the edit that created it, if seen; zero otherwise
	Last    time.Time   // event time of the newest edit
	Samples []bus.Edit  // the newest edits, newest last, up to Config.Samples
	Spiking bool        // bursting, with at least Config.MinEditors editors; set by Tracker
	Score   burst.Score // from the last closed bucket; set by Tracker
	Summary string      // first lines of the page, from Wikipedia; empty until fetched

	bursting bool
	win      cluster.Window
}

// Edits returns the edits in the window.
func (p *Page) Edits() int { return p.win.Posts() }

// Editors returns the distinct editors in the window.
func (p *Page) Editors() int { return p.win.Authors() }

// Update is one page's state after one bucket closed. Spiking is the state
// after this bucket; Page.Spiking is the state after the last one, which
// differs when one Tick closes several buckets.
type Update struct {
	Page    *Page
	Spiking bool
	burst.Result
}

// Tracker runs burst over the pages being edited. It is not safe for
// concurrent use.
type Tracker struct {
	cfg     Config
	counter *burst.Counter
	pages   map[string]*Page
}

// NewTracker returns an empty Tracker; both configs must be valid.
func NewTracker(cfg Config, bcfg burst.Config) *Tracker {
	return &Tracker{cfg: cfg, counter: burst.NewCounter(bcfg), pages: make(map[string]*Page)}
}

// Add counts e for its page. now is its Kafka record time: an edit dated
// after it counts as made then. An edit for a bucket burst has already
// closed is kept in the window but not counted for burst.
func (t *Tracker) Add(e bus.Edit, now time.Time) *Page {
	at := e.At
	if at.After(now) {
		at = now
	}
	p := t.pages[e.Title]
	if p == nil {
		p = &Page{Title: e.Title, win: cluster.NewWindow(t.cfg.Bucket)}
		t.pages[e.Title] = p
	}
	if e.New {
		p.Created = at
	}
	if at.After(p.Last) {
		p.Last = at
	}
	p.win.Add(at, e.User, nil)
	if t.cfg.Samples > 0 {
		if len(p.Samples) == t.cfg.Samples {
			p.Samples = append(p.Samples[:0], p.Samples[1:]...)
		}
		p.Samples = append(p.Samples, e)
	}
	t.counter.Add(e.Title, at, 1)
	return p
}

// Get returns the page with title, or nil if it is not tracked.
func (t *Tracker) Get(title string) *Page { return t.pages[title] }

// Len returns how many pages are tracked.
func (t *Tracker) Len() int { return len(t.pages) }

// Tick closes every bucket that ends at or before now, sets each page's
// Score and Spiking, and returns the updates of spiking pages: start,
// continue and end of spiking, oldest first within a page. Then it forgets
// pages idle for IdleTTL that are not spiking, and returns those too.
func (t *Tracker) Tick(now time.Time) (ups []Update, evicted []*Page) {
	for _, p := range t.pages {
		p.win.Expire(now.Add(-t.cfg.Window))
	}
	for _, r := range t.counter.Advance(now) {
		p := t.pages[r.Key]
		if p == nil {
			continue
		}
		p.Score = r.Score
		switch r.Change {
		case burst.Start:
			p.bursting = true
		case burst.End:
			p.bursting = false
		}
		was := p.Spiking
		p.Spiking = p.bursting && p.Editors() >= t.cfg.MinEditors
		switch {
		case p.Spiking && !was:
			r.Change = burst.Start
		case p.Spiking:
			r.Change = burst.Continue
		case was:
			r.Change = burst.End
		default:
			continue
		}
		ups = append(ups, Update{Page: p, Spiking: p.Spiking, Result: r})
	}
	for title, p := range t.pages {
		if !p.Spiking && now.Sub(p.Last) >= t.cfg.IdleTTL {
			delete(t.pages, title)
			t.counter.Delete(title)
			evicted = append(evicted, p)
		}
	}
	return ups, evicted
}
