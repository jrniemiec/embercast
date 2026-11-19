// Package match decides which sightings belong to one event: a rising
// Bluesky cluster and a spiking Wikipedia page about the same story become
// one event, confirmed by the second family.
package match

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/jrniemiec/embercast/event"
)

// DefaultMinCosine is the cosine similarity at which an open event becomes a
// candidate without a shared word, and at which a page joins one that
// shares a word. Measured 2026-11-17: spike text against the right
// cluster's centroid 0.64-0.68, against unrelated ones at most 0.47.
const DefaultMinCosine = 0.5

// DefaultJoinCosine is the cosine similarity at which a cluster joins a
// candidate. Measured on the night of 2026-11-17: about half the cluster
// joins at 0.60-0.70 were another story, most at 0.70-0.80 the same one.
const DefaultJoinCosine = 0.7

// DefaultPageJoinCosine is the cosine similarity at which a page joins a
// candidate without a shared word: a page's text scores lower against a
// centroid than two centroids do, and the right pages scored 0.64-0.67.
const DefaultPageJoinCosine = 0.6

// Defaults for summarizing events (work match): an event of at least
// DefaultSummaryMinSightings sightings is summarized by the LLM when it is
// confirmed or merged, or has DefaultSummaryAfter new sightings since its
// last summary; at most once per DefaultSummaryEvery.
const (
	DefaultSummaryMinSightings = 2
	DefaultSummaryAfter        = 3
	DefaultSummaryEvery        = 10 * time.Minute
)

// DefaultReplay is how much of bsky.clusters and wiki.spikes work match
// reads again at start: event.DefaultOpenWindow plus
// event.DefaultCloseAfter, so the replay sees every event still open.
const DefaultReplay = 18 * time.Hour

// Config sets the event timeouts, the candidate rule, the join rule and the
// merge rule.
type Config struct {
	Event           event.Config
	MinCosine       float64 // a sighting and an event this similar are candidates; a page this similar sharing a word joins
	JoinCosine      float64 // a cluster this similar to a candidate joins it
	PageJoinCosine  float64 // a page this similar to a candidate joins it without a shared word
	MergeCosine     float64 // two events with clusters this similar merge
	PageMergeCosine float64 // two events with a page and another sighting this similar merge
}

// DefaultConfig returns the defaults.
func DefaultConfig() Config {
	return Config{Event: event.DefaultConfig(), MinCosine: DefaultMinCosine, JoinCosine: DefaultJoinCosine,
		PageJoinCosine: DefaultPageJoinCosine, MergeCosine: DefaultMergeCosine, PageMergeCosine: DefaultPageMergeCosine}
}

// Validate reports the first setting that would make matching misbehave.
func (c Config) Validate() error {
	switch {
	case c.MinCosine <= 0 || c.MinCosine > 1:
		return errors.New("min_cosine must be in (0, 1]")
	case c.JoinCosine < c.MinCosine || c.JoinCosine > 1:
		return errors.New("join_cosine must be in [min_cosine, 1]")
	case c.PageJoinCosine < c.MinCosine || c.PageJoinCosine > 1:
		return errors.New("page_join_cosine must be in [min_cosine, 1]")
	case c.MergeCosine < c.MinCosine || c.MergeCosine > 1:
		return errors.New("merge_cosine must be in [min_cosine, 1]")
	case c.PageMergeCosine < c.MinCosine || c.PageMergeCosine > 1:
		return errors.New("page_merge_cosine must be in [min_cosine, 1]")
	}
	return c.Event.Validate()
}

// Window holds the open events, those not yet closed, with two indexes: a
// sighting's source and ref to the event holding it, so a cluster or page
// published again updates its event, and a word to the events using it,
// for candidates. It also remembers which events changed since the last
// Merge. A closed event is dropped at the next Advance; a later
// sighting of the same cluster or page then opens a new event. No clock of
// its own: every time is passed in.
type Window struct {
	cfg     Config
	events  map[string]*event.Event        // by ID
	byRef   map[string]string              // refKey → event ID
	byWord  map[string]map[string]struct{} // word → event IDs
	touched map[string]bool                // event IDs opened or changed since the last Merge
}

// Update is one change Advance made to an event, to publish.
type Update struct {
	Event  *event.Event
	Change event.Change
}

// NewWindow returns an empty Window.
func NewWindow(cfg Config) *Window {
	return &Window{
		cfg:     cfg,
		events:  make(map[string]*event.Event),
		byRef:   make(map[string]string),
		byWord:  make(map[string]map[string]struct{}),
		touched: make(map[string]bool),
	}
}

// Len returns the number of open events.
func (w *Window) Len() int { return len(w.events) }

// Get returns the open event with id, or nil.
func (w *Window) Get(id string) *event.Event { return w.events[id] }

// Holding returns the open event that already holds a sighting with s's
// source and ref, or nil.
func (w *Window) Holding(s event.Sighting) *event.Event {
	return w.events[w.byRef[refKey(s.Source, s.Ref)]]
}

// Sharing returns the open events whose names use word (see Words), oldest
// first.
func (w *Window) Sharing(word string) []*event.Event {
	ids := w.byWord[word]
	out := make([]*event.Event, 0, len(ids))
	for id := range ids {
		out = append(out, w.events[id])
	}
	sortEvents(out)
	return out
}

// Events returns the open events, oldest first.
func (w *Window) Events() []*event.Event {
	out := make([]*event.Event, 0, len(w.events))
	for _, e := range w.events {
		out = append(out, e)
	}
	sortEvents(out)
	return out
}

// Open opens a new event with s as its first sighting. If an open event
// already has s's ID (the same sighting replayed), that event gets s instead.
func (w *Window) Open(s event.Sighting, now time.Time) (*event.Event, event.Change, error) {
	if e := w.events[event.NewID(s)]; e != nil {
		ch, err := w.Add(e, s, now)
		return e, ch, err
	}
	e := event.Open(s, now)
	w.events[e.ID] = e
	w.index(e)
	w.touched[e.ID] = true
	return e, event.ChangeOpened, nil
}

// Add puts s into the open event e, as event.Event.Add does, and updates the
// indexes. If s was held by another open event, it moves to e.
func (w *Window) Add(e *event.Event, s event.Sighting, now time.Time) (event.Change, error) {
	w.unindex(e)
	ch, err := e.Add(s, now)
	w.index(e)
	w.touched[e.ID] = true
	return ch, err
}

// Advance applies the event timeouts at now, returns the events that
// changed, oldest first, and drops the closed ones from the window.
func (w *Window) Advance(now time.Time) []Update {
	var ups []Update
	for _, e := range w.Events() {
		ch := e.Advance(now, w.cfg.Event)
		if ch == event.ChangeNone {
			continue
		}
		ups = append(ups, Update{Event: e, Change: ch})
		if e.State == event.Closed {
			w.unindex(e)
			delete(w.events, e.ID)
			delete(w.touched, e.ID)
		}
	}
	return ups
}

func (w *Window) index(e *event.Event) {
	for _, s := range e.Sightings {
		w.byRef[refKey(s.Source, s.Ref)] = e.ID
	}
	for _, word := range eventWords(e) {
		ids := w.byWord[word]
		if ids == nil {
			ids = make(map[string]struct{})
			w.byWord[word] = ids
		}
		ids[e.ID] = struct{}{}
	}
}

func (w *Window) unindex(e *event.Event) {
	for _, s := range e.Sightings {
		if k := refKey(s.Source, s.Ref); w.byRef[k] == e.ID {
			delete(w.byRef, k)
		}
	}
	for _, word := range eventWords(e) {
		if ids := w.byWord[word]; ids != nil {
			delete(ids, e.ID)
			if len(ids) == 0 {
				delete(w.byWord, word)
			}
		}
	}
}

// eventWords returns the words of every sighting of e, not only of the
// first 12 entities that Event.Entities keeps.
func eventWords(e *event.Event) []string {
	var out []string
	for _, s := range e.Sightings {
		for _, word := range Words(s) {
			if !slices.Contains(out, word) {
				out = append(out, word)
			}
		}
	}
	return out
}

// stopwords are left out of Words: they join unrelated names.
var stopwords = map[string]bool{
	"the": true, "and": true, "for": true, "new": true, "inc": true, "corp": true, "corporation": true,
}

// Words returns the words of what s is about, without repeats: a
// cluster's entities, or a Wikipedia page's title without its bracketed
// part, since a page is named by its title the way a cluster names its
// entities. Lowercase, punctuation and a trailing "'s" dropped, at least 3
// letters, no stopwords: "Senator Chris Van Hollen's" gives senator,
// chris, van, hollen.
func Words(s event.Sighting) []string {
	names := s.Entities
	if s.Source == event.SourceWiki {
		names = append([]string{pageName(s.Ref)}, s.Entities...)
	}
	var out []string
	for _, name := range names {
		for _, word := range strings.FieldsFunc(strings.ToLower(name), notWordRune) {
			word = strings.TrimSuffix(strings.TrimSuffix(word, "'s"), "’s")
			word = strings.Trim(word, "'’")
			if len([]rune(word)) >= 3 && !stopwords[word] && !slices.Contains(out, word) {
				out = append(out, word)
			}
		}
	}
	return out
}

// notWordRune splits names into words; apostrophes stay, so "'s" can be
// dropped from the word it belongs to.
func notWordRune(r rune) bool {
	return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '\'' && r != '’'
}

// pageName drops a page title's trailing bracketed part: "Mercury
// (planet)" is "Mercury".
func pageName(title string) string {
	if i := strings.LastIndex(title, " ("); i > 0 && strings.HasSuffix(title, ")") {
		return title[:i]
	}
	return title
}

func refKey(source, ref string) string { return source + "\x00" + ref }

func sortEvents(es []*event.Event) {
	slices.SortFunc(es, func(a, b *event.Event) int {
		if c := a.FirstSeen.Compare(b.FirstSeen); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
}
