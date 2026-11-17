// Package match decides which sightings belong to one event: a rising
// Bluesky cluster and a spiking Wikipedia page about the same story become
// one event, confirmed by the second family.
package match

import (
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// Window holds the open events, those not yet closed, with two indexes: a
// sighting's source and ref to the event holding it, so a cluster or page
// published again updates its event, and an entity to the events naming
// it, for candidates. A closed event is dropped at the next Advance; a later
// sighting of the same cluster or page then opens a new event. No clock of
// its own: every time is passed in.
type Window struct {
	cfg      event.Config
	events   map[string]*event.Event        // by ID
	byRef    map[string]string              // refKey → event ID
	byEntity map[string]map[string]struct{} // entityKey → event IDs
}

// Update is one change Advance made to an event, to publish.
type Update struct {
	Event  *event.Event
	Change event.Change
}

// NewWindow returns an empty Window applying cfg's timeouts.
func NewWindow(cfg event.Config) *Window {
	return &Window{
		cfg:      cfg,
		events:   make(map[string]*event.Event),
		byRef:    make(map[string]string),
		byEntity: make(map[string]map[string]struct{}),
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

// Naming returns the open events whose entities or page titles (without
// their bracketed part) include name, compared case-insensitively, oldest
// first.
func (w *Window) Naming(name string) []*event.Event {
	ids := w.byEntity[entityKey(name)]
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
	return e, event.ChangeOpened, nil
}

// Add puts s into the open event e, as event.Event.Add does, and updates the
// indexes. If s was held by another open event, it moves to e.
func (w *Window) Add(e *event.Event, s event.Sighting, now time.Time) (event.Change, error) {
	w.unindex(e)
	ch, err := e.Add(s, now)
	w.index(e)
	return ch, err
}

// Advance applies the event timeouts at now, returns the events that
// changed, oldest first, and drops the closed ones from the window.
func (w *Window) Advance(now time.Time) []Update {
	var ups []Update
	for _, e := range w.Events() {
		ch := e.Advance(now, w.cfg)
		if ch == event.ChangeNone {
			continue
		}
		ups = append(ups, Update{Event: e, Change: ch})
		if e.State == event.Closed {
			w.unindex(e)
			delete(w.events, e.ID)
		}
	}
	return ups
}

func (w *Window) index(e *event.Event) {
	for _, s := range e.Sightings {
		w.byRef[refKey(s.Source, s.Ref)] = e.ID
	}
	for _, k := range entityKeys(e) {
		ids := w.byEntity[k]
		if ids == nil {
			ids = make(map[string]struct{})
			w.byEntity[k] = ids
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
	for _, k := range entityKeys(e) {
		if ids := w.byEntity[k]; ids != nil {
			delete(ids, e.ID)
			if len(ids) == 0 {
				delete(w.byEntity, k)
			}
		}
	}
}

// entityKeys returns the keys of every name of e's sightings, not only the
// first 12 that Event.Entities keeps.
func entityKeys(e *event.Event) []string {
	var keys []string
	for _, s := range e.Sightings {
		for _, name := range names(s) {
			if k := entityKey(name); !slices.Contains(keys, k) {
				keys = append(keys, k)
			}
		}
	}
	return keys
}

// names returns what s is about, as s spells it, without repeats: a
// cluster's entities, or a Wikipedia page's title without its bracketed
// part, since a page is named by its title the way a cluster names its
// entities.
func names(s event.Sighting) []string {
	all := s.Entities
	if s.Source == event.SourceWiki {
		all = append([]string{pageName(s.Ref)}, s.Entities...)
	}
	var out, keys []string
	for _, name := range all {
		if k := entityKey(name); k != "" && !slices.Contains(keys, k) {
			out, keys = append(out, name), append(keys, k)
		}
	}
	return out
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

func entityKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

func sortEvents(es []*event.Event) {
	slices.SortFunc(es, func(a, b *event.Event) int {
		if c := a.FirstSeen.Compare(b.FirstSeen); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
}
