package match

import (
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// maxCandidates caps the events score.go compares a sighting with.
const maxCandidates = 10

// Candidate is an open event that may be the same story as a sighting.
type Candidate struct {
	Event  *event.Event
	Shared []string // the names both have, as the sighting spells them
}

// Candidates returns the open events that may be the same story as s, for
// score.go to decide: those sharing a name with s (an entity, or a page
// title without its bracketed part, compared case-insensitively) whose
// time span is within OpenWindow of s's. Same-family events count: several
// clusters can be one story. The event already holding s is left out, so
// call Holding first. Most shared names first, then the most recently
// seen, at most maxCandidates.
//
// A sighting with no names, such as an untitled cluster, has no
// candidates; work match skips untitled clusters rather than open an event
// that the titled cluster could never move out of.
func (w *Window) Candidates(s event.Sighting) []Candidate {
	held := w.Holding(s)
	byID := make(map[string]*Candidate)
	for _, name := range names(s) {
		for _, e := range w.Naming(name) {
			if e == held || gap(s, e) > w.cfg.OpenWindow {
				continue
			}
			c := byID[e.ID]
			if c == nil {
				c = &Candidate{Event: e}
				byID[e.ID] = c
			}
			c.Shared = append(c.Shared, name)
		}
	}
	out := make([]Candidate, 0, len(byID))
	for _, c := range byID {
		out = append(out, *c)
	}
	slices.SortFunc(out, func(a, b Candidate) int {
		if d := len(b.Shared) - len(a.Shared); d != 0 {
			return d
		}
		if d := b.Event.LastSeen().Compare(a.Event.LastSeen()); d != 0 {
			return d
		}
		return strings.Compare(a.Event.ID, b.Event.ID)
	})
	if len(out) > maxCandidates {
		out = out[:maxCandidates]
	}
	return out
}

// gap returns the time between s's span and e's, zero if they overlap.
func gap(s event.Sighting, e *event.Event) time.Duration {
	return max(s.FirstSeen.Sub(e.LastSeen()), e.FirstSeen.Sub(s.LastSeen), 0)
}
