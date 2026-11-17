package match

import (
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/event"
)

// maxCandidates caps the events score.go compares a sighting with.
const maxCandidates = 10

// Candidate is an open event that may be the same story as a sighting.
type Candidate struct {
	Event  *event.Event
	Shared []string // the words both use (see Words)
	Cosine float64  // the best cosine similarity of the sighting with any of the event's sightings; 0 without vectors
}

// Candidates returns the open events that may be the same story as s, for
// score.go to decide: those whose time span is within OpenWindow of s's and
// that share a word with s or are at least MinCosine similar to it. Names
// alone miss most cross-source pairs, since a page title and a cluster's
// entities rarely use the same words; the vectors find them. Same-family
// events count: several clusters can be one story. The event already
// holding s is left out, so call Holding first. Most similar first, then
// most shared words, then the most recently seen; at most maxCandidates.
//
// work match skips untitled clusters: with no entities they could only
// open an event the titled cluster could never move out of.
func (w *Window) Candidates(s event.Sighting) []Candidate {
	held := w.Holding(s)
	near := func(e *event.Event) bool { return e != held && gap(s, e) <= w.cfg.Event.OpenWindow }
	byID := make(map[string]*Candidate)
	for _, word := range Words(s) {
		for _, e := range w.Sharing(word) {
			if !near(e) {
				continue
			}
			c := byID[e.ID]
			if c == nil {
				c = &Candidate{Event: e, Cosine: bestCosine(s.Vector, e)}
				byID[e.ID] = c
			}
			c.Shared = append(c.Shared, word)
		}
	}
	if len(s.Vector) > 0 {
		for id, e := range w.events {
			if byID[id] != nil || !near(e) {
				continue
			}
			if cos := bestCosine(s.Vector, e); cos >= w.cfg.MinCosine {
				byID[id] = &Candidate{Event: e, Cosine: cos}
			}
		}
	}
	out := make([]Candidate, 0, len(byID))
	for _, c := range byID {
		out = append(out, *c)
	}
	slices.SortFunc(out, func(a, b Candidate) int {
		switch {
		case a.Cosine != b.Cosine:
			if a.Cosine > b.Cosine {
				return -1
			}
			return 1
		case len(a.Shared) != len(b.Shared):
			return len(b.Shared) - len(a.Shared)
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

// bestCosine returns the highest cosine similarity of v with the vectors of
// e's sightings, 0 if v or all of them are missing. Vectors are unit
// length, so it is the dot product.
func bestCosine(v []float32, e *event.Event) float64 {
	best := 0.0
	if len(v) == 0 {
		return best
	}
	for _, s := range e.Sightings {
		if len(s.Vector) == len(v) {
			best = max(best, float64(embed.Dot(v, s.Vector)))
		}
	}
	return best
}

// gap returns the time between s's span and e's, zero if they overlap.
func gap(s event.Sighting, e *event.Event) time.Duration {
	return max(s.FirstSeen.Sub(e.LastSeen()), e.FirstSeen.Sub(s.LastSeen), 0)
}
