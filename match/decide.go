package match

import (
	"time"

	"github.com/jrniemiec/embercast/event"
)

// Reasons for a Decision, for the log.
const (
	ReasonHeld       = "held"        // the event already holds this cluster or page
	ReasonCosine     = "cosine"      // a candidate at least JoinCosine (a cluster) or PageJoinCosine (a page) similar
	ReasonCosineWord = "cosine+word" // a page: a candidate at least MinCosine similar that shares a word
	ReasonNoCand     = "no_candidate"
	ReasonTooWeak    = "too_weak" // candidates, none passing the rule
	ReasonKind       = "kind"     // a cluster of a kind that never joins (see storyKind)
)

// Decision is where a sighting goes and why: Join is the event it joins,
// nil to open a new one. Candidates are kept for the log, so every
// decision can be checked and the rule tuned.
type Decision struct {
	Join       *event.Event
	Reason     string
	Candidates []Candidate
	Chosen     *Candidate // the candidate joined; nil when held or opening
}

// Decide returns where s goes. A sighting of a cluster or page an open
// event already holds stays there. Otherwise it joins the first candidate,
// most similar first, that passes the rule; with none, it opens a new
// event. A cluster joins a candidate at least JoinCosine similar, and only
// when both it and the event are of a story kind: greetings, adult promos
// and weather bots otherwise chain into each other at cosine 0.6-0.9. A
// page joins a candidate at least PageJoinCosine similar, or at least
// MinCosine similar and sharing a word. Clusters get no word rule: on the
// night of 2026-11-17 most of its joins were another story, joined by a
// common name.
func (w *Window) Decide(s event.Sighting) Decision {
	if e := w.Holding(s); e != nil {
		return Decision{Join: e, Reason: ReasonHeld}
	}
	d := Decision{Candidates: w.Candidates(s), Reason: ReasonNoCand}
	page := event.FamilyOf(s.Source) != event.FamilySocial
	switch {
	case len(d.Candidates) == 0:
		return d
	case !page && !storyKind(s.Kind):
		d.Reason = ReasonKind
		return d
	}
	d.Reason = ReasonTooWeak
	for i := range d.Candidates {
		c := &d.Candidates[i]
		switch {
		case !page && c.Event.Kind != "" && !storyKind(c.Event.Kind):
			continue
		case !page && c.Cosine >= w.cfg.JoinCosine, page && c.Cosine >= w.cfg.PageJoinCosine:
			d.Join, d.Chosen, d.Reason = c.Event, c, ReasonCosine
		case page && c.Cosine >= w.cfg.MinCosine && len(c.Shared) > 0:
			d.Join, d.Chosen, d.Reason = c.Event, c, ReasonCosineWord
		default:
			continue
		}
		break
	}
	return d
}

// storyKind reports whether a cluster of this kind may join an event, and
// an event of this kind be joined by a cluster: a story, not a meme, game,
// promo, spam, bot or other. An event of no kind holds only pages.
func storyKind(kind string) bool {
	switch kind {
	case "news", "live_event", "broadcast", "discussion":
		return true
	}
	return false
}

// Place decides where s goes and puts it there: into the event joined, or
// into a new event. It returns the event, what changed and the decision.
func (w *Window) Place(s event.Sighting, now time.Time) (*event.Event, event.Change, Decision, error) {
	d := w.Decide(s)
	if d.Join == nil {
		e, ch, err := w.Open(s, now)
		return e, ch, d, err
	}
	ch, err := w.Add(d.Join, s, now)
	return d.Join, ch, d, err
}
