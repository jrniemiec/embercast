package match

import (
	"time"

	"github.com/jrniemiec/embercast/event"
)

// Reasons for a Decision, for the log.
const (
	ReasonHeld       = "held"        // the event already holds this cluster or page
	ReasonCosine     = "cosine"      // a candidate at least JoinCosine similar
	ReasonCosineWord = "cosine+word" // a candidate at least MinCosine similar that shares a word
	ReasonNoCand     = "no_candidate"
	ReasonTooWeak    = "too_weak" // candidates, none passing the rule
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
// most similar first, that is at least JoinCosine similar, or at least
// MinCosine similar and sharing a word; with none, it opens a new event.
// A simple rule on purpose: on the 2026-11-17 measurement the cosine did
// almost all the work, so a weighted score waits for evidence it is needed.
func (w *Window) Decide(s event.Sighting) Decision {
	if e := w.Holding(s); e != nil {
		return Decision{Join: e, Reason: ReasonHeld}
	}
	d := Decision{Candidates: w.Candidates(s), Reason: ReasonNoCand}
	if len(d.Candidates) > 0 {
		d.Reason = ReasonTooWeak
	}
	for i := range d.Candidates {
		c := &d.Candidates[i]
		switch {
		case c.Cosine >= w.cfg.JoinCosine:
			d.Join, d.Chosen, d.Reason = c.Event, c, ReasonCosine
		case c.Cosine >= w.cfg.MinCosine && len(c.Shared) > 0:
			d.Join, d.Chosen, d.Reason = c.Event, c, ReasonCosineWord
		default:
			continue
		}
		break
	}
	return d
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
