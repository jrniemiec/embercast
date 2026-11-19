package event

import (
	"slices"
	"time"
)

// ChangeMerged is the change of an event folded into another by Merge: it
// is closed, and MergedInto names the event that holds its sightings now.
const ChangeMerged Change = "merged"

// Merge folds o into e: o's sightings move to e (a cluster or page both
// hold keeps the earlier first seen), e takes the furthest state of the
// two, and o is closed with MergedInto set to e's ID. e's expiry clock
// restarts at the later of the two starts, so an unconfirmed event lives as
// long as the younger part of it would have: see WindowFrom. It returns
// what changed for e; o's change is ChangeMerged.
func (e *Event) Merge(o *Event, now time.Time) Change {
	from := e.State
	for _, s := range o.Sightings {
		i := slices.IndexFunc(e.Sightings, func(x Sighting) bool { return x.Source == s.Source && x.Ref == s.Ref })
		switch {
		case i < 0:
			e.Sightings = append(e.Sightings, s)
		case s.FirstSeen.Before(e.Sightings[i].FirstSeen):
			e.Sightings[i].FirstSeen = s.FirstSeen
		}
	}
	e.WindowFrom = maxTime(e.windowStart(), o.windowStart())
	e.State = furthest(e.State, o.State)
	e.derive()
	e.UpdatedAt = now
	if len(e.Families()) >= 2 {
		e.ConfirmedAt = e.secondFamilyAt()
	}

	o.State, o.Expired, o.MergedInto, o.ClosedAt, o.UpdatedAt = Closed, false, e.ID, now, now

	switch {
	case e.State == Unconfirmed && len(e.Families()) >= 2:
		e.State = Confirmed
	case e.State == Fading && e.Active():
		e.State = Confirmed
	}
	switch {
	case from == Unconfirmed && e.State == Confirmed:
		return ChangeConfirmed
	case from == Fading && e.State == Confirmed:
		return ChangeRefreshed
	}
	return ChangeUpdated
}

// windowStart returns when e's OpenWindow started: its first seen, or the
// later start a merge gave it.
func (e *Event) windowStart() time.Time { return maxTime(e.FirstSeen, e.WindowFrom) }

// furthest returns the later of two open states: unconfirmed, then fading,
// then confirmed.
func furthest(a, b string) string {
	order := map[string]int{Unconfirmed: 0, Fading: 1, Confirmed: 2}
	if order[b] > order[a] {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
