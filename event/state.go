package event

import (
	"errors"
	"slices"
	"time"
)

// Defaults. OpenWindow is 12 h, not SPEC's 4 h: on 2026-11-16 Wikipedia
// spiked hours before Bluesky on the Bond casting and ~15 h after it on the
// Crimean Bridge (local/embercast-cross-source.md).
const (
	DefaultOpenWindow = 12 * time.Hour
	DefaultFadeAfter  = 30 * time.Minute
	DefaultCloseAfter = 6 * time.Hour
	maxEntities       = 12
)

// Config sets the state machine's timeouts.
type Config struct {
	OpenWindow time.Duration // an unconfirmed event expires this long after it was first seen
	FadeAfter  time.Duration // a sighting not seen for this long is no longer active; a confirmed event with no active sighting for this long fades
	CloseAfter time.Duration // a fading event quiet for this long closes
}

// DefaultConfig returns the defaults above.
func DefaultConfig() Config {
	return Config{OpenWindow: DefaultOpenWindow, FadeAfter: DefaultFadeAfter, CloseAfter: DefaultCloseAfter}
}

// Validate reports the first setting that would make events misbehave.
func (c Config) Validate() error {
	switch {
	case c.OpenWindow <= 0:
		return errors.New("open_window must be positive")
	case c.FadeAfter <= 0:
		return errors.New("fade_after must be positive")
	case c.CloseAfter <= 0:
		return errors.New("close_after must be positive")
	}
	return nil
}

// Change is what one Add or Advance did to an event, for logging and
// deciding whether to publish.
type Change string

const (
	ChangeNone      Change = ""
	ChangeOpened    Change = "opened"
	ChangeUpdated   Change = "updated"   // a sighting added or changed, state unchanged
	ChangeConfirmed Change = "confirmed" // a second family arrived
	ChangeRefreshed Change = "refreshed" // fading, and a sighting is active again: confirmed again
	ChangeFaded     Change = "faded"
	ChangeExpired   Change = "expired" // closed unconfirmed
	ChangeClosed    Change = "closed"  // closed after fading
)

// ErrClosed is returned by Add on a closed event: a new sighting of an old
// story opens a new event.
var ErrClosed = errors.New("event: closed")

// Open returns a new unconfirmed event with s as its first sighting.
func Open(s Sighting, now time.Time) *Event {
	if s.Family == "" {
		s.Family = FamilyOf(s.Source)
	}
	e := &Event{V: V, ID: NewID(s), State: Unconfirmed, Sightings: []Sighting{s}, UpdatedAt: now}
	e.derive()
	return e
}

// Add puts s into e, replacing the sighting with the same source and ref:
// a cluster or page is one sighting however often it is published. A
// second family confirms e; an active sighting brings a fading event back
// to confirmed.
func (e *Event) Add(s Sighting, now time.Time) (Change, error) {
	if e.State == Closed {
		return ChangeNone, ErrClosed
	}
	if s.Family == "" {
		s.Family = FamilyOf(s.Source)
	}
	i := slices.IndexFunc(e.Sightings, func(o Sighting) bool { return o.Source == s.Source && o.Ref == s.Ref })
	if i >= 0 {
		if s.FirstSeen.IsZero() || e.Sightings[i].FirstSeen.Before(s.FirstSeen) {
			s.FirstSeen = e.Sightings[i].FirstSeen // first seen never moves later
		}
		e.Sightings[i] = s
	} else {
		e.Sightings = append(e.Sightings, s)
	}
	e.derive()
	e.UpdatedAt = now

	switch {
	case e.State == Unconfirmed && len(e.Families()) >= 2:
		e.State = Confirmed
		e.ConfirmedAt = e.secondFamilyAt()
		return ChangeConfirmed, nil
	case e.State == Fading && s.Active:
		e.State = Confirmed
		return ChangeRefreshed, nil
	}
	return ChangeUpdated, nil
}

// Advance applies the timeouts at now: a sighting not seen for FadeAfter is
// no longer active (its end message may never come: a cluster process that
// restarts does not publish the ends it missed); an unconfirmed event expires
// OpenWindow after it was first seen (after WindowFrom, if a merge set a
// later start), a confirmed one with no active sighting fades after FadeAfter,
// a fading one closes after CloseAfter. If only sightings changed, it returns
// ChangeUpdated. Times are event times, so a replay
// gives the same states.
func (e *Event) Advance(now time.Time, cfg Config) Change {
	ch := ChangeNone
	for i := range e.Sightings {
		if s := &e.Sightings[i]; s.Active && now.Sub(s.LastSeen) >= cfg.FadeAfter {
			s.Active, e.UpdatedAt, ch = false, now, ChangeUpdated
		}
	}
	quiet := now.Sub(e.LastSeen())
	switch {
	case e.State == Unconfirmed && now.Sub(e.windowStart()) >= cfg.OpenWindow:
		e.State, e.Expired, e.ClosedAt, e.UpdatedAt = Closed, true, now, now
		return ChangeExpired
	case e.State == Confirmed && !e.Active() && quiet >= cfg.FadeAfter:
		e.State, e.UpdatedAt = Fading, now
		return ChangeFaded
	case e.State == Fading && quiet >= cfg.CloseAfter:
		e.State, e.ClosedAt, e.UpdatedAt = Closed, now, now
		return ChangeClosed
	}
	return ch
}

// derive sets the fields that follow from the sightings: first seen and its
// source, the title, summary, kind and category of the best sighting, and
// the entities of all of them. Once summarized, title and summary are the
// LLM's until the next SetSummary.
func (e *Event) derive() {
	ss := e.byFirstSeen()
	e.FirstSeen, e.FirstSource = ss[0].FirstSeen, ss[0].Source
	if b := best(e.Sightings); b.Title != "" {
		e.Category = b.Category
		if e.SummarizedAt.IsZero() {
			e.Title, e.Summary = b.Title, b.Description
		}
	}
	e.Adult = false
	if b := bestSocial(e.Sightings); b != nil {
		e.Kind, e.Adult = b.Kind, b.Adult
	}
	e.Focus = ""
	for _, s := range ss {
		if s.Focus != "" {
			e.Focus = s.Focus
			break
		}
	}
	e.Entities = nil
	for _, s := range ss {
		for _, x := range s.Entities {
			if len(e.Entities) < maxEntities && !slices.Contains(e.Entities, x) {
				e.Entities = append(e.Entities, x)
			}
		}
	}
}

// secondFamilyAt returns when the second family first saw the event.
func (e *Event) secondFamilyAt() time.Time {
	seen := map[string]bool{}
	for _, s := range e.byFirstSeen() {
		if !seen[s.Family] {
			seen[s.Family] = true
			if len(seen) == 2 {
				return s.FirstSeen
			}
		}
	}
	return time.Time{}
}

// best is the sighting whose title names the event: a titled social
// sighting that is a story (news or live_event) with the most voices, else
// any titled social sighting, else any titled sighting (a page title).
func best(ss []Sighting) Sighting {
	if b := bestSocial(ss); b != nil && b.Title != "" {
		return *b
	}
	for _, s := range ss {
		if s.Title != "" {
			return s
		}
	}
	return Sighting{}
}

func bestSocial(ss []Sighting) *Sighting {
	var b *Sighting
	score := func(s *Sighting) int {
		n := s.Voices
		if s.Kind == "news" || s.Kind == "live_event" {
			n += 1 << 20 // stories first
		}
		if s.Title == "" {
			n -= 1 << 21 // untitled last
		}
		return n
	}
	for i := range ss {
		if s := &ss[i]; s.Family == FamilySocial && (b == nil || score(s) > score(b)) {
			b = s
		}
	}
	return b
}

// SetSummary sets the headline and summary model wrote from all of e's
// sightings at now. They stay until the next SetSummary.
func (e *Event) SetSummary(title, summary, model string, mixed bool, now time.Time) {
	e.Title, e.Summary, e.SummaryModel, e.Mixed, e.SummarizedAt, e.UpdatedAt = title, summary, model, mixed, now, now
}
