// Package event is embercast's data model: an Event is one story, made of
// sightings, each one source's observation of it (a rising Bluesky cluster,
// a spiking Wikipedia page). This package defines what "confirmed" means:
// sightings from two different source families. match decides which
// sightings belong to one event; web and eval read events. Pure Go: no
// Kafka, no I/O, no clock of its own.
package event

import (
	"slices"
	"time"
)

// Sources, and the families they belong to. Confirmation needs two
// families, so two Bluesky clusters about one story never confirm it.
const (
	SourceBsky  = "bsky"
	SourceWiki  = "wiki"
	SourceGdelt = "gdelt"

	FamilySocial       = "social"
	FamilyEncyclopedia = "encyclopedia"
	FamilyNews         = "news"
)

// FamilyOf returns source's family, or source itself for an unknown one.
func FamilyOf(source string) string {
	switch source {
	case SourceBsky:
		return FamilySocial
	case SourceWiki:
		return FamilyEncyclopedia
	case SourceGdelt:
		return FamilyNews
	}
	return source
}

// Sighting is one source's observation of a story, as it stands.
type Sighting struct {
	Source    string    `json:"source"`          // bsky | wiki | gdelt
	Family    string    `json:"family"`          // social | encyclopedia | news
	Ref       string    `json:"ref"`             // the source's ID: a cluster ID, a page title
	Title     string    `json:"title"`           // the cluster's LLM title, the page title
	Kind      string    `json:"kind"`            // the cluster's kind (news, meme, ...); empty for a page
	Category  string    `json:"category"`        //
	Focus     string    `json:"focus,omitempty"` // the focus area whose cluster it is ("tech"); empty for the general cluster and pages
	Entities  []string  `json:"entities"`        //
	FirstSeen time.Time `json:"first_seen"`      // event time it started rising or spiking
	LastSeen  time.Time `json:"last_seen"`       // event time of its newest message
	Size      int       `json:"size"`            // posts or edits in its window
	Voices    int       `json:"voices"`          // distinct authors or editors in its window
	Burst     float64   `json:"burst"`           // burst score
	Active    bool      `json:"active"`          // still rising or spiking, and seen within FadeAfter
	Adult     bool      `json:"adult,omitempty"` // the cluster is flagged adult (bus.Cluster.Adult); false for a page
	Vector    []float32 `json:"-"`               // unit length: a cluster's centroid, a page's text embedding; match only, not published

	// What a person reads and clicks on the web page.
	Description string `json:"description"` // a cluster's: one or two sentences from classify. A page's: its first lines
	URL         string `json:"url"`         // a page's Wikipedia URL; empty for a cluster
	Posts       []Post `json:"posts"`       // a cluster's example posts, one per author
	Links       []Link `json:"links"`       // a cluster's most shared link cards
	Edits       []Edit `json:"edits"`       // a page's newest edits, newest first
}

// Post is one example post of a cluster.
type Post struct {
	Text string `json:"text"`
	URL  string `json:"url"`  // the post on bsky.app
	Card *Link  `json:"card"` // its link card, or nil
}

// Link is a linked page: a post's link card, or one of a cluster's most
// shared ones with the number of distinct authors who shared it.
type Link struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Shares      int    `json:"shares,omitempty"`
}

// Edit is one recent edit of a page.
type Edit struct {
	At      time.Time `json:"at"`
	User    string    `json:"user"`
	Comment string    `json:"comment"`
	Bytes   int       `json:"bytes"` // size change, negative for a removal
}

// Event states. An event opens unconfirmed, not "rising": a cluster's rising
// ends within the hour, while an event waits OpenWindow for a second family.
const (
	Unconfirmed = "unconfirmed"
	Confirmed   = "confirmed"
	Fading      = "fading" // confirmed, and no sighting active for FadeAfter
	Closed      = "closed" // expired unconfirmed, or quiet for CloseAfter while fading
)

// Event is one story. Published to the events topic on every change, keyed
// by ID, so the compacted topic holds each event's latest state.
type Event struct {
	V           int        `json:"v"`
	ID          string     `json:"id"`
	State       string     `json:"state"`
	Expired     bool       `json:"expired"`         // closed without ever being confirmed
	Title       string     `json:"title"`           // the LLM's headline once summarized, else the best sighting's; see derive
	Summary     string     `json:"summary"`         // what happened: the LLM's summary once summarized, else the best sighting's description
	Category    string     `json:"category"`        //
	Kind        string     `json:"kind"`            // of the best social sighting; web filters on it
	Focus       string     `json:"focus,omitempty"` // of the earliest sighting that has one; web filters on it
	Adult       bool       `json:"adult,omitempty"` // of the best social sighting, as Kind: one adult cluster merged into a story does not hide it; web hides adult events
	Entities    []string   `json:"entities"`        // every sighting's, first seen first
	FirstSeen   time.Time  `json:"first_seen"`
	FirstSource string     `json:"first_source"` // the source of the earliest sighting
	ConfirmedAt time.Time  `json:"confirmed_at"` // when the second family first saw it; zero until confirmed
	Sightings   []Sighting `json:"sightings"`
	Rank        float64    `json:"rank"`
	UpdatedAt   time.Time  `json:"updated_at"`  // the time of the last change
	ClosedAt    time.Time  `json:"closed_at"`   // zero until closed
	WindowFrom  time.Time  `json:"window_from"` // where OpenWindow counts from, if later than FirstSeen: the younger event's start, after a merge
	MergedInto  string     `json:"merged_into"` // closed by a merge: the event that holds its sightings now
	Stale       bool       `json:"stale"`       // closed by work match at start: the restart no longer holds it (the story may go on under another ID)

	SummarizedAt time.Time `json:"summarized_at"` // when the LLM last wrote title and summary from all sightings; zero: never
	Mixed        bool      `json:"mixed"`         // the LLM found the sightings are about more than one story
	SummaryModel string    `json:"summary_model"` // the model that wrote title and summary: "ollama:qwen3:8b"; empty: never summarized
}

// V is the current schema version of Event.
const V = 1

// Key returns the partition key: the event ID.
func (e Event) Key() string { return e.ID }

// Families returns the families that have seen e, in first-seen order.
func (e *Event) Families() []string {
	var out []string
	for _, s := range e.byFirstSeen() {
		if !slices.Contains(out, s.Family) {
			out = append(out, s.Family)
		}
	}
	return out
}

// Active reports whether any sighting is still rising or spiking.
func (e *Event) Active() bool {
	for _, s := range e.Sightings {
		if s.Active {
			return true
		}
	}
	return false
}

// LastSeen returns the newest event time across the sightings.
func (e *Event) LastSeen() time.Time {
	var t time.Time
	for _, s := range e.Sightings {
		if s.LastSeen.After(t) {
			t = s.LastSeen
		}
	}
	return t
}

func (e *Event) byFirstSeen() []Sighting {
	ss := slices.Clone(e.Sightings)
	slices.SortStableFunc(ss, func(a, b Sighting) int { return a.FirstSeen.Compare(b.FirstSeen) })
	return ss
}
