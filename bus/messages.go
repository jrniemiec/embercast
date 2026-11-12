// Package bus is embercast's Kafka layer: the message types that travel
// between processes, the topic names they travel on, and the producer and
// consumer wrapping franz-go. No other package talks to Kafka directly, so
// the wire format is defined in exactly one place.
//
// Every message carries two fields in common:
//
//	V   the schema version, so a consumer can tell old messages from new
//	At  the EVENT time: when it happened at the source, never when it
//	    arrived. Windows, matching and lateness all use At (SPEC section 7).
//
// Changing a schema: add fields only; never rename a field or change its
// meaning. A breaking change bumps V, and consumers handle both versions
// until messages at the old version have passed out of retention.
package bus

import "time"

// Current schema versions. Bump one only for a breaking change, and only
// together with consumer code that handles both versions.
const (
	PostV       = 1
	EditV       = 1
	ClusterV    = 1
	SpikeV      = 1
	GdeltEventV = 1
)

// Post is one Bluesky post that passed the reader's filter: a post (not a
// repost), in English, long enough to carry meaning. Topic bsky.posts.
type Post struct {
	V       int       `json:"v"`
	At      time.Time `json:"at"`       // post creation time, from the record
	URI     string    `json:"uri"`      // at://… unique ID
	Author  string    `json:"author"`   // DID, not the handle: handles change
	Text    string    `json:"text"`     //
	Lang    []string  `json:"lang"`     // as declared by the client
	ReplyTo string    `json:"reply_to"` // empty if not a reply
}

// Key returns the partition key: the author's DID, so one author's posts stay
// in order and on one partition.
func (p Post) Key() string { return p.Author }

// Edit is one Wikipedia edit or page creation. The reader keeps English
// Wikipedia only and drops what is not an edit (category bookkeeping, admin
// log entries); wikiwatch does the rest of the filtering (articles, people
// rather than bots), because that filter is part of the detection logic.
// Topic wiki.edits.
type Edit struct {
	V         int       `json:"v"`
	At        time.Time `json:"at"`        // the revision's timestamp
	ID        int64     `json:"id"`        // recentchanges id, unique within one wiki
	Wiki      string    `json:"wiki"`      // "enwiki"
	Title     string    `json:"title"`     // page title, also the partition key
	Namespace int       `json:"namespace"` // 0 is an article; 2 a user page, 10 a template, …
	New       bool      `json:"new"`       // the edit created the page
	User      string    `json:"user"`      //
	Bot       bool      `json:"bot"`       // as flagged by the wiki
	Comment   string    `json:"comment"`   // edit summary
	SizeOld   int       `json:"size_old"`  // 0 for a new page
	SizeNew   int       `json:"size_new"`
	RevOld    int64     `json:"rev_old"` // 0 for a new page
	RevNew    int64     `json:"rev_new"`
}

// Key returns the partition key: the page title, so one page's edits stay in
// order and land on one partition — which is what per-page counting needs.
func (e Edit) Key() string { return e.Title }

// Bytes returns the size change, negative for a removal. A large negative
// change is one of the signals that an edit may be vandalism.
func (e Edit) Bytes() int { return e.SizeNew - e.SizeOld }

// Cluster is a group of similar posts, as it stood at At. Published on every
// meaningful change, so match and archive see the cluster grow.
// Topic bsky.clusters.
type Cluster struct {
	V        int       `json:"v"`
	At       time.Time `json:"at"`       // event time of the newest post in the window
	ID       string    `json:"id"`       //
	Title    string    `json:"title"`    // from classify; empty until titled
	Category string    `json:"category"` // politics, tech, …
	Keywords []string  `json:"keywords"` // for the match pre-filter
	Entities []string  `json:"entities"` // for the match score
	Centroid []float32 `json:"centroid"` // mean of the member vectors, normalized
	Posts    int       `json:"posts"`    // in the window
	Authors  int       `json:"authors"`  // distinct, in the window: one bot is one voice
	Burst    float64   `json:"burst"`    // burst score: how far above this cluster's baseline
	Rising   bool      `json:"rising"`   // Burst crossed the threshold
	Samples  []string  `json:"samples"`  // post URIs, the best examples
}

// Key returns the partition key: the cluster ID.
func (c Cluster) Key() string { return c.ID }

// Spike is a Wikipedia page whose edit rate jumped. A page is a ready-made
// cluster, so there is no assignment step. Topic wiki.spikes.
type Spike struct {
	V       int       `json:"v"`
	At      time.Time `json:"at"`       // event time of the newest edit in the window
	Title   string    `json:"title"`    // page title: the identifier and the headline
	Summary string    `json:"summary"`  // first lines of the page
	Edits   int       `json:"edits"`    // in the window
	Editors int       `json:"editors"`  // distinct, in the window
	NewPage bool      `json:"new_page"` // a brand-new page is a strong signal
	Burst   float64   `json:"burst"`    // burst score
	Label   string    `json:"label"`    // vandalism | news | routine, from sampled edits
}

// Key returns the partition key: the page title.
func (s Spike) Key() string { return s.Title }

// Edit labels, for Spike.Label and the classify edit job.
const (
	LabelVandalism = "vandalism"
	LabelNews      = "news"
	LabelRoutine   = "routine"
)

// GdeltEvent is one event from a GDELT 15-minute batch. Named with the GDELT
// prefix on purpose: unqualified "event" always means embercast's own joined
// story (SPEC section 0). Topic gdelt.events.
type GdeltEvent struct {
	V        int       `json:"v"`
	At       time.Time `json:"at"`       // when GDELT says it happened, often before the batch
	ID       string    `json:"id"`       // GLOBALEVENTID
	Actors   []string  `json:"actors"`   //
	Place    string    `json:"place"`    //
	Country  string    `json:"country"`  // FIPS code
	Themes   []string  `json:"themes"`   //
	Mentions int       `json:"mentions"` // how many articles mentioned it
	Sources  int       `json:"sources"`  // how many distinct outlets
	Tone     float64   `json:"tone"`     // GDELT's average tone, negative is bad news
	URLs     []string  `json:"urls"`     //
}

// Key returns the partition key: the GDELT event ID.
func (g GdeltEvent) Key() string { return g.ID }

// Message is what every type on a topic has in common: a key for
// partitioning. Kept small on purpose — bus.Publish takes a Message, so a
// new message type cannot be published without deciding its key.
type Message interface {
	Key() string
}
