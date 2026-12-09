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

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// Current schema versions. Bump one only for a breaking change, and only
// together with consumer code that handles both versions.
const (
	PostV       = 1
	VectorV     = 1
	EditV       = 1
	ClusterV    = 1
	SpikeV      = 1
	GdeltEventV = 1
	LLMCallV    = 1
)

// Post is one Bluesky post that passed the reader's filter: a post (not a
// repost), in English, long enough to carry meaning. Topic bsky.posts.
type Post struct {
	V       int       `json:"v"`
	At      time.Time `json:"at"`              // post creation time, from the record
	URI     string    `json:"uri"`             // at://… unique ID
	Author  string    `json:"author"`          // DID, not the handle: handles change
	Text    string    `json:"text"`            //
	Lang    []string  `json:"lang"`            // as declared by the client
	ReplyTo string    `json:"reply_to"`        // empty if not a reply
	Card    *Card     `json:"card,omitempty"`  // the link card, if the post has one
	Links   []string  `json:"links,omitempty"` // full URLs linked in the text, in order, without repeats
	// The author's self-labels (porn, sexual, nudity, graphic-media), as
	// the post record carries them; not Bluesky's moderation labels.
	Labels []string `json:"labels,omitempty"`
	// Hashtags, lower-cased, without the #: from the text and the record's
	// extra tags.
	Tags []string `json:"tags,omitempty"`
}

// Card is a post's link card (app.bsky.embed.external): the page it links
// to, with the title and description the page gave. About one English post
// in six has one.
type Card struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Description string `json:"description"`
}

// EmbedText returns the text a post is embedded and matched by: its text
// and its link card's title, which for a bare link is all there is.
func (p Post) EmbedText() string {
	if p.Card == nil || p.Card.Title == "" {
		return p.Text
	}
	return strings.TrimSpace(p.Text + "\n" + p.Card.Title)
}

// Key returns the partition key: the author's DID, so one author's posts stay
// in order and on one partition.
func (p Post) Key() string { return p.Author }

// Vector is one post with its embedding, from work embed. It carries the
// post's text and author, so cluster can count voices and pick example posts
// without looking the post up. Topic bsky.vectors.
type Vector struct {
	V       int       `json:"v"`
	At      time.Time `json:"at"`       // the post's creation time
	URI     string    `json:"uri"`      // the post's at:// ID: deduplicate by it
	Author  string    `json:"author"`   // DID
	Text    string    `json:"text"`     // as posted, not as prepared for the model
	ReplyTo string    `json:"reply_to"` // empty if not a reply
	Card    *Card     `json:"card,omitempty"`
	Links   []string  `json:"links,omitempty"`
	Labels  []string  `json:"labels,omitempty"` // the post's self-labels, for cluster's adult check
	Tags    []string  `json:"tags,omitempty"`   // the post's hashtags, for cluster's adult check
	Model   string    `json:"model"`            // vectors from different models do not compare
	Vector  Floats    `json:"vector"`           // unit length, so a dot product is the cosine
}

// Key returns the partition key: the author's DID, as on bsky.posts.
func (v Vector) Key() string { return v.Author }

// Floats is a vector that travels as base64 of little-endian float32s: about
// 2.7 KB for 512 numbers, against about 5 KB as JSON numbers.
type Floats []float32

func (f Floats) MarshalJSON() ([]byte, error) {
	b := make([]byte, 4*len(f))
	for i, x := range f {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return json.Marshal(base64.StdEncoding.EncodeToString(b))
}

func (f *Floats) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("vector: want a base64 string: %w", err)
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return fmt.Errorf("vector: %w", err)
	}
	if len(b)%4 != 0 {
		return fmt.Errorf("vector: %d bytes is not a whole number of float32s", len(b))
	}
	out := make(Floats, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	*f = out
	return nil
}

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
	V           int          `json:"v"`
	At          time.Time    `json:"at"`              // event time of the newest post in the window
	ID          string       `json:"id"`              //
	Title       string       `json:"title"`           // from classify; empty until titled
	Description string       `json:"description"`     // from classify: one or two sentences; empty until titled
	TitleModel  string       `json:"title_model"`     // the model that wrote title and description: "ollama:qwen3:8b"; empty until titled
	Category    string       `json:"category"`        // politics, tech, …
	Kind        string       `json:"kind"`            // news, live_event, meme, spam, …: only news and live_event are stories
	Focus       string       `json:"focus,omitempty"` // the focus area whose cluster found it ("tech"); empty for the general cluster
	Keywords    []string     `json:"keywords"`        // for the match pre-filter
	Entities    []string     `json:"entities"`        // for the match score
	Centroid    Floats       `json:"centroid"`        // mean of the member vectors, normalized; base64 like Vector
	Posts       int          `json:"posts"`           // in the window
	Authors     int          `json:"authors"`         // distinct, in the window: one bot is one voice
	Burst       float64      `json:"burst"`           // burst score: how far above this cluster's baseline
	Rising      bool         `json:"rising"`          // Burst crossed the threshold
	Samples     []string     `json:"samples"`         // post URIs, the best examples
	Texts       []string     `json:"texts"`           // the samples' text, in the same order: what the cluster is about
	Cards       []*Card      `json:"cards"`           // the samples' link cards, in the same order; null for a sample without one
	Links       []SharedLink `json:"links"`           // the link cards shared by the most distinct authors in the window, at most 3
	// Adult is true when any signal says the cluster is sexual content;
	// AdultBy lists those that did: labels, tags, authors (enough of the
	// window's posts carry them, see cluster.Config.AdultShare), llm (the
	// title call's sexual flag).
	Adult   bool     `json:"adult,omitempty"`
	AdultBy []string `json:"adult_by,omitempty"`
}

// SharedLink is a link card shared in a cluster, with how many distinct
// authors shared it in the window.
type SharedLink struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Shares      int    `json:"shares"`
}

// Key returns the partition key: the cluster ID.
func (c Cluster) Key() string { return c.ID }

// Spike is a Wikipedia page whose edit rate jumped. A page is a ready-made
// cluster, so there is no assignment step. Topic wiki.spikes.
type Spike struct {
	V       int         `json:"v"`
	At      time.Time   `json:"at"`       // event time of the newest edit in the window
	Title   string      `json:"title"`    // page title: the identifier and the headline
	Summary string      `json:"summary"`  // first lines of the page
	Edits   int         `json:"edits"`    // in the window
	Editors int         `json:"editors"`  // distinct, in the window
	NewPage bool        `json:"new_page"` // created while being watched: a brand-new page is a strong signal
	Burst   float64     `json:"burst"`    // burst score
	Spiking bool        `json:"spiking"`  // false on the last message, when the spike ended
	Label   string      `json:"label"`    // vandalism | news | routine, from sampled edits
	Samples []SpikeEdit `json:"samples"`  // the newest edits, newest last
}

// SpikeEdit is one of a spike's sample edits: enough to tell vandalism from
// news, and the revision, so the eval can later check whether it was reverted.
type SpikeEdit struct {
	At      time.Time `json:"at"`
	Rev     int64     `json:"rev"` // the revision the edit made
	User    string    `json:"user"`
	Bytes   int       `json:"bytes"` // size change, negative for a removal
	Comment string    `json:"comment"`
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

// LLMCall is one call to an LLM: the exact input and raw output, so the
// same inputs can be replayed against another model or prompt. Cost is not
// stored: it is tokens times a price, computed at query time. Topic
// llm.calls.
type LLMCall struct {
	V         int       `json:"v"`
	At        time.Time `json:"at"`         // when the call was made
	Job       string    `json:"job"`        // "title"
	Prompt    string    `json:"prompt"`     // prompt version: "title-v2"
	Model     string    `json:"model"`      // "openai:gpt-4o-mini"
	Subject   string    `json:"subject"`    // what the call was about: a cluster ID
	Input     string    `json:"input"`      // the user message; the system prompt is the prompt version
	Output    string    `json:"output"`     // the raw reply, before validation
	TokensIn  int       `json:"tokens_in"`  //
	TokensOut int       `json:"tokens_out"` //
	TookMS    int64     `json:"took_ms"`    //
	Err       string    `json:"err"`        // the call's error, or why the reply failed validation; empty if valid
	Env       string    `json:"env"`        // the calling process's -env: "prod", "shadow"; empty before 2026-11-24
}

// Key returns the partition key: the subject.
func (c LLMCall) Key() string { return c.Subject }

// Message is what every type on a topic has in common: a key for
// partitioning. Kept small on purpose — bus.Publish takes a Message, so a
// new message type cannot be published without deciding its key.
type Message interface {
	Key() string
}
