// Package cluster groups post vectors into clusters as they arrive: each post
// joins the cluster whose centroid is most similar, if the cosine similarity
// is at least the threshold, or starts a new cluster (online leader
// clustering). Posts and distinct authors are counted over a rolling window
// of time buckets, so clusters that go quiet can be evicted.
package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/embed"
)

// Cluster is a group of similar posts.
type Cluster struct {
	ID      string      // from the first post's URI, so a replay gives the same IDs; "<focus>-" in front for a focus area
	Focus   string      // Config.Focus
	Born    time.Time   // event time of the first post
	Last    time.Time   // event time of the newest post
	Total   int         // posts ever joined, outside the window too
	Samples []Sample    // the first posts from distinct authors, up to Config.Samples
	Rising  bool        // bursting, with at least Config.MinAuthors authors; set by Tracker
	Score   burst.Score // from the last closed bucket; set by Tracker
	Label   Label       // from classify; empty until titled

	adultShare float64   // Config.AdultShare
	bursting   bool      // between burst's Start and End
	feed       bool      // a feed's cluster (Config.Feeds): samples are the newest posts
	sum        []float32 // sum of the member vectors
	centroid   []float32 // sum, normalized
	win        Window
}

// Label is what classify says a cluster is about.
type Label struct {
	Title       string
	Description string
	Category    string
	Kind        string
	Keywords    []string
	Entities    []string
	Model       string // the LLM that wrote it: "ollama:qwen3:8b"
	Sexual      bool   // the LLM says the posts are mainly sexual content
}

// Sample is one example post.
type Sample struct {
	URI    string
	Author string
	Text   string
	Card   *bus.Card // its link card, or nil
}

// maxLinks is how many shared link cards a cluster publishes.
const maxLinks = 3

func newCluster(v bus.Vector, at time.Time, m mark, cfg Config) *Cluster {
	h := sha256.Sum256([]byte(v.URI))
	id := "c" + hex.EncodeToString(h[:6])
	if cfg.Focus != "" {
		id = cfg.Focus + "-" + id // the general cluster may start one from the same post
	}
	c := &Cluster{
		ID:       id,
		Focus:    cfg.Focus,
		Born:     at,
		sum:      make([]float32, len(v.Vector)),
		centroid: make([]float32, len(v.Vector)),
		win:      NewWindow(cfg.Bucket),

		adultShare: cfg.AdultShare,
	}
	c.add(v, at, m, cfg)
	return c
}

// add puts v into the cluster and moves the centroid towards it. The
// centroid is the mean of every post ever joined, not only those in the
// window, so it moves less as the cluster grows.
func (c *Cluster) add(v bus.Vector, at time.Time, m mark, cfg Config) {
	for i, x := range v.Vector {
		c.sum[i] += x
	}
	copy(c.centroid, c.sum)
	embed.Normalize(c.centroid)
	c.Total++
	if at.After(c.Last) {
		c.Last = at
	}
	c.win.addMarked(at, v.Author, v.Card, m)
	s := Sample{URI: v.URI, Author: v.Author, Text: v.Text, Card: v.Card}
	switch {
	case c.feed && cfg.Samples > 0:
		// A feed's cluster lives on: keep its newest posts, newest first,
		// so the title says what it announces now.
		c.Samples = append([]Sample{s}, c.Samples...)
		c.Samples = c.Samples[:min(len(c.Samples), cfg.Samples)]
	case len(c.Samples) < cfg.Samples && !c.hasSample(v.Author):
		c.Samples = append(c.Samples, s)
	}
}

func (c *Cluster) hasSample(author string) bool {
	for _, s := range c.Samples {
		if s.Author == author {
			return true
		}
	}
	return false
}

// Centroid returns the unit-length mean of the member vectors. The caller
// must not change it.
func (c *Cluster) Centroid() []float32 { return c.centroid }

// Posts returns the posts in the window.
func (c *Cluster) Posts() int { return c.win.Posts() }

// Authors returns the distinct authors in the window.
func (c *Cluster) Authors() int { return c.win.Authors() }

// Adult reports whether the cluster is adult and which signals say so, in
// the order labels, tags, authors, llm. The first three count only together:
// when at least Config.AdultShare of the window's posts are marked, each
// kind of mark present is named. llm is the title call's sexual flag, taken
// only when the same call did not call the cluster a story (news,
// live_event): qwen3 said sexual for a news cluster about sex-crime charges
// (2026-12-09), while adult spam comes back as spam, promo or other.
func (c *Cluster) Adult() (bool, []string) {
	var by []string
	labels, tags, authors := c.win.Marked()
	if n := c.Posts(); n > 0 && float64(labels+tags+authors) >= c.adultShare*float64(n) {
		for _, k := range []struct {
			name string
			n    int
		}{{"labels", labels}, {"tags", tags}, {"authors", authors}} {
			if k.n > 0 {
				by = append(by, k.name)
			}
		}
	}
	if c.Label.Sexual && c.Label.Kind != "news" && c.Label.Kind != "live_event" {
		by = append(by, "llm")
	}
	return len(by) > 0, by
}

// Links returns the link cards shared by the most authors in the window,
// at most maxLinks.
func (c *Cluster) Links() []bus.SharedLink { return c.win.Links(maxLinks) }
