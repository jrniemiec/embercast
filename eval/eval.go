// Package eval compares two chains' rising clusters
// (local/embercast-embed-switch.md, Evaluation): how many of the clusters
// each marks rising later grow big (hit rate), how early (lead time), and
// which rising clusters only one chain found.
package eval

import (
	"slices"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

// Cluster is everything one chain said about one cluster ID.
type Cluster struct {
	ID, Title, Kind string
	Rose            time.Time // event time of the first message marking it rising; zero if never
	Crossed         time.Time // event time of the first message with at least hit authors; zero if never
	MaxAuthors      int
	keys            map[string]bool // "post:<uri>" of its samples, "link:<url>" of its shared links
}

// Hit reports whether the cluster grew to the hit size.
func (c *Cluster) Hit() bool { return !c.Crossed.IsZero() }

// Chain collects one clusters topic's messages by cluster ID.
type Chain struct {
	hit  int
	byID map[string]*Cluster
}

// NewChain counts a cluster as a hit once it has hit distinct authors.
func NewChain(hit int) *Chain { return &Chain{hit: hit, byID: map[string]*Cluster{}} }

// Add takes one message. Messages may come in any order and repeat (a
// restarted cluster process publishes its rising clusters again).
func (ch *Chain) Add(m bus.Cluster) {
	c := ch.byID[m.ID]
	if c == nil {
		c = &Cluster{ID: m.ID, keys: map[string]bool{}}
		ch.byID[m.ID] = c
	}
	if m.Title != "" {
		c.Title, c.Kind = m.Title, m.Kind
	}
	if m.Rising && (c.Rose.IsZero() || m.At.Before(c.Rose)) {
		c.Rose = m.At
	}
	if m.Authors >= ch.hit && (c.Crossed.IsZero() || m.At.Before(c.Crossed)) {
		c.Crossed = m.At
	}
	c.MaxAuthors = max(c.MaxAuthors, m.Authors)
	for _, s := range m.Samples {
		c.keys["post:"+s] = true
	}
	for _, l := range m.Links {
		c.keys["link:"+l.URL] = true
	}
}

// Rising returns the clusters that first rose at or after from.
func (ch *Chain) Rising(from time.Time) []*Cluster {
	var out []*Cluster
	for _, c := range ch.byID {
		if !c.Rose.IsZero() && !c.Rose.Before(from) {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b *Cluster) int { return b.MaxAuthors - a.MaxAuthors })
	return out
}

// Stats is one chain's measures over its rising clusters.
type Stats struct {
	Rising    int
	Hits      int           // grew to the hit size
	BigAtRise int           // of the hits, already at the hit size when first marked rising
	Lead      time.Duration // median of crossing minus rising, over the other hits
}

// HitRate is Hits / Rising.
func (s Stats) HitRate() float64 {
	if s.Rising == 0 {
		return 0
	}
	return float64(s.Hits) / float64(s.Rising)
}

// Measure computes Stats over rising.
func Measure(rising []*Cluster) Stats {
	s := Stats{Rising: len(rising)}
	var leads []time.Duration
	for _, c := range rising {
		if !c.Hit() {
			continue
		}
		s.Hits++
		if !c.Crossed.After(c.Rose) {
			s.BigAtRise++
			continue
		}
		leads = append(leads, c.Crossed.Sub(c.Rose))
	}
	s.Lead = median(leads)
	return s
}

// Pair is a rising cluster of chain a and one of chain b sharing a sample
// post or a shared link.
type Pair struct{ A, B *Cluster }

// Match pairs each cluster of a with the first cluster of b (most authors
// first) sharing a key, and returns the pairs and the clusters left
// unpaired on each side. A cluster of b may pair with several of a: one
// chain may split a story the other keeps whole.
func Match(a, b []*Cluster) (pairs []Pair, onlyA, onlyB []*Cluster) {
	byKey := map[string]*Cluster{}
	for i := len(b) - 1; i >= 0; i-- { // the earliest in b wins
		for k := range b[i].keys {
			byKey[k] = b[i]
		}
	}
	pairedB := map[*Cluster]bool{}
	for _, c := range a {
		var p *Cluster
		for k := range c.keys {
			if q := byKey[k]; q != nil && (p == nil || slices.Index(b, q) < slices.Index(b, p)) {
				p = q
			}
		}
		if p == nil {
			onlyA = append(onlyA, c)
			continue
		}
		pairs = append(pairs, Pair{c, p})
		pairedB[p] = true
	}
	for _, c := range b {
		if !pairedB[c] {
			onlyB = append(onlyB, c)
		}
	}
	return pairs, onlyA, onlyB
}

// RiseGap is the median of b's first rise minus a's over pairs: positive
// when b marks a story rising later.
func RiseGap(pairs []Pair) time.Duration {
	d := make([]time.Duration, len(pairs))
	for i, p := range pairs {
		d[i] = p.B.Rose.Sub(p.A.Rose)
	}
	return median(d)
}

func median(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := slices.Clone(d)
	slices.Sort(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}
