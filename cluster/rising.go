package cluster

import (
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
)

// Tracker runs burst over the clusters of a Set: each post counts one for
// its cluster, and each closed bucket scores every cluster against its own
// baseline. A cluster is rising while burst says it is bursting and it has
// at least MinAuthors distinct authors in the window, so one account
// posting a lot (a bot, a shop) never rises. It is not safe for concurrent
// use.
type Tracker struct {
	set     *Set
	counter *burst.Counter
}

// NewTracker returns an empty Tracker; both configs must be valid.
func NewTracker(cfg Config, bcfg burst.Config) *Tracker {
	return &Tracker{set: NewSet(cfg), counter: burst.NewCounter(bcfg)}
}

// Add assigns v as Set.Assign does and counts it for its cluster. A post
// for a bucket burst has already closed joins its cluster but is not
// counted for burst.
func (t *Tracker) Add(v bus.Vector, now time.Time) (c *Cluster, isNew bool, err error) {
	c, isNew, err = t.set.Assign(v, now)
	if c != nil {
		t.counter.Add(c.ID, postTime(v, now), 1)
	}
	return c, isNew, err
}

// Update is one cluster's burst state after one bucket closed.
type Update struct {
	Cluster *Cluster
	burst.Result
}

// Tick closes every bucket that ends at or before now, sets each cluster's
// Score and Rising, and returns the updates of rising clusters: start,
// continue and end of rising (not of burst), oldest first within a cluster. Then it evicts clusters
// as Set.Evict does, forgets their burst counters and returns them too.
func (t *Tracker) Tick(now time.Time) (ups []Update, evicted []*Cluster) {
	for _, r := range t.counter.Advance(now) {
		c := t.set.Get(r.Key)
		if c == nil {
			continue
		}
		c.Score = r.Score
		switch r.Change {
		case burst.Start:
			c.bursting = true
		case burst.End:
			c.bursting = false
		}
		was := c.Rising
		c.Rising = c.bursting && c.Authors() >= t.set.cfg.MinAuthors
		switch {
		case c.Rising && !was:
			r.Change = burst.Start
			if c.feed {
				c.Label = Label{} // titled again: it announces something else now
			}
		case c.Rising:
			r.Change = burst.Continue
		case was:
			r.Change = burst.End
		default:
			continue
		}
		ups = append(ups, Update{Cluster: c, Result: r})
	}
	evicted = t.set.Evict(now)
	for _, c := range evicted {
		t.counter.Delete(c.ID)
	}
	return ups, evicted
}

// Set returns the clusters being tracked. The caller must not assign to it
// directly, or burst will not count those posts.
func (t *Tracker) Set() *Set { return t.set }
