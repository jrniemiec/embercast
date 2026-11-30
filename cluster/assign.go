package cluster

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/embed"
)

// Defaults. The threshold is from local/embercast-threshold.md: pairs of
// posts at 0.70 to 0.80 are mostly the same story. A post compared with a
// centroid scores higher than with any one member, so 0.70 against
// centroids is looser than 0.70 between pairs; recheck on live data.
const (
	DefaultThreshold    = 0.70
	DefaultWindow       = time.Hour
	DefaultBucket       = 5 * time.Minute
	DefaultSingletonTTL = 30 * time.Minute
	DefaultSamples      = 5
	DefaultMinAuthors   = 5

	// DefaultReplay is how much of bsky.vectors work cluster reads again at
	// every start: one burst half-life, so a steady cluster's baseline is
	// half way to its level and it does not rise falsely.
	DefaultReplay = 6 * time.Hour
)

// Config sets the join threshold, the window and eviction.
type Config struct {
	Threshold    float32           // a post joins the nearest cluster at this cosine similarity or above
	Window       time.Duration     // posts and authors are counted over this much event time
	Bucket       time.Duration     // window bucket width; the window drops one bucket at a time
	SingletonTTL time.Duration     // a cluster nobody joined is evicted after this long
	Samples      int               // example posts kept per cluster
	MinAuthors   int               // a bursting cluster rises only with this many distinct authors in the window
	Focus        string            // the focus area's name ("tech"): put before cluster IDs and on every cluster; empty for the general cluster
	Feeds        map[string]string // author DID -> feed name: every post of a feed's accounts goes to that feed's one cluster
}

// DefaultConfig returns the defaults above.
func DefaultConfig() Config {
	return Config{
		Threshold: DefaultThreshold, Window: DefaultWindow, Bucket: DefaultBucket,
		SingletonTTL: DefaultSingletonTTL, Samples: DefaultSamples, MinAuthors: DefaultMinAuthors,
	}
}

// Validate reports the first setting that would make the set misbehave.
func (c Config) Validate() error {
	switch {
	case c.Threshold <= 0 || c.Threshold > 1:
		return errors.New("threshold must be in (0, 1]")
	case c.Bucket <= 0:
		return errors.New("bucket must be positive")
	case c.Window < c.Bucket:
		return errors.New("window must be at least one bucket")
	case c.SingletonTTL <= 0 || c.SingletonTTL > c.Window:
		return errors.New("singleton_ttl must be positive and at most window")
	case c.Samples < 0:
		return errors.New("samples must not be negative")
	case c.MinAuthors < 1:
		return errors.New("min_authors must be at least 1")
	}
	return nil
}

// Set holds the live clusters. It is not safe for concurrent use.
type Set struct {
	cfg  Config
	live []*Cluster // every post is compared with all of them
	byID map[string]*Cluster
	dims int // vector length, fixed by the first post
}

// NewSet returns an empty Set; cfg must be valid.
func NewSet(cfg Config) *Set { return &Set{cfg: cfg, byID: make(map[string]*Cluster)} }

// Assign puts v into the nearest cluster, or into a new one if none is at
// the threshold. now is the current time: a post dated after it counts as
// posted now, and a post older than the window is dropped, returning a nil
// cluster. It fails if v's vector length differs from the first post's.
func (s *Set) Assign(v bus.Vector, now time.Time) (c *Cluster, isNew bool, err error) {
	if s.dims == 0 {
		s.dims = len(v.Vector)
	}
	if len(v.Vector) != s.dims {
		return nil, false, fmt.Errorf("vector length %d, want %d (model %q)", len(v.Vector), s.dims, v.Model)
	}
	at := postTime(v, now)
	if !at.After(now.Add(-s.cfg.Window)) {
		return nil, false, nil
	}
	if name := s.cfg.Feeds[v.Author]; name != "" {
		return s.assignFeed(name, v, at)
	}
	best, sim := s.nearest(v.Vector)
	if best != nil && sim >= s.cfg.Threshold {
		best.add(v, at, s.cfg)
		return best, false, nil
	}
	c = newCluster(v, at, s.cfg)
	s.live = append(s.live, c)
	s.byID[c.ID] = c
	return c, true, nil
}

// assignFeed puts v into the cluster of feed name, starting it if needed.
// A feed is one or more accounts that post an organisation's announcements
// (the AWS what's-new bots): one cluster for all of it, so each item does
// not rise as a story of its own.
func (s *Set) assignFeed(name string, v bus.Vector, at time.Time) (*Cluster, bool, error) {
	id := "feed-" + name
	if s.cfg.Focus != "" {
		id = s.cfg.Focus + "-" + id
	}
	if c := s.byID[id]; c != nil {
		c.add(v, at, s.cfg)
		return c, false, nil
	}
	c := newCluster(v, at, s.cfg)
	c.ID, c.feed = id, true
	s.live = append(s.live, c)
	s.byID[id] = c
	return c, true, nil
}

// postTime is v's time, or now if v is dated after now.
func postTime(v bus.Vector, now time.Time) time.Time {
	if v.At.After(now) {
		return now
	}
	return v.At
}

// parallelFrom is the number of live clusters from which nearest splits the
// scan across CPU cores; below it, starting goroutines costs more than it saves.
const parallelFrom = 4096

// nearest returns the live cluster whose centroid is most similar to v. With
// many clusters it scans one share per CPU core at once; ties go to the
// earlier cluster either way.
func (s *Set) nearest(v []float32) (*Cluster, float32) {
	n := runtime.GOMAXPROCS(0)
	if len(s.live) < parallelFrom || n == 1 {
		return scan(s.live, v)
	}
	best := make([]*Cluster, n)
	sims := make([]float32, n)
	share := (len(s.live) + n - 1) / n
	var wg sync.WaitGroup
	for i := range n {
		lo, hi := i*share, min((i+1)*share, len(s.live))
		if lo >= hi {
			sims[i] = -2
			continue
		}
		wg.Go(func() { best[i], sims[i] = scan(s.live[lo:hi], v) })
	}
	wg.Wait()
	var b *Cluster
	var sim float32 = -2
	for i := range n {
		if best[i] != nil && sims[i] > sim {
			b, sim = best[i], sims[i]
		}
	}
	return b, sim
}

func scan(cs []*Cluster, v []float32) (*Cluster, float32) {
	var best *Cluster
	var sim float32 = -2
	for _, c := range cs {
		if c.feed {
			continue // only its feed's posts join it
		}
		if d := embed.Dot(v, c.centroid); d > sim {
			best, sim = c, d
		}
	}
	return best, sim
}

// Evict drops posts older than the window as of now, then removes and
// returns the clusters left empty and the singletons older than
// SingletonTTL, so the caller can forget their burst counters.
func (s *Set) Evict(now time.Time) []*Cluster {
	from := now.Add(-s.cfg.Window)
	var out []*Cluster
	kept := s.live[:0]
	for _, c := range s.live {
		c.win.Expire(from)
		if c.Posts() == 0 || (c.Total == 1 && now.Sub(c.Born) >= s.cfg.SingletonTTL) {
			out = append(out, c)
			delete(s.byID, c.ID)
			continue
		}
		kept = append(kept, c)
	}
	clear(s.live[len(kept):])
	s.live = kept
	return out
}

// Get returns the live cluster with id, or nil.
func (s *Set) Get(id string) *Cluster { return s.byID[id] }

// Len returns the number of live clusters.
func (s *Set) Len() int { return len(s.live) }

// Clusters returns the live clusters. The caller must not change the slice.
func (s *Set) Clusters() []*Cluster { return s.live }
