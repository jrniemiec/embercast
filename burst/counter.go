// Package burst answers "is this suddenly higher than normal?" for many keys
// at once: clusters for cluster, pages for wikiwatch. Items are counted in
// fixed-width time buckets by their own time; each closed bucket updates a
// slowly adapting baseline, gets a burst score against it, and drives a
// start/continue/end detector.
package burst

import (
	"errors"
	"time"
)

// Defaults: 5-minute buckets scored three at a time, so a burst is judged on
// the last 15 minutes against what is normal over the last few hours.
const (
	DefaultBucket     = 5 * time.Minute
	DefaultRecent     = 3
	DefaultHalfLife   = 6 * time.Hour
	DefaultFloor      = 1.0
	DefaultStartRatio = 3.0
	DefaultStartZ     = 3.0
	DefaultMinCount   = 10
	DefaultEndRatio   = 1.5
	DefaultEndAfter   = 3
)

// Config sets the bucket width, the baseline and the detector thresholds.
type Config struct {
	Bucket     time.Duration // bucket width
	Recent     int           // closed buckets scored together
	HalfLife   time.Duration // after this long, the baseline has moved half way to a new level
	Floor      float64       // lowest baseline per bucket: what a key never seen before is expected to get
	StartRatio float64       // a burst starts at this burst score ...
	StartZ     float64       // ... and this many standard deviations above the baseline ...
	MinCount   int           // ... with at least this many items in the recent buckets
	EndRatio   float64       // a burst ends after the burst score stays below this ...
	EndAfter   int           // ... for this many buckets in a row
}

// DefaultConfig returns the defaults above.
func DefaultConfig() Config {
	return Config{
		Bucket: DefaultBucket, Recent: DefaultRecent, HalfLife: DefaultHalfLife, Floor: DefaultFloor,
		StartRatio: DefaultStartRatio, StartZ: DefaultStartZ, MinCount: DefaultMinCount,
		EndRatio: DefaultEndRatio, EndAfter: DefaultEndAfter,
	}
}

// Validate reports the first setting that would make the counter misbehave.
func (c Config) Validate() error {
	switch {
	case c.Bucket <= 0:
		return errors.New("bucket must be positive")
	case c.Recent < 1:
		return errors.New("recent must be at least 1")
	case c.HalfLife <= 0:
		return errors.New("half_life must be positive")
	case c.Floor <= 0:
		return errors.New("floor must be positive")
	case c.EndRatio > c.StartRatio:
		return errors.New("end_ratio must not exceed start_ratio")
	case c.EndAfter < 1:
		return errors.New("end_after must be at least 1")
	}
	return nil
}

// Result is one key's state after one bucket closed.
type Result struct {
	Key    string
	Bucket time.Time // start of the bucket that closed
	Count  int       // items in the recent buckets, this one included
	Score  Score
	Change Change
}

// Counter tracks many keys. It is not safe for concurrent use.
type Counter struct {
	cfg  Config
	keys map[string]*track
	now  time.Time // the last Advance: buckets ending at or before it are closed for every key
}

type track struct {
	series Series
	recent []int // counts of the last Recent closed buckets, a ring
	next   int
	base   Baseline
	det    Detector
}

// NewCounter returns an empty Counter; cfg must be valid.
func NewCounter(cfg Config) *Counter {
	return &Counter{cfg: cfg, keys: make(map[string]*track)}
}

// Add counts n items for key at time at. It returns false, and counts
// nothing, if at falls in a bucket that has already closed. That holds for a
// key not seen before too: its series starts no earlier than the last
// Advance, so a late item cannot give a new key a backlog of buckets that
// would all close, and all be reported, at the next Advance.
func (c *Counter) Add(key string, at time.Time, n int) bool {
	t, ok := c.keys[key]
	if !ok {
		if !c.now.IsZero() && !at.Truncate(c.cfg.Bucket).Add(c.cfg.Bucket).After(c.now) {
			return false
		}
		t = &track{
			series: NewSeries(c.cfg.Bucket),
			recent: make([]int, c.cfg.Recent),
			base:   NewBaseline(c.cfg.Bucket, c.cfg.HalfLife),
			det:    Detector{cfg: c.cfg},
		}
		c.keys[key] = t
	}
	return t.series.Add(at, n)
}

// Advance closes every bucket that ends at or before now, for every key, and
// returns one Result per closed bucket, oldest first within a key. Each
// bucket is scored against the baseline before the bucket is added to it.
func (c *Counter) Advance(now time.Time) []Result {
	if now.After(c.now) {
		c.now = now
	}
	var out []Result
	for key, t := range c.keys {
		start, counts := t.series.Close(now)
		for i, n := range counts {
			t.recent[t.next] = n
			t.next = (t.next + 1) % len(t.recent)
			sum := 0
			for _, r := range t.recent {
				sum += r
			}
			s := score(sum, t.base, c.cfg)
			out = append(out, Result{
				Key:    key,
				Bucket: start.Add(time.Duration(i) * c.cfg.Bucket),
				Count:  sum,
				Score:  s,
				Change: t.det.Step(s, sum),
			})
			t.base.Update(float64(n))
		}
	}
	return out
}

// Delete forgets key, for a cluster that was evicted or merged.
func (c *Counter) Delete(key string) { delete(c.keys, key) }

// Len returns how many keys are tracked.
func (c *Counter) Len() int { return len(c.keys) }

// Series counts one key's items in buckets of a fixed width, by the items'
// own time, so late and out-of-order items land where they belong as long as
// their bucket is still open.
type Series struct {
	width  time.Duration
	closed time.Time         // buckets starting before this are closed; zero until the first Add
	open   map[time.Time]int // counts of open buckets, by bucket start
}

// NewSeries returns an empty Series with buckets of width.
func NewSeries(width time.Duration) Series {
	return Series{width: width, open: make(map[time.Time]int)}
}

// Add counts n items at time at, and returns false if at's bucket is closed.
// The first Add decides where the series starts.
func (s *Series) Add(at time.Time, n int) bool {
	b := at.Truncate(s.width)
	if s.closed.IsZero() {
		s.closed = b
	}
	if b.Before(s.closed) {
		return false
	}
	s.open[b] += n
	return true
}

// Close closes every bucket that ends at or before now. It returns the start
// of the first one closed and the counts of all of them in order, zeros
// included, so a quiet key's baseline keeps decaying.
func (s *Series) Close(now time.Time) (time.Time, []int) {
	first := s.closed
	if first.IsZero() {
		return first, nil
	}
	var counts []int
	for !s.closed.Add(s.width).After(now) {
		counts = append(counts, s.open[s.closed])
		delete(s.open, s.closed)
		s.closed = s.closed.Add(s.width)
	}
	return first, counts
}
