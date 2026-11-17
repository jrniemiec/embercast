package burst

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)

// poisson draws a Poisson count with mean lambda (Knuth; fine for small lambda).
func poisson(r *rand.Rand, lambda float64) int {
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

// run feeds one key a count per bucket and returns the change of each bucket.
func run(c *Counter, key string, counts []int) []Change {
	var out []Change
	for i, n := range counts {
		at := t0.Add(time.Duration(i) * DefaultBucket)
		if n > 0 {
			c.Add(key, at.Add(time.Minute), n)
		} else {
			c.Add(key, at, 0) // the key exists from the first bucket on
		}
		for _, r := range c.Advance(at.Add(DefaultBucket)) {
			if r.Key == key {
				out = append(out, r.Change)
			}
		}
	}
	return out
}

func steady(r *rand.Rand, lambda float64, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = poisson(r, lambda)
	}
	return out
}

func first(cs []Change, want Change, from int) int {
	for i := from; i < len(cs); i++ {
		if cs[i] == want {
			return i
		}
	}
	return -1
}

func TestSteadyNoiseNeverStarts(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, lambda := range []float64{0.5, 3, 20, 200} {
		c := NewCounter(DefaultConfig())
		// two days: the first hours warm the baseline up from zero, which is
		// itself a burst for a busy key, so only judge after warm-up
		cs := run(c, "k", steady(r, lambda, 576))
		if i := first(cs, Start, 72); i >= 0 {
			t.Errorf("lambda %v: burst started at bucket %d on steady noise", lambda, i)
		}
	}
}

func TestSpikeStartsAndEnds(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	counts := append(steady(r, 20, 144), steady(r, 100, 6)...) // 12 h normal, 30 min at 5x
	counts = append(counts, steady(r, 20, 24)...)
	cs := run(NewCounter(DefaultConfig()), "k", counts)
	start := first(cs, Start, 72)
	if start < 144 || start > 145 {
		t.Fatalf("burst started at bucket %d, want 144 or 145", start)
	}
	end := first(cs, End, start)
	if end < 150 || end > 156 {
		t.Errorf("burst ended at bucket %d, want soon after 150", end)
	}
	for i := start + 1; i < end; i++ {
		if cs[i] != Continue {
			t.Errorf("bucket %d is %v inside the burst", i, cs[i])
		}
	}
}

func TestNewKeyBurstsAtOnce(t *testing.T) {
	// a cluster born in a burst: no history, so judged against the floor
	cs := run(NewCounter(DefaultConfig()), "k", []int{12, 15, 20})
	if cs[0] != Start {
		t.Errorf("first bucket %v, want start", cs[0])
	}
}

func TestSmallNumbersDoNotStart(t *testing.T) {
	// 0 -> 4 items is a big ratio but below MinCount
	cs := run(NewCounter(DefaultConfig()), "k", []int{0, 0, 4, 0, 0})
	if i := first(cs, Start, 0); i >= 0 {
		t.Errorf("burst started at bucket %d on 4 items", i)
	}
}

func TestLateItemInClosedBucketDropped(t *testing.T) {
	c := NewCounter(DefaultConfig())
	c.Add("k", t0.Add(time.Minute), 1)
	c.Advance(t0.Add(DefaultBucket))
	if c.Add("k", t0.Add(2*time.Minute), 1) {
		t.Error("Add into a closed bucket returned true")
	}
	if !c.Add("k", t0.Add(DefaultBucket+time.Second), 1) {
		t.Error("Add into the open bucket returned false")
	}
}

// A key first seen through a late item (a lagging Kafka partition) must not
// start in the past: its backlog of buckets would all close at the next
// Advance, and be reported at once.
func TestLateItemForNewKeyDropped(t *testing.T) {
	c := NewCounter(DefaultConfig())
	c.Add("a", t0, 1)
	c.Advance(t0.Add(8 * DefaultBucket))
	if c.Add("new", t0.Add(time.Minute), 5) || c.Len() != 1 {
		t.Fatalf("late item for a new key was counted; %d keys", c.Len())
	}
	if !c.Add("new", t0.Add(8*DefaultBucket+time.Second), 1) {
		t.Fatal("item in the open bucket for a new key was dropped")
	}
	n := 0
	for _, r := range c.Advance(t0.Add(9 * DefaultBucket)) {
		if r.Key == "new" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("new key closed %d buckets, want 1", n)
	}
}

func TestOutOfOrderItemsLandInTheirBucket(t *testing.T) {
	s := NewSeries(DefaultBucket)
	s.Add(t0.Add(7*time.Minute), 1)
	s.Add(t0.Add(11*time.Minute), 1)
	s.Add(t0.Add(6*time.Minute), 1)
	start, counts := s.Close(t0.Add(15 * time.Minute))
	if !start.Equal(t0.Add(5*time.Minute)) || len(counts) != 2 || counts[0] != 2 || counts[1] != 1 {
		t.Errorf("Close = %v %v, want 00:05 [2 1]", start, counts)
	}
}

func TestGapClosesZeroBuckets(t *testing.T) {
	s := NewSeries(DefaultBucket)
	s.Add(t0, 5)
	_, counts := s.Close(t0.Add(time.Hour))
	if len(counts) != 12 || counts[0] != 5 || counts[11] != 0 {
		t.Errorf("Close over an hour = %v, want 12 buckets starting with 5", counts)
	}
}

func TestBaselineHalfLife(t *testing.T) {
	b := NewBaseline(DefaultBucket, DefaultHalfLife)
	for range int(DefaultHalfLife / DefaultBucket) {
		b.Update(10)
	}
	if m := b.Mean(); math.Abs(m-5) > 0.01 {
		t.Errorf("mean after one half-life of 10s = %v, want 5", m)
	}
}

func TestDeleteForgetsKey(t *testing.T) {
	c := NewCounter(DefaultConfig())
	c.Add("a", t0, 1)
	c.Add("b", t0, 1)
	c.Delete("a")
	if c.Len() != 1 {
		t.Errorf("Len = %d, want 1", c.Len())
	}
}

func TestValidate(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Errorf("defaults invalid: %v", err)
	}
	c := DefaultConfig()
	c.EndRatio = c.StartRatio + 1
	if c.Validate() == nil {
		t.Error("end_ratio above start_ratio accepted")
	}
}
