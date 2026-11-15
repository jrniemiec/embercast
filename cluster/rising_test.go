package cluster

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/burst"
)

// TestStoryRisesAndEnds runs 6 hours of 5-minute buckets. Story 0 gets 1
// post a bucket throughout and never rises. Story 1 is new at 3 h and gets
// 20 posts a bucket for 20 minutes, then none.
func TestStoryRisesAndEnds(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	tr := NewTracker(DefaultConfig(), burst.DefaultConfig())
	const spike = 36 // bucket 36 starts at 3 h
	var story1 *Cluster
	start, end := -1, -1
	for b := range 72 {
		at := t0.Add(time.Duration(b) * DefaultBucket)
		posts := []int{0}
		if b >= spike && b < spike+4 {
			for range 20 {
				posts = append(posts, 1)
			}
		}
		for i, story := range posts {
			v := post(r, story, fmt.Sprintf("a%d-%d", b, i), at.Add(time.Duration(i)*time.Second))
			c, _, err := tr.Add(v, v.At)
			if err != nil {
				t.Fatal(err)
			}
			if story == 1 {
				story1 = c
			}
		}
		ups, _ := tr.Tick(at.Add(DefaultBucket))
		for _, u := range ups {
			if story1 == nil || u.Cluster != story1 {
				t.Fatalf("bucket %d: %s %v, only story 1 should rise", b, u.Cluster.ID, u.Change)
			}
			switch u.Change {
			case burst.Start:
				start = b
			case burst.End:
				end = b
			}
		}
		if b == spike && !story1.Rising {
			t.Fatalf("story 1 not rising at bucket %d", b)
		}
	}
	// 20 posts in the first bucket against 3 expected: starts at once.
	// The 15-minute sum falls below 1.5x two buckets after the posts stop
	// (bucket 42) and must stay there 3 buckets: ends at 44.
	if start != spike || end != spike+8 {
		t.Fatalf("start %d, end %d, want %d, %d", start, end, spike, spike+8)
	}
	if story1.Rising {
		t.Fatal("story 1 still rising after its end")
	}
	if tr.Set().Get(story1.ID) != nil {
		t.Fatal("story 1 still live an hour after its last post")
	}
	if tr.counter.Len() != tr.Set().Len() {
		t.Fatalf("burst tracks %d keys, set has %d clusters", tr.counter.Len(), tr.Set().Len())
	}
}

func TestEvictedClusterForgotten(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	tr := NewTracker(DefaultConfig(), burst.DefaultConfig())
	c, _, _ := tr.Add(post(r, 0, "a", t0), t0)
	_, evicted := tr.Tick(t0.Add(DefaultSingletonTTL))
	if len(evicted) != 1 || evicted[0] != c || tr.counter.Len() != 0 || tr.Set().Get(c.ID) != nil {
		t.Fatalf("evicted %v, burst keys %d; want the singleton gone from both", evicted, tr.counter.Len())
	}
}

// TestFewAuthorsNeverRise sends the same spike as TestStoryRisesAndEnds
// from 1 and then 4 authors: burst fires, but the cluster does not rise.
func TestFewAuthorsNeverRise(t *testing.T) {
	for _, authors := range []int{1, DefaultMinAuthors - 1} {
		r := rand.New(rand.NewPCG(15, 16))
		tr := NewTracker(DefaultConfig(), burst.DefaultConfig())
		for b := range 8 {
			at := t0.Add(time.Duration(b) * DefaultBucket)
			for i := range 20 {
				v := post(r, 1, fmt.Sprintf("bot%d", i%authors), at.Add(time.Duration(i)*time.Second))
				if _, _, err := tr.Add(v, v.At); err != nil {
					t.Fatal(err)
				}
			}
			if ups, _ := tr.Tick(at.Add(DefaultBucket)); len(ups) != 0 {
				t.Fatalf("%d authors: bucket %d: %d updates, want none", authors, b, len(ups))
			}
		}
	}
}

// TestRisesWhenAuthorsArrive: a burst from one author rises once a fifth
// author has posted, and the update says start.
func TestRisesWhenAuthorsArrive(t *testing.T) {
	r := rand.New(rand.NewPCG(17, 18))
	tr := NewTracker(DefaultConfig(), burst.DefaultConfig())
	var got []burst.Change
	for b := range 4 {
		at := t0.Add(time.Duration(b) * DefaultBucket)
		for i := range 20 {
			author := "bot"
			if b == 2 && i < DefaultMinAuthors-1 {
				author = fmt.Sprintf("a%d", i)
			}
			v := post(r, 1, author, at.Add(time.Duration(i)*time.Second))
			tr.Add(v, v.At)
		}
		ups, _ := tr.Tick(at.Add(DefaultBucket))
		for _, u := range ups {
			got = append(got, u.Change)
		}
	}
	if len(got) != 2 || got[0] != burst.Start || got[1] != burst.Continue {
		t.Fatalf("changes %v, want [start continue] from bucket 2", got)
	}
}
