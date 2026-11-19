package match

import (
	"math"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// unit returns a unit vector at angle deg in the plane: two of them have
// cosine cos(deg1-deg2).
func unit(deg float64) []float32 {
	r := deg * math.Pi / 180
	return []float32{float32(math.Cos(r)), float32(math.Sin(r))}
}

// One story split three ways, linked A-B and B-C but not A-C, merges into
// the oldest; an unrelated event and a meme cluster stay apart.
func TestMergeConnectedGroup(t *testing.T) {
	w := NewWindow(DefaultConfig())
	a := open(t, w, withVec(cluster("a", []string{"Outage"}, t0, true), unit(0)), t0)
	b := open(t, w, withVec(cluster("b", []string{"Cloudflare"}, t0.Add(time.Minute), true), unit(35)), t0)
	c := open(t, w, withVec(page("Cyberattack", t0.Add(2*time.Minute), true), unit(80)), t0)
	far := open(t, w, withVec(cluster("far", []string{"Lakers"}, t0, true), unit(-90)), t0)
	meme := withVec(cluster("meme", []string{"Outage"}, t0, true), unit(5))
	meme.Kind = "meme"
	memeEv := open(t, w, meme, t0)

	ms := w.Merge(t0.Add(3 * time.Minute))
	if len(ms) != 1 {
		t.Fatalf("groups: %d", len(ms))
	}
	m := ms[0]
	if m.Into != a || len(m.From) != 2 || m.From[0] != b || m.From[1] != c || len(m.Links) != 2 {
		t.Fatalf("group: into %s from %v links %v", m.Into.ID, m.From, m.Links)
	}
	if m.Change != event.ChangeConfirmed || a.State != event.Confirmed || len(a.Sightings) != 3 {
		t.Errorf("into: %v %s, %d sightings", m.Change, a.State, len(a.Sightings))
	}
	if b.MergedInto != a.ID || c.MergedInto != a.ID || w.Get(b.ID) != nil || w.Get(c.ID) != nil {
		t.Error("absorbed events not closed or still in the window")
	}
	if w.Get(far.ID) == nil || w.Get(memeEv.ID) == nil || w.Len() != 3 {
		t.Errorf("unrelated events: len %d", w.Len())
	}
	if w.Holding(page("Cyberattack", t0, true)) != a {
		t.Error("the page's ref does not point at the surviving event")
	}
	if got := w.Merge(t0.Add(4 * time.Minute)); len(got) != 0 {
		t.Errorf("second Merge with nothing new: %d groups", len(got))
	}
}

// Clusters at 0.72 join (join_cosine 0.70) but do not merge (merge_cosine
// 0.75).
func TestMergeStricterThanJoin(t *testing.T) {
	w := NewWindow(DefaultConfig())
	deg := math.Acos(0.72) * 180 / math.Pi
	open(t, w, withVec(cluster("a", []string{"X"}, t0, true), unit(0)), t0)
	open(t, w, withVec(cluster("b", []string{"Y"}, t0, true), unit(deg)), t0)
	if got := w.Merge(t0.Add(time.Minute)); len(got) != 0 {
		t.Errorf("merged at 0.72: %+v", got[0].Links)
	}
}

// An event that started more than OpenWindow before a sighting takes no
// more joins or merges: the next day's story opens its own event.
func TestOldEventTakesNoMore(t *testing.T) {
	w := NewWindow(DefaultConfig())
	day1 := withVec(cluster("awards", []string{"GTA"}, t0, true), unit(0))
	old := open(t, w, day1, t0)
	// Kept active and recent, so only its age stops a join.
	later := t0.Add(13 * time.Hour)
	day1.LastSeen, day1.Active = later, true
	w.Add(old, day1, later)

	reviews := withVec(cluster("reviews", []string{"GTA"}, later, true), unit(10))
	if d := w.Decide(reviews); d.Join != nil {
		t.Fatalf("joined an event 13 h old: %s", d.Reason)
	}
	open(t, w, reviews, later)
	if got := w.Merge(later); len(got) != 0 {
		t.Errorf("merged with an event 13 h older")
	}
}
