package match

import (
	"fmt"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
)

func TestCandidatesSharedNames(t *testing.T) {
	w := NewWindow(event.DefaultConfig())
	bond := open(t, w, page("Robert Pattinson", t0, true), t0)
	planet := open(t, w, page("Mercury (planet)", t0, true), t0)
	other := open(t, w, cluster("x", []string{"James Bond"}, t0, true), t0)

	s := cluster("cc2b5", []string{"robert pattinson", "James Bond"}, t0.Add(4*time.Hour), true)
	got := w.Candidates(s)
	if len(got) != 2 || got[0].Event != bond || got[1].Event != other {
		t.Fatalf("candidates: %v", got)
	}
	if fmt.Sprint(got[0].Shared) != "[robert pattinson]" {
		t.Errorf("shared: %v", got[0].Shared)
	}
	// A page title matches without its bracketed part.
	if got := w.Candidates(cluster("m", []string{"Mercury"}, t0, true)); len(got) != 1 || got[0].Event != planet {
		t.Errorf("Mercury: %v", got)
	}
	// Both names shared ranks first.
	w.Add(other, cluster("y", []string{"Robert Pattinson"}, t0, true), t0)
	if got := w.Candidates(s); got[0].Event != other || len(got[0].Shared) != 2 {
		t.Errorf("two shared first: %v", got)
	}
	if got := w.Candidates(cluster("u", nil, t0, true)); len(got) != 0 {
		t.Errorf("untitled: %v", got)
	}
}

func TestCandidatesTime(t *testing.T) {
	w := NewWindow(event.DefaultConfig())
	e := open(t, w, page("Crimean Bridge", t0, true), t0) // last seen t0+15m
	near := cluster("a", []string{"Crimean Bridge"}, t0.Add(12*time.Hour+15*time.Minute), true)
	far := cluster("b", []string{"Crimean Bridge"}, t0.Add(12*time.Hour+16*time.Minute), true)
	before := cluster("c", []string{"Crimean Bridge"}, t0.Add(-12*time.Hour-10*time.Minute), true) // ends t0-12h
	if got := w.Candidates(near); len(got) != 1 || got[0].Event != e {
		t.Errorf("12 h after: %v", got)
	}
	if got := w.Candidates(far); len(got) != 0 {
		t.Errorf("past 12 h: %v", got)
	}
	if got := w.Candidates(before); len(got) != 1 {
		t.Errorf("12 h before (replay order): %v", got)
	}
	// The event holding s is not its own candidate.
	if got := w.Candidates(page("Crimean Bridge", t0, true)); len(got) != 0 {
		t.Errorf("held: %v", got)
	}
}

func TestCandidatesCap(t *testing.T) {
	w := NewWindow(event.DefaultConfig())
	for i := range maxCandidates + 3 {
		at := t0.Add(time.Duration(i) * time.Minute)
		open(t, w, cluster(fmt.Sprint(i), []string{"AEW"}, at, true), at)
	}
	got := w.Candidates(cluster("new", []string{"AEW"}, t0, true))
	if len(got) != maxCandidates || got[0].Event.Sightings[0].Ref != fmt.Sprint(maxCandidates+2) {
		t.Errorf("%d candidates, first %s", len(got), got[0].Event.Sightings[0].Ref)
	}
}
