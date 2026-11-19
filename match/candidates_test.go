package match

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/event"
)

// vec returns a unit vector whose cosine with vec(axis, 1), the basis
// vector of axis, is c.
func vec(axis int, c float64) []float32 {
	v := make([]float32, 8)
	v[axis] = float32(c)
	v[axis+1] = float32(math.Sqrt(1 - c*c))
	return v
}

func withVec(s event.Sighting, v []float32) event.Sighting { s.Vector = v; return s }

// The three real pairs of 2026-11-17: no shared entity word for two, but
// the spike's text embedding is close to the cluster's centroid.
func TestCandidatesByVector(t *testing.T) {
	w := NewWindow(DefaultConfig())
	at := t0.Add(time.Hour)
	outages := open(t, w, withVec(cluster("out", []string{"Microsoft Corporation", "FAA"}, t0, true), vec(0, 1)), t0)
	crash := open(t, w, withVec(cluster("crash", []string{"Kemerovo Oblast"}, t0, true), vec(2, 1)), t0)
	open(t, w, withVec(cluster("meme", []string{"Garbage"}, t0, true), vec(4, 1)), t0)

	spike := withVec(page("November 2026 technology outages", at, true), vec(0, 0.68))
	got := w.Candidates(spike)
	if len(got) != 1 || got[0].Event != outages || math.Abs(got[0].Cosine-0.68) > 1e-6 || len(got[0].Shared) != 0 {
		t.Fatalf("outages: %+v", got)
	}
	if got := w.Candidates(withVec(page("2026 Russian Air Force Antonov An-12 crash", at, true), vec(2, 0.64))); len(got) != 1 || got[0].Event != crash {
		t.Errorf("crash: %+v", got)
	}
	// Below MinCosine and no shared word: not a candidate.
	if got := w.Candidates(withVec(page("Diego de la Vega (1570-1613)", at, true), vec(4, 0.3))); len(got) != 0 {
		t.Errorf("unrelated: %+v", got)
	}
	// Without a vector, a shared word still makes a candidate.
	if got := w.Candidates(page("Garbage", at, true)); len(got) != 1 || got[0].Cosine != 0 || fmt.Sprint(got[0].Shared) != "[garbage]" {
		t.Errorf("by word only: %+v", got)
	}
}

func TestCandidatesByWord(t *testing.T) {
	w := NewWindow(DefaultConfig())
	awards := open(t, w, page("The Game Awards 2026", t0, true), t0)
	vh := open(t, w, cluster("vh", []string{"Senator Chris Van Hollen"}, t0, true), t0)
	got := w.Candidates(cluster("g", []string{"Game Awards"}, t0, true))
	if len(got) != 1 || got[0].Event != awards || fmt.Sprint(got[0].Shared) != "[game awards]" {
		t.Errorf("Game Awards: %+v", got)
	}
	got = w.Candidates(cluster("v", []string{"Chris Van Hollen", "Chuck Schumer"}, t0, true))
	if len(got) != 1 || got[0].Event != vh || len(got[0].Shared) != 3 {
		t.Errorf("Van Hollen: %+v", got)
	}
	if got := w.Candidates(cluster("u", nil, t0, true)); len(got) != 0 {
		t.Errorf("untitled: %v", got)
	}
}

func TestCandidatesOrder(t *testing.T) {
	w := NewWindow(DefaultConfig())
	words := open(t, w, cluster("w", []string{"Kerch Bridge", "Crimea"}, t0, true), t0)
	similar := open(t, w, withVec(cluster("c", []string{"Kerch Strait"}, t0, true), vec(0, 1)), t0)
	got := w.Candidates(withVec(cluster("n", []string{"Kerch Bridge"}, t0, true), vec(0, 0.9)))
	if len(got) != 2 || got[0].Event != similar || got[1].Event != words || len(got[1].Shared) != 2 {
		t.Errorf("most similar first, then most words: %+v", got)
	}
}

func TestCandidatesTime(t *testing.T) {
	w := NewWindow(DefaultConfig())
	e := open(t, w, page("Crimean Bridge", t0, true), t0) // last seen t0+15m
	// Within 12 h of its start; 15 min more is within 12 h of its last
	// sighting, but the event is then older than open_window.
	near := cluster("a", []string{"Crimean Bridge"}, t0.Add(12*time.Hour), true)
	far := cluster("b", []string{"Crimean Bridge"}, t0.Add(12*time.Hour+time.Minute), true)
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
	w := NewWindow(DefaultConfig())
	for i := range maxCandidates + 3 {
		at := t0.Add(time.Duration(i) * time.Minute)
		open(t, w, cluster(fmt.Sprint(i), []string{"AEW"}, at, true), at)
	}
	got := w.Candidates(cluster("new", []string{"AEW"}, t0, true))
	if len(got) != maxCandidates || got[0].Event.Sightings[0].Ref != fmt.Sprint(maxCandidates+2) {
		t.Errorf("%d candidates, first %s", len(got), got[0].Event.Sightings[0].Ref)
	}
}

func TestFromMessages(t *testing.T) {
	c := FromCluster(bus.Cluster{At: t0, ID: "c1", Title: "T", Entities: []string{"X"}, Centroid: bus.Floats{1, 0},
		Posts: 9, Authors: 7, Rising: true})
	if c.Source != event.SourceBsky || c.Ref != "c1" || c.Voices != 7 || len(c.Vector) != 2 || !c.Active {
		t.Errorf("cluster: %+v", c)
	}
	sp := bus.Spike{At: t0, Title: "The Game Awards 2026", Summary: "Video game awards show.", Editors: 10, Spiking: true}
	s := FromSpike(sp, []float32{0, 1})
	if s.Source != event.SourceWiki || s.Ref != sp.Title || s.Voices != 10 || len(s.Vector) != 2 {
		t.Errorf("spike: %+v", s)
	}
	if got := SpikeText(sp); got != "The Game Awards 2026. Video game awards show." {
		t.Errorf("SpikeText: %q", got)
	}
}
