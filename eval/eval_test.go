package eval

import (
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

var t0 = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

func msg(id string, min, authors int, rising bool, samples ...string) bus.Cluster {
	return bus.Cluster{ID: id, At: t0.Add(time.Duration(min) * time.Minute), Authors: authors, Rising: rising, Samples: samples}
}

func TestMeasure(t *testing.T) {
	ch := NewChain(100)
	ch.Add(msg("x", 10, 120, true, "p1")) // out of order: the rise at 0 comes later
	ch.Add(msg("x", 0, 20, true, "p1"))
	ch.Add(msg("y", 5, 150, true, "p2")) // big at rise
	ch.Add(msg("z", 5, 30, true, "p3"))  // never a hit
	ch.Add(msg("old", -90, 30, true))    // rose before the window
	ch.Add(msg("w", 5, 30, false))       // never rising

	r := ch.Rising(t0.Add(-time.Hour))
	s := Measure(r)
	if s.Rising != 3 || s.Hits != 2 || s.BigAtRise != 1 || s.Lead != 10*time.Minute {
		t.Errorf("stats = %+v, want 3 rising, 2 hits, 1 big at rise, lead 10m", s)
	}
	if r[0].ID != "y" {
		t.Errorf("first = %s, want y (most authors)", r[0].ID)
	}
}

func TestMatch(t *testing.T) {
	a, b := NewChain(100), NewChain(100)
	a.Add(msg("a1", 0, 50, true, "p1", "p2"))
	a.Add(msg("a2", 0, 40, true, "p9"))
	b.Add(msg("b1", 3, 60, true, "p2"))
	b.Add(msg("b2", 0, 10, true, "p7"))
	pairs, onlyA, onlyB := Match(a.Rising(t0), b.Rising(t0))
	if len(pairs) != 1 || pairs[0].A.ID != "a1" || pairs[0].B.ID != "b1" {
		t.Fatalf("pairs = %v", pairs)
	}
	if len(onlyA) != 1 || onlyA[0].ID != "a2" || len(onlyB) != 1 || onlyB[0].ID != "b2" {
		t.Errorf("onlyA %v, onlyB %v", onlyA, onlyB)
	}
	if g := RiseGap(pairs); g != 3*time.Minute {
		t.Errorf("gap = %v, want 3m", g)
	}
}
