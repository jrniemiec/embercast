package main

import (
	"testing"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/cluster"
)

func TestClusterRunFocusSkips(t *testing.T) {
	cc := cluster.DefaultConfig()
	cc.Focus = "tech"
	bc := burst.DefaultConfig()
	r := &clusterRun{tr: cluster.NewTracker(cc, bc), filter: cluster.NewFilter([]string{"rust"}, nil),
		bucket: bc.Bucket, rising: map[string]time.Time{}}
	t0 := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	vec := func(text string, at time.Time) bus.Vector {
		return bus.Vector{At: at, URI: "at://a/" + text, Author: "a", Text: text, Vector: []float32{1, 0}}
	}
	if err := r.add(vec("rust 1.90 is out", t0), t0); err != nil {
		t.Fatal(err)
	}
	later := t0.Add(time.Minute)
	if err := r.add(vec("cranberry sauce", later), later); err != nil {
		t.Fatal(err)
	}
	if r.st.posts != 1 || r.st.offFocus != 1 || r.tr.Set().Len() != 1 {
		t.Fatalf("posts %d off_focus %d clusters %d, want 1 1 1", r.st.posts, r.st.offFocus, r.tr.Set().Len())
	}
	if !r.clock.Equal(later) {
		t.Fatalf("clock %v, want %v: a skipped post still moves it", r.clock, later)
	}
}
