package cluster

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
)

type sliceWriter struct {
	got  []bus.Message
	fail error
}

func (w *sliceWriter) Write(m bus.Message) error {
	if w.fail != nil {
		return w.fail
	}
	w.got = append(w.got, m)
	return nil
}

func TestSnapshot(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	s := NewSet(DefaultConfig())
	var c *Cluster
	for i, a := range []string{"a", "b", "a"} {
		at := t0.Add(time.Duration(i) * time.Minute)
		c, _ = assign(t, s, post(r, 0, a, at), at)
	}
	c.Rising = true
	u := Update{Cluster: c, Result: burst.Result{Key: c.ID, Score: burst.Score{Ratio: 4.5}}}
	m := Snapshot(u)
	if m.V != bus.ClusterV || m.ID != c.ID || !m.At.Equal(t0.Add(2*time.Minute)) ||
		m.Posts != 3 || m.Authors != 2 || m.Burst != 4.5 || !m.Rising || len(m.Samples) != 2 || len(m.Texts) != 2 || m.Texts[0] != "text" {
		t.Fatalf("snapshot %+v", m)
	}
	m.Centroid[0] += 1
	if c.Centroid()[0] == m.Centroid[0] {
		t.Fatal("snapshot shares the cluster's centroid")
	}
}

func TestPublishStopsAtError(t *testing.T) {
	c := &Cluster{ID: "c1"}
	ups := []Update{{Cluster: c}, {Cluster: c}}
	w := &sliceWriter{}
	if err := Publish(w, ups); err != nil || len(w.got) != 2 {
		t.Fatalf("err %v, wrote %d, want nil, 2", err, len(w.got))
	}
	w = &sliceWriter{fail: errors.New("down")}
	if err := Publish(w, ups); err == nil {
		t.Fatal("no error from a failing writer")
	}
}
