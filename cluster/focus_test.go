package cluster

import (
	"math/rand/v2"
	"testing"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
)

func TestFilterKeeps(t *testing.T) {
	f := NewFilter([]string{"Rust", "open source", "node.js", "  "}, []string{"GitHub.com", "www.lwn.net", ""})
	for _, c := range []struct {
		name string
		v    bus.Vector
		want bool
	}{
		{"word, other case", bus.Vector{Text: "Learning RUST today"}, true},
		{"hashtag and comma", bus.Vector{Text: "#rust, again"}, true},
		{"part of a word", bus.Vector{Text: "rusty nails, trust me"}, false},
		{"phrase", bus.Vector{Text: "Big news for Open-Source folks"}, true},
		{"phrase split", bus.Vector{Text: "open the source"}, false},
		{"dotted keyword", bus.Vector{Text: "new Node.js release"}, true},
		{"link host", bus.Vector{Text: "look", Links: []string{"https://github.com/x/y"}}, true},
		{"link subdomain", bus.Vector{Text: "look", Links: []string{"https://gist.github.com/x"}}, true},
		{"www dropped", bus.Vector{Text: "look", Links: []string{"https://lwn.net/Articles/1"}}, true},
		{"look-alike host", bus.Vector{Text: "look", Links: []string{"https://notgithub.com/x"}}, false},
		{"card", bus.Vector{Text: "look", Card: &bus.Card{URL: "https://www.github.com/x"}}, true},
		{"bad link", bus.Vector{Text: "look", Links: []string{"%%"}}, false},
		{"nothing", bus.Vector{Text: "cranberry sauce"}, false},
	} {
		if got := f.Keeps(c.v); got != c.want {
			t.Errorf("%s: Keeps = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestFocusIDAndSnapshot(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	v := post(r, 0, "a", t0)
	plain, _ := assign(t, NewSet(DefaultConfig()), v, t0)
	cfg := DefaultConfig()
	cfg.Focus = "tech"
	c, _ := assign(t, NewSet(cfg), v, t0)
	if c.ID != "tech-"+plain.ID || c.Focus != "tech" {
		t.Fatalf("focus id %q (focus %q), general %q", c.ID, c.Focus, plain.ID)
	}
	m := Snapshot(Update{Cluster: c, Result: burst.Result{Key: c.ID}})
	if m.ID != c.ID || m.Focus != "tech" {
		t.Fatalf("snapshot id %q focus %q", m.ID, m.Focus)
	}
	if m := Snapshot(Update{Cluster: plain, Result: burst.Result{Key: plain.ID}}); m.Focus != "" {
		t.Fatalf("general cluster has focus %q", m.Focus)
	}
}
