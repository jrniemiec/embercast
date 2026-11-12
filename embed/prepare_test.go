package embed

import "testing"

func TestPrepare(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"Quake hits Tokyo https://nhk.or.jp/news/123 more soon", "Quake hits Tokyo more soon"},
		{"read this nytimes.com/2026/11/12/world/quak... wow", "read this wow"},
		{"@alice.bsky.social @bob.example.com you saw it?", "you saw it?"},
		{"mail me at x@y.com", "mail me at x@y.com"},
		{"#Earthquake in #Tokyo right now", "Earthquake in Tokyo right now"},
		{"  lots \n\n of\tspace  ", "lots of space"},
		{"e.g. this stays", "e.g. this stays"},
	} {
		if got := Prepare(c.in, 1000); got != c.want {
			t.Errorf("Prepare(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestPrepareCutsRunes(t *testing.T) {
	if got := Prepare("żółw żółw żółw", 6); got != "żółw ż" {
		t.Errorf("got %q, want %q", got, "żółw ż")
	}
}
