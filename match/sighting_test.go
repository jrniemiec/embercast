package match

import (
	"testing"

	"github.com/jrniemiec/embercast/bus"
)

func TestPostURL(t *testing.T) {
	for in, want := range map[string]string{
		"at://did:plc:4tup/app.bsky.feed.post/3n2o": "https://bsky.app/profile/did:plc:4tup/post/3n2o",
		"at://did:plc:4tup/app.bsky.feed.like/3n2o": "",
		"https://bsky.app/x":                        "",
		"":                                          "",
	} {
		if got := PostURL(in); got != want {
			t.Errorf("PostURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPageURL(t *testing.T) {
	for in, want := range map[string]string{
		"Sonny Gray":            "https://en.wikipedia.org/wiki/Sonny_Gray",
		"AC/DC":                 "https://en.wikipedia.org/wiki/AC/DC",
		"Mercury (planet)":      "https://en.wikipedia.org/wiki/Mercury_%28planet%29", // Wikipedia accepts the escaped form
		"Pokémon Legends: Z-A?": "https://en.wikipedia.org/wiki/Pok%C3%A9mon_Legends:_Z-A%3F",
	} {
		if got := PageURL(in); got != want {
			t.Errorf("PageURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// A cluster's posts become bsky.app links with their cards, and its shared
// links and description travel on; a page gets its URL, its first lines
// and its edits, newest first.
func TestSightingContent(t *testing.T) {
	card := &bus.Card{URL: "https://news.example/a", Title: "A", Description: "about A"}
	c := FromCluster(bus.Cluster{At: t0, ID: "c1", Title: "T", Description: "What happened.",
		Samples: []string{"at://did:plc:a/app.bsky.feed.post/1", "at://did:plc:b/app.bsky.feed.post/2"},
		Texts:   []string{"one", "two"}, Cards: []*bus.Card{card, nil},
		Links: []bus.SharedLink{{URL: card.URL, Title: "A", Shares: 4}}})
	if c.Description != "What happened." || len(c.Posts) != 2 || c.Posts[0].URL != "https://bsky.app/profile/did:plc:a/post/1" ||
		c.Posts[0].Text != "one" || c.Posts[0].Card == nil || c.Posts[0].Card.Title != "A" || c.Posts[1].Card != nil {
		t.Errorf("cluster posts: %+v", c.Posts)
	}
	if len(c.Links) != 1 || c.Links[0].Shares != 4 || c.Links[0].URL != card.URL {
		t.Errorf("cluster links: %+v", c.Links)
	}

	p := FromSpike(bus.Spike{At: t0, Title: "Sonny Gray", Summary: "American baseball player.",
		Samples: []bus.SpikeEdit{{User: "old", Comment: "first"}, {User: "new", Comment: "latest", Bytes: -5}}}, nil)
	if p.URL != "https://en.wikipedia.org/wiki/Sonny_Gray" || p.Description != "American baseball player." ||
		len(p.Edits) != 2 || p.Edits[0].User != "new" || p.Edits[0].Bytes != -5 {
		t.Errorf("page: %+v", p)
	}
}

func TestSightingFocus(t *testing.T) {
	if s := FromCluster(bus.Cluster{At: t0, ID: "tech-c1", Focus: "tech"}); s.Focus != "tech" || s.Ref != "tech-c1" {
		t.Fatalf("sighting %+v", s)
	}
	if s := FromCluster(bus.Cluster{At: t0, ID: "c1"}); s.Focus != "" {
		t.Fatalf("general cluster: focus %q", s.Focus)
	}
}

func TestFromClusterAdult(t *testing.T) {
	if s := FromCluster(bus.Cluster{ID: "c", Adult: true, AdultBy: []string{"llm"}}); !s.Adult {
		t.Error("the cluster's adult flag is lost")
	}
	if s := FromCluster(bus.Cluster{ID: "c"}); s.Adult {
		t.Error("adult without the flag")
	}
}
