package match

import (
	"net/url"
	"slices"
	"strings"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/event"
)

// FromCluster returns the sighting a bsky.clusters message describes. Its
// vector is the centroid, so clusters need no embedding call. FirstSeen is
// the message's time; event.Event.Add keeps the earliest.
func FromCluster(c bus.Cluster) event.Sighting {
	s := event.Sighting{
		Source: event.SourceBsky, Ref: c.ID, Title: c.Title, Kind: c.Kind, Category: c.Category, Focus: c.Focus,
		Entities: c.Entities, FirstSeen: c.At, LastSeen: c.At,
		Size: c.Posts, Voices: c.Authors, Burst: c.Burst, Active: c.Rising, Adult: c.Adult, Vector: c.Centroid,
		Description: c.Description,
	}
	for i, uri := range c.Samples {
		p := event.Post{URL: PostURL(uri)}
		if i < len(c.Texts) {
			p.Text = c.Texts[i]
		}
		if i < len(c.Cards) && c.Cards[i] != nil {
			p.Card = &event.Link{URL: c.Cards[i].URL, Title: c.Cards[i].Title, Description: c.Cards[i].Description}
		}
		s.Posts = append(s.Posts, p)
	}
	for _, l := range c.Links {
		s.Links = append(s.Links, event.Link{URL: l.URL, Title: l.Title, Description: l.Description, Shares: l.Shares})
	}
	return s
}

// FromSpike returns the sighting a wiki.spikes message describes, with vec,
// the embedding of SpikeText(sp), unit length.
func FromSpike(sp bus.Spike, vec []float32) event.Sighting {
	s := event.Sighting{
		Source: event.SourceWiki, Ref: sp.Title, Title: sp.Title, FirstSeen: sp.At, LastSeen: sp.At,
		Size: sp.Edits, Voices: sp.Editors, Burst: sp.Burst, Active: sp.Spiking, Vector: vec,
		Description: sp.Summary, URL: PageURL(sp.Title),
	}
	for _, e := range slices.Backward(sp.Samples) { // newest last on the topic
		s.Edits = append(s.Edits, event.Edit{At: e.At, User: e.User, Comment: e.Comment, Bytes: e.Bytes})
	}
	return s
}

// SpikeText is what a page is about, to embed once per page: the title and
// the first lines of the page.
func SpikeText(sp bus.Spike) string {
	if sp.Summary == "" {
		return sp.Title
	}
	return sp.Title + ". " + sp.Summary
}

// PostURL returns the bsky.app address of a post's at:// URI
// (at://<did>/app.bsky.feed.post/<rkey>), or "" for any other URI.
func PostURL(uri string) string {
	did, rkey, ok := strings.Cut(strings.TrimPrefix(uri, "at://"), "/app.bsky.feed.post/")
	if !ok || !strings.HasPrefix(uri, "at://") || did == "" || rkey == "" {
		return ""
	}
	return "https://bsky.app/profile/" + did + "/post/" + rkey
}

// PageURL returns the English Wikipedia address of a page title.
func PageURL(title string) string {
	u := url.URL{Scheme: "https", Host: "en.wikipedia.org", Path: "/wiki/" + strings.ReplaceAll(title, " ", "_")}
	return u.String()
}
