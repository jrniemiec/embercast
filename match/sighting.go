package match

import (
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/event"
)

// FromCluster returns the sighting a bsky.clusters message describes. Its
// vector is the centroid, so clusters need no embedding call. FirstSeen is
// the message's time; event.Event.Add keeps the earliest.
func FromCluster(c bus.Cluster) event.Sighting {
	return event.Sighting{
		Source: event.SourceBsky, Ref: c.ID, Title: c.Title, Kind: c.Kind, Category: c.Category,
		Entities: c.Entities, FirstSeen: c.At, LastSeen: c.At,
		Size: c.Posts, Voices: c.Authors, Burst: c.Burst, Active: c.Rising, Vector: c.Centroid,
	}
}

// FromSpike returns the sighting a wiki.spikes message describes, with vec,
// the embedding of SpikeText(sp), unit length.
func FromSpike(sp bus.Spike, vec []float32) event.Sighting {
	return event.Sighting{
		Source: event.SourceWiki, Ref: sp.Title, Title: sp.Title, FirstSeen: sp.At, LastSeen: sp.At,
		Size: sp.Edits, Voices: sp.Editors, Burst: sp.Burst, Active: sp.Spiking, Vector: vec,
	}
}

// SpikeText is what a page is about, to embed once per page: the title and
// the first lines of the page.
func SpikeText(sp bus.Spike) string {
	if sp.Summary == "" {
		return sp.Title
	}
	return sp.Title + ". " + sp.Summary
}
