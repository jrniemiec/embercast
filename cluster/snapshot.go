package cluster

import (
	"slices"

	"github.com/jrniemiec/embercast/bus"
)

// Snapshot returns u's cluster as it stands, as a message for
// bsky.clusters. Title, category, kind, keywords and entities are empty
// until classify has labelled the cluster. An end update has Rising false.
func Snapshot(u Update) bus.Cluster {
	c := u.Cluster
	adult, adultBy := c.Adult()
	samples := make([]string, len(c.Samples))
	texts := make([]string, len(c.Samples))
	cards := make([]*bus.Card, len(c.Samples))
	for i, s := range c.Samples {
		samples[i], texts[i], cards[i] = s.URI, s.Text, s.Card
	}
	return bus.Cluster{
		V:           bus.ClusterV,
		At:          c.Last,
		ID:          c.ID,
		Title:       c.Label.Title,
		Description: c.Label.Description,
		TitleModel:  c.Label.Model,
		Category:    c.Label.Category,
		Kind:        c.Label.Kind,
		Focus:       c.Focus,
		Keywords:    slices.Clone(c.Label.Keywords),
		Entities:    slices.Clone(c.Label.Entities),
		Centroid:    slices.Clone(c.centroid), // the cluster keeps moving it
		Posts:       c.Posts(),
		Authors:     c.Authors(),
		Burst:       u.Score.Ratio,
		Rising:      c.Rising,
		Samples:     samples,
		Texts:       texts,
		Cards:       cards,
		Links:       c.Links(),
		Adult:       adult,
		AdultBy:     adultBy,
	}
}

// Writer takes messages; bus.Producer is one.
type Writer interface {
	Write(m bus.Message) error
}

// Publish writes a snapshot of each update, in order, and stops at the
// first error.
func Publish(w Writer, ups []Update) error {
	for _, u := range ups {
		if err := w.Write(Snapshot(u)); err != nil {
			return err
		}
	}
	return nil
}
