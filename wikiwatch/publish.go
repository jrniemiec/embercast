package wikiwatch

import "github.com/jrniemiec/embercast/bus"

// Snapshot returns u's page as it stands, as a message for wiki.spikes.
// Summary is empty until the page info has been fetched; Label stays empty
// until classify labels edits. An end update has Spiking false.
// Edits, editors and samples are the page's now, not as of u's bucket.
func Snapshot(u Update) bus.Spike {
	p := u.Page
	samples := make([]bus.SpikeEdit, len(p.Samples))
	for i, e := range p.Samples {
		samples[i] = bus.SpikeEdit{At: e.At, Rev: e.RevNew, User: e.User, Bytes: e.Bytes(), Comment: e.Comment}
	}
	return bus.Spike{
		V:       bus.SpikeV,
		At:      p.Last,
		Title:   p.Title,
		Summary: p.Summary,
		Edits:   p.Edits(),
		Editors: p.Editors(),
		NewPage: !p.Created.IsZero(),
		Burst:   u.Score.Ratio,
		Spiking: u.Spiking,
		Samples: samples,
	}
}
