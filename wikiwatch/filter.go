// Package wikiwatch is the Wikipedia side of detection: it keeps English
// Wikipedia article edits by people, counts edits and distinct editors per
// page in time buckets, runs burst on each page's edits, and marks a page
// spiking when it bursts with enough distinct editors. A page is a ready-made
// cluster, so there is no assignment step.
package wikiwatch

import "github.com/jrniemiec/embercast/bus"

// Reasons an edit is not counted, for the stats line.
const (
	DropBot       = "bot"
	DropNamespace = "namespace" // not an article: talk, user, template, Portal: (namespace 100) ...
)

// Keep reports whether e counts, and if not, why. Only articles count
// (namespace 0). That also keeps out Portal:Current events, the eval's
// answer key, which must never feed detection.
func Keep(e bus.Edit) (ok bool, drop string) {
	switch {
	case e.Namespace != 0:
		return false, DropNamespace
	case e.Bot:
		return false, DropBot
	}
	return true, ""
}
