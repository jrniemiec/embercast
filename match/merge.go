package match

import (
	"time"

	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/event"
)

// DefaultMergeCosine is the cosine similarity at which two open events
// merge through a pair of their clusters: stricter than JoinCosine, since a
// wrong merge joins two whole events, not one sighting.
const DefaultMergeCosine = 0.75

// DefaultPageMergeCosine is the cosine similarity at which two open events
// merge through a pair that includes a page: stricter than PageJoinCosine,
// and with no word rule.
const DefaultPageMergeCosine = 0.65

// Reasons for a Link, for the log.
const (
	LinkClusters = "clusters" // two clusters at least MergeCosine similar, both of a story kind
	LinkPage     = "page"     // a page and a cluster or page at least PageMergeCosine similar
)

// Link is the best pair of sightings that makes two open events one story.
type Link struct {
	A, B       *event.Event
	ARef, BRef string // the sightings' refs
	Cosine     float64
	Reason     string
}

// Merged is one group of open events Merge made into one: Into is the
// oldest and holds every sighting now; From are closed, with MergedInto set.
type Merged struct {
	Into   *event.Event
	Change event.Change // Into's change: confirmed or refreshed if any merge did that, else updated
	From   []*event.Event
	Links  []Link
}

// Merge finds the open events that are one story, split because their
// first sightings each opened an event before either was there to join,
// and folds each connected group into its oldest event, whose ID survives.
// Two events are linked when some pair of their sightings passes the rule:
// two clusters at least MergeCosine similar, both of a story kind (and
// both events too), or a pair with a page at least PageMergeCosine
// similar; their spans are within OpenWindow; and the younger started at
// most OpenWindow after the older (see young). A group is every event
// linked to another in it, so A-B and B-C merge A, B and C. Only pairs
// with an event opened or changed since the last Merge are compared: the
// others were compared already. Returns the groups, oldest first.
func (w *Window) Merge(now time.Time) []Merged {
	if len(w.touched) == 0 {
		return nil
	}
	es := w.Events()
	parent := make(map[string]string, len(es))
	var find func(id string) string
	find = func(id string) string {
		p, ok := parent[id]
		if !ok || p == id {
			return id
		}
		root := find(p)
		parent[id] = root
		return root
	}
	var links []Link
	linked := make(map[string]bool)
	for i, a := range es {
		for _, b := range es[i+1:] {
			if !w.touched[a.ID] && !w.touched[b.ID] {
				continue
			}
			if l, ok := w.link(a, b); ok {
				links = append(links, l)
				linked[a.ID], linked[b.ID] = true, true
				ra, rb := find(a.ID), find(b.ID)
				if ra != rb {
					parent[rb] = ra
				}
			}
		}
	}
	w.touched = make(map[string]bool)
	if len(links) == 0 {
		return nil
	}

	// Groups in oldest-first order: es is sorted, so the first member seen
	// is the oldest.
	byRoot := make(map[string]*Merged)
	var out []*Merged
	for _, e := range es {
		if !linked[e.ID] {
			continue
		}
		r := find(e.ID)
		m := byRoot[r]
		if m == nil {
			m = &Merged{Into: e, Change: event.ChangeUpdated}
			byRoot[r] = m
			out = append(out, m)
			continue
		}
		m.From = append(m.From, e)
	}
	for _, l := range links {
		m := byRoot[find(l.A.ID)]
		m.Links = append(m.Links, l)
	}

	res := make([]Merged, 0, len(out))
	for _, m := range out {
		w.unindex(m.Into)
		for _, o := range m.From {
			w.unindex(o)
			delete(w.events, o.ID)
			switch ch := m.Into.Merge(o, now); {
			case ch == event.ChangeConfirmed:
				m.Change = ch
			case ch == event.ChangeRefreshed && m.Change != event.ChangeConfirmed:
				m.Change = ch
			}
		}
		w.index(m.Into)
		w.touched[m.Into.ID] = true
		res = append(res, *m)
	}
	return res
}

// link returns the most similar pair of a's and b's sightings that passes
// the merge rule (see Merge).
func (w *Window) link(a, b *event.Event) (Link, bool) {
	best := Link{A: a, B: b}
	older, younger := a, b
	if younger.FirstSeen.Before(older.FirstSeen) {
		older, younger = b, a
	}
	if eventGap(a, b) > w.cfg.Event.OpenWindow || !young(older, younger.FirstSeen, w.cfg.Event.OpenWindow) {
		return best, false
	}
	storyEvents := storyKind(a.Kind) && storyKind(b.Kind)
	for _, sa := range a.Sightings {
		for _, sb := range b.Sightings {
			if len(sa.Vector) == 0 || len(sa.Vector) != len(sb.Vector) {
				continue
			}
			cos := float64(embed.Dot(sa.Vector, sb.Vector))
			if cos <= best.Cosine {
				continue
			}
			reason := LinkPage
			if event.FamilyOf(sa.Source) == event.FamilySocial && event.FamilyOf(sb.Source) == event.FamilySocial {
				if !storyEvents || !storyKind(sa.Kind) || !storyKind(sb.Kind) || cos < w.cfg.MergeCosine {
					continue
				}
				reason = LinkClusters
			} else if cos < w.cfg.PageMergeCosine {
				continue
			}
			best.ARef, best.BRef, best.Cosine, best.Reason = sa.Ref, sb.Ref, cos, reason
		}
	}
	return best, best.Reason != ""
}

// eventGap returns the time between a's span and b's, zero if they overlap.
func eventGap(a, b *event.Event) time.Duration {
	return max(b.FirstSeen.Sub(a.LastSeen()), a.FirstSeen.Sub(b.LastSeen()), 0)
}
