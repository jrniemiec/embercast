package cluster

import (
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

// Window counts one cluster's posts, distinct authors and shared link cards
// in time buckets of a fixed width, by the posts' event time. Expire drops
// whole buckets once they fall out of the window.
type Window struct {
	width   time.Duration
	buckets map[time.Time][]entry     // the posts of each bucket, by bucket start
	authors map[string]int            // posts per author, over all kept buckets
	shares  map[string]map[string]int // link card URL (see linkKey) → author → posts
	cards   map[string]bus.Card       // link card URL → the first card seen for it
	posts   int
	marked  [markAuthors + 1]int // posts in the window by mark
}

type entry struct {
	author string
	link   string // linkKey of the post's card; empty without one
	mark   mark
}

// mark is why a post counts as adult, for Cluster.Adult.
type mark uint8

const (
	markNone    mark = iota
	markLabels       // an adult self-label (AdultLabels)
	markTags         // an adult hashtag (Config.AdultTags)
	markAuthors      // neither, but its author posted a labelled or tagged post lately
)

// NewWindow returns an empty Window with buckets of width.
func NewWindow(width time.Duration) Window {
	return Window{width: width, buckets: make(map[time.Time][]entry), authors: make(map[string]int),
		shares: make(map[string]map[string]int), cards: make(map[string]bus.Card)}
}

// Add counts one post by author at time at, with its link card or nil.
func (w *Window) Add(at time.Time, author string, card *bus.Card) {
	w.addMarked(at, author, card, markNone)
}

// addMarked is Add with the post's adult mark.
func (w *Window) addMarked(at time.Time, author string, card *bus.Card, m mark) {
	e := entry{author: author, mark: m}
	w.marked[m]++
	if card != nil {
		e.link = linkKey(card.URL)
		if w.shares[e.link] == nil {
			w.shares[e.link] = make(map[string]int)
			w.cards[e.link] = *card
		}
		w.shares[e.link][author]++
	}
	b := at.Truncate(w.width)
	w.buckets[b] = append(w.buckets[b], e)
	w.authors[author]++
	w.posts++
}

// Expire drops every bucket that ends at or before from.
func (w *Window) Expire(from time.Time) {
	for b, es := range w.buckets {
		if b.Add(w.width).After(from) {
			continue
		}
		for _, e := range es {
			if w.authors[e.author]--; w.authors[e.author] == 0 {
				delete(w.authors, e.author)
			}
			w.marked[e.mark]--
			if e.link == "" {
				continue
			}
			by := w.shares[e.link]
			if by[e.author]--; by[e.author] == 0 {
				delete(by, e.author)
			}
			if len(by) == 0 {
				delete(w.shares, e.link)
				delete(w.cards, e.link)
			}
		}
		w.posts -= len(es)
		delete(w.buckets, b)
	}
}

// Posts returns the posts in the window.
func (w *Window) Posts() int { return w.posts }

// Marked returns the posts in the window marked by a self-label, by a
// hashtag, and by their author only.
func (w *Window) Marked() (labels, tags, authors int) {
	return w.marked[markLabels], w.marked[markTags], w.marked[markAuthors]
}

// Authors returns the distinct authors in the window: one bot is one voice.
func (w *Window) Authors() int { return len(w.authors) }

// Links returns the n link cards shared by the most distinct authors in the
// window, most shared first, ties by URL so a replay gives the same order.
func (w *Window) Links(n int) []bus.SharedLink {
	out := make([]bus.SharedLink, 0, len(w.shares))
	for k, by := range w.shares {
		c := w.cards[k]
		out = append(out, bus.SharedLink{URL: c.URL, Title: c.Title, Description: c.Description, Shares: len(by)})
	}
	slices.SortFunc(out, func(a, b bus.SharedLink) int {
		if a.Shares != b.Shares {
			return b.Shares - a.Shares
		}
		return strings.Compare(a.URL, b.URL)
	})
	return out[:min(n, len(out))]
}

// linkKey is the URL that counts as one link: without its fragment and its
// utm_ tracking parameters, which differ between shares of one article.
func linkKey(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	u.Fragment = ""
	if q := u.Query(); len(q) > 0 {
		for k := range q {
			if strings.HasPrefix(k, "utm_") {
				q.Del(k)
			}
		}
		u.RawQuery = q.Encode()
	}
	return u.String()
}
