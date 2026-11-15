package cluster

import "time"

// Window counts one cluster's posts and distinct authors in time buckets of
// a fixed width, by the posts' event time. Expire drops whole buckets once
// they fall out of the window.
type Window struct {
	width   time.Duration
	buckets map[time.Time][]string // authors of each post, by bucket start
	authors map[string]int         // posts per author, over all kept buckets
	posts   int
}

// NewWindow returns an empty Window with buckets of width.
func NewWindow(width time.Duration) Window {
	return Window{width: width, buckets: make(map[time.Time][]string), authors: make(map[string]int)}
}

// Add counts one post by author at time at.
func (w *Window) Add(at time.Time, author string) {
	b := at.Truncate(w.width)
	w.buckets[b] = append(w.buckets[b], author)
	w.authors[author]++
	w.posts++
}

// Expire drops every bucket that ends at or before from.
func (w *Window) Expire(from time.Time) {
	for b, authors := range w.buckets {
		if b.Add(w.width).After(from) {
			continue
		}
		for _, a := range authors {
			if w.authors[a]--; w.authors[a] == 0 {
				delete(w.authors, a)
			}
		}
		w.posts -= len(authors)
		delete(w.buckets, b)
	}
}

// Posts returns the posts in the window.
func (w *Window) Posts() int { return w.posts }

// Authors returns the distinct authors in the window: one bot is one voice.
func (w *Window) Authors() int { return len(w.authors) }
