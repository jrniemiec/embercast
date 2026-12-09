package cluster

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/embed"
)

const dims = 16

var t0 = time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)

// post returns a post about story (a basis direction) plus noise; with
// noise 0.1 its cosine with the story direction is about 0.93, and with
// another story's about 0.
func post(r *rand.Rand, story int, author string, at time.Time) bus.Vector {
	v := make([]float32, dims)
	for i := range v {
		v[i] = float32(r.NormFloat64() * 0.1)
	}
	v[story] += 1
	embed.Normalize(v)
	return bus.Vector{
		At: at, URI: fmt.Sprintf("at://%s/%d", author, r.Uint64()),
		Author: author, Text: "text", Model: "m", Vector: v,
	}
}

func assign(t *testing.T, s *Set, v bus.Vector, now time.Time) (*Cluster, bool) {
	t.Helper()
	c, isNew, err := s.Assign(v, now)
	if err != nil {
		t.Fatal(err)
	}
	return c, isNew
}

func TestSameStoryJoinsOtherStoriesSplit(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	s := NewSet(DefaultConfig())
	ids := map[int]string{}
	for i := range 300 {
		story := i % 3
		at := t0.Add(time.Duration(i) * time.Second)
		c, _ := assign(t, s, post(r, story, fmt.Sprintf("a%d", i), at), at)
		if id, ok := ids[story]; ok && id != c.ID {
			t.Fatalf("post %d of story %d went to %s, want %s", i, story, c.ID, id)
		}
		ids[story] = c.ID
	}
	if s.Len() != 3 {
		t.Fatalf("live clusters = %d, want 3", s.Len())
	}
	for _, c := range s.Clusters() {
		if c.Posts() != 100 || c.Authors() != 100 || c.Total != 100 {
			t.Errorf("%s: posts %d, authors %d, total %d, want 100 each", c.ID, c.Posts(), c.Authors(), c.Total)
		}
		if len(c.Samples) != DefaultSamples {
			t.Errorf("%s: %d samples, want %d", c.ID, len(c.Samples), DefaultSamples)
		}
	}
}

func TestBelowThresholdStartsNew(t *testing.T) {
	s := NewSet(DefaultConfig())
	a := bus.Vector{URI: "at://a", Author: "a", At: t0, Vector: []float32{1, 0}}
	// cosine 0.6 with a: below 0.70
	b := bus.Vector{URI: "at://b", Author: "b", At: t0, Vector: []float32{0.6, 0.8}}
	assign(t, s, a, t0)
	if _, isNew := assign(t, s, b, t0); !isNew {
		t.Fatal("b joined a at cosine 0.6")
	}
	// cosine 0.8 with a, 0.96 with b: joins b
	c := bus.Vector{URI: "at://c", Author: "c", At: t0, Vector: []float32{0.8, 0.6}}
	got, isNew := assign(t, s, c, t0)
	if isNew || got.Samples[0].URI != "at://b" {
		t.Fatalf("c went to %+v (new %v), want b's cluster", got.Samples, isNew)
	}
}

func TestAuthorCountedOnce(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	s := NewSet(DefaultConfig())
	var c *Cluster
	for i := range 20 {
		c, _ = assign(t, s, post(r, 0, "bot", t0), t0.Add(time.Duration(i)*time.Second))
	}
	if c.Posts() != 20 || c.Authors() != 1 || len(c.Samples) != 1 {
		t.Fatalf("posts %d, authors %d, samples %d, want 20, 1, 1", c.Posts(), c.Authors(), len(c.Samples))
	}
}

func TestLateDroppedFutureClamped(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	s := NewSet(DefaultConfig())
	now := t0.Add(2 * time.Hour)
	if c, _ := assign(t, s, post(r, 0, "a", t0), now); c != nil {
		t.Fatal("post older than the window was assigned")
	}
	c, _ := assign(t, s, post(r, 1, "b", now.Add(30*time.Minute)), now)
	if !c.Born.Equal(now) {
		t.Fatalf("future post born %v, want %v", c.Born, now)
	}
}

func TestWrongLengthFails(t *testing.T) {
	s := NewSet(DefaultConfig())
	s.Assign(bus.Vector{URI: "at://a", At: t0, Vector: []float32{1, 0}}, t0)
	if _, _, err := s.Assign(bus.Vector{URI: "at://b", At: t0, Vector: []float32{1, 0, 0}}, t0); err == nil {
		t.Fatal("no error for a vector of another length")
	}
}

func TestEvict(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	s := NewSet(DefaultConfig())
	single, _ := assign(t, s, post(r, 0, "a", t0), t0)
	joined, _ := assign(t, s, post(r, 1, "b", t0), t0)
	assign(t, s, post(r, 1, "c", t0.Add(time.Minute)), t0.Add(time.Minute))

	if out := s.Evict(t0.Add(29 * time.Minute)); len(out) != 0 {
		t.Fatalf("evicted %d at 29 min, want 0", len(out))
	}
	out := s.Evict(t0.Add(30 * time.Minute))
	if len(out) != 1 || out[0] != single {
		t.Fatalf("evicted %v at 30 min, want the singleton", out)
	}
	// the joined cluster's posts are in the 12:00 bucket, which leaves a
	// 1 h window once now passes 13:05
	if out := s.Evict(t0.Add(64 * time.Minute)); len(out) != 0 {
		t.Fatalf("evicted %d at 64 min, want 0", len(out))
	}
	out = s.Evict(t0.Add(65 * time.Minute))
	if len(out) != 1 || out[0] != joined || s.Len() != 0 {
		t.Fatalf("evicted %v at 65 min (live %d), want the joined cluster and none left", out, s.Len())
	}
}

func TestWindowExpire(t *testing.T) {
	w := NewWindow(5 * time.Minute)
	w.Add(t0, "a", nil)
	w.Add(t0.Add(4*time.Minute), "b", nil)
	w.Add(t0.Add(6*time.Minute), "a", nil)
	w.Expire(t0.Add(5 * time.Minute)) // drops the 12:00 bucket
	if w.Posts() != 1 || w.Authors() != 1 {
		t.Fatalf("posts %d, authors %d, want 1, 1", w.Posts(), w.Authors())
	}
}

func TestIDFromFirstURI(t *testing.T) {
	v := bus.Vector{URI: "at://x", At: t0, Vector: []float32{1, 0}}
	a, _ := assign(t, NewSet(DefaultConfig()), v, t0)
	b, _ := assign(t, NewSet(DefaultConfig()), v, t0)
	if a.ID != b.ID || len(a.ID) != 13 {
		t.Fatalf("ids %q and %q, want equal and 13 chars", a.ID, b.ID)
	}
}

func TestDefaultConfigValid(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Fatal(err)
	}
}

// TestParallelScanMatchesSequential checks nearest's split scan against a
// plain one on enough clusters to take the parallel path.
func TestParallelScanMatchesSequential(t *testing.T) {
	r := rand.New(rand.NewPCG(19, 20))
	s := NewSet(DefaultConfig())
	for range parallelFrom + 123 {
		v := make([]float32, dims)
		for i := range v {
			v[i] = float32(r.NormFloat64())
		}
		embed.Normalize(v)
		s.live = append(s.live, &Cluster{centroid: v})
	}
	for range 50 {
		q := post(r, r.IntN(dims), "a", t0).Vector
		got, gs := s.nearest(q)
		want, ws := scan(s.live, q)
		if got != want || gs != ws {
			t.Fatalf("parallel %p %v, sequential %p %v", got, gs, want, ws)
		}
	}
}

// Links counts distinct authors per article, one URL however it is tagged,
// and forgets a link once its posts leave the window.
func TestWindowLinks(t *testing.T) {
	w := NewWindow(5 * time.Minute)
	art := func(u string) *bus.Card { return &bus.Card{URL: u, Title: "Quake hits Valparaiso"} }
	w.Add(t0, "a", art("https://news.example/quake?utm_source=bsky"))
	w.Add(t0.Add(time.Minute), "b", art("https://news.example/quake#top"))
	w.Add(t0.Add(time.Minute), "b", art("https://news.example/quake")) // the same author again
	w.Add(t0.Add(6*time.Minute), "c", art("https://other.example/x"))
	w.Add(t0.Add(6*time.Minute), "d", nil)

	got := w.Links(3)
	if len(got) != 2 || got[0].Shares != 2 || got[0].Title != "Quake hits Valparaiso" || got[1].Shares != 1 {
		t.Fatalf("links: %+v", got)
	}
	if got[0].URL != "https://news.example/quake?utm_source=bsky" {
		t.Errorf("URL is the first card's: %q", got[0].URL)
	}
	if len(w.Links(1)) != 1 {
		t.Error("Links(1) returned more than 1")
	}
	w.Expire(t0.Add(5 * time.Minute))
	if got := w.Links(3); len(got) != 1 || got[0].URL != "https://other.example/x" {
		t.Errorf("after expire: %+v", got)
	}
}

func TestLinkKey(t *testing.T) {
	for in, want := range map[string]string{
		"https://a.example/p?utm_source=x&utm_medium=y": "https://a.example/p",
		"https://www.youtube.com/watch?v=1&utm_x=2#t":   "https://www.youtube.com/watch?v=1",
		"https://a.example/p":                           "https://a.example/p",
	} {
		if got := linkKey(in); got != want {
			t.Errorf("linkKey(%q) = %q, want %q", in, got, want)
		}
	}
}

// adultSet returns a Set with share 0.2 and the default tags, and posts n
// posts of story 0 at t0, one per author a0, a1, …; mark(i) dresses post i.
func adultSet(t *testing.T, n int, mark func(i int, v *bus.Vector)) (*Set, *Cluster) {
	t.Helper()
	r := rand.New(rand.NewPCG(5, 6))
	s := NewSet(DefaultConfig())
	var c *Cluster
	for i := range n {
		v := post(r, 0, fmt.Sprintf("a%d", i), t0)
		mark(i, &v)
		c, _ = assign(t, s, v, t0)
	}
	return s, c
}

func TestAdultByShare(t *testing.T) {
	// 10 posts: 1 labelled, 1 tagged = 20%: adult by labels and tags.
	_, c := adultSet(t, 10, func(i int, v *bus.Vector) {
		switch i {
		case 0:
			v.Labels = []string{"porn"}
		case 1:
			v.Tags = []string{"travel", "nsfw"}
		}
	})
	if adult, by := c.Adult(); !adult || fmt.Sprint(by) != "[labels tags]" {
		t.Errorf("adult %v by %v, want true by [labels tags]", adult, by)
	}

	// 1 of 10 = 10%: not adult, and no signal is named.
	_, c = adultSet(t, 10, func(i int, v *bus.Vector) {
		if i == 0 {
			v.Labels = []string{"sexual"}
		}
	})
	if adult, by := c.Adult(); adult || by != nil {
		t.Errorf("adult %v by %v, want false", adult, by)
	}
}

// !no-unauthenticated is a self-label, but not an adult one.
func TestAdultIgnoresOtherLabels(t *testing.T) {
	_, c := adultSet(t, 2, func(i int, v *bus.Vector) { v.Labels = []string{"!no-unauthenticated"} })
	if adult, _ := c.Adult(); adult {
		t.Error("adult from !no-unauthenticated")
	}
}

// An author's tagged post marks their later posts, until AdultAuthorTTL.
func TestAdultAuthorMemory(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	s := NewSet(DefaultConfig())
	v := post(r, 1, "spammer", t0) // another story, so it does not join below
	v.Tags = []string{"OnlyFans"}  // tags are lower-cased by the reader; this one is not a match
	assign(t, s, v, t0)
	if _, ok := s.marked["spammer"]; ok {
		t.Fatal("an upper-case tag marked the author")
	}
	v.Tags = []string{"onlyfans"}
	assign(t, s, v, t0)

	later := t0.Add(time.Hour)
	c, _ := assign(t, s, post(r, 0, "spammer", later), later)
	if _, _, authors := c.win.Marked(); authors != 1 {
		t.Errorf("posts marked by author = %d, want 1", authors)
	}
	if adult, by := c.Adult(); !adult || fmt.Sprint(by) != "[authors]" {
		t.Errorf("adult %v by %v, want true by [authors]", adult, by)
	}

	s.Evict(t0.Add(DefaultAdultAuthorTTL))
	if _, ok := s.marked["spammer"]; ok {
		t.Error("author still remembered after adult_author_ttl")
	}
}

// The LLM's sexual flag is enough on its own; marks expire with the window.
func TestAdultByLLMAndExpiry(t *testing.T) {
	s, c := adultSet(t, 5, func(i int, v *bus.Vector) { v.Labels = []string{"nudity"} })
	c.Label.Sexual, c.Label.Kind = true, "spam"
	if adult, by := c.Adult(); !adult || fmt.Sprint(by) != "[labels llm]" {
		t.Errorf("adult %v by %v, want true by [labels llm]", adult, by)
	}
	c.Label.Sexual = false
	s.Evict(t0.Add(DefaultWindow + DefaultBucket))
	if l, tg, a := c.win.Marked(); l+tg+a != 0 {
		t.Errorf("marks after the window: %d %d %d", l, tg, a)
	}
}

// Snapshot carries the flag to bsky.clusters.
func TestSnapshotAdult(t *testing.T) {
	_, c := adultSet(t, 3, func(i int, v *bus.Vector) { v.Tags = []string{"porn"} })
	m := Snapshot(Update{Cluster: c})
	if !m.Adult || fmt.Sprint(m.AdultBy) != "[tags]" {
		t.Errorf("snapshot adult %v by %v", m.Adult, m.AdultBy)
	}
}

// A story is never adult by the LLM alone, as for the Andrew Tate charges
// on 2026-12-09: news and live_event ignore its sexual flag.
func TestAdultLLMIgnoredForStories(t *testing.T) {
	_, c := adultSet(t, 5, func(int, *bus.Vector) {})
	for _, kind := range []string{"news", "live_event"} {
		c.Label = Label{Kind: kind, Sexual: true}
		if adult, by := c.Adult(); adult {
			t.Errorf("%s: adult by %v", kind, by)
		}
	}
	c.Label = Label{Kind: "other", Sexual: true}
	if adult, by := c.Adult(); !adult || fmt.Sprint(by) != "[llm]" {
		t.Errorf("other: adult %v by %v, want true by [llm]", adult, by)
	}
}
