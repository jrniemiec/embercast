// Package embed turns posts into vectors: lists of numbers where texts that
// mean similar things land close together. It prepares each post's text,
// skips texts it has embedded recently, sends the rest to the model in
// batches, several at once, and normalizes what comes back.
package embed

import (
	"context"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
)

// Defaults for the embed config section.
const (
	DefaultBatch       = 128    // texts per call
	DefaultConcurrency = 4      // calls in flight
	DefaultSeen        = 20_000 // texts remembered: ~40 MB of 512-number vectors
	DefaultMinRunes    = 16     // prepared text shorter than this is not embedded
	DefaultMaxRunes    = 1000   // a Bluesky post is at most 300 graphemes
)

// Embedder embeds posts with one model. Its methods are called from one
// goroutine; the calls it makes run concurrently.
type Embedder struct {
	Model       *OpenAI
	Batch       int
	Concurrency int
	MinRunes    int
	MaxRunes    int

	seen *Seen
}

// Stats counts what Embed did with the posts it was given.
type Stats struct {
	Posts    int // given
	Short    int // dropped: too little text left after Prepare
	Reused   int // a remembered or repeated text: no call needed
	Embedded int // texts sent to the model
	Calls    int
	Tokens   int
}

// Add adds b to s.
func (s *Stats) Add(b Stats) {
	s.Posts += b.Posts
	s.Short += b.Short
	s.Reused += b.Reused
	s.Embedded += b.Embedded
	s.Calls += b.Calls
	s.Tokens += b.Tokens
}

// NewEmbedder returns an Embedder remembering the last seen texts.
func NewEmbedder(m *OpenAI, batch, concurrency, seen, minRunes, maxRunes int) *Embedder {
	return &Embedder{Model: m, Batch: batch, Concurrency: concurrency,
		MinRunes: minRunes, MaxRunes: maxRunes, seen: NewSeen(seen)}
}

// Embed returns a vector message for every post with enough text, in the
// order given. On error it returns nothing: the caller has not committed
// these posts, so they are read and embedded again.
func (e *Embedder) Embed(ctx context.Context, posts []bus.Post) ([]bus.Vector, Stats, error) {
	st := Stats{Posts: len(posts)}

	// Prepare, and find the distinct texts not remembered.
	texts := make([]string, len(posts))
	vecs := make(map[string][]float32)
	var todo []string
	for i, p := range posts {
		t := Prepare(p.EmbedText(), e.MaxRunes)
		if len([]rune(t)) < e.MinRunes {
			st.Short++
			continue
		}
		texts[i] = t
		if _, ok := vecs[t]; ok {
			st.Reused++
			continue
		}
		if v, ok := e.seen.Get(t); ok {
			vecs[t] = v
			st.Reused++
			continue
		}
		vecs[t] = nil
		todo = append(todo, t)
	}

	got, calls, tokens, err := e.embedAll(ctx, todo)
	if err != nil {
		return nil, Stats{}, err
	}
	for i, t := range todo {
		Normalize(got[i])
		vecs[t] = got[i]
		e.seen.Put(t, got[i])
	}
	st.Embedded, st.Calls, st.Tokens = len(todo), calls, tokens
	count(e.Model.Model, st)

	out := make([]bus.Vector, 0, len(posts)-st.Short)
	for i, p := range posts {
		if texts[i] == "" {
			continue
		}
		out = append(out, bus.Vector{
			V: bus.VectorV, At: p.At, URI: p.URI, Author: p.Author,
			Text: p.Text, ReplyTo: p.ReplyTo, Card: p.Card, Links: p.Links,
			Labels: p.Labels, Tags: p.Tags,
			Model: e.Model.Model, Vector: vecs[texts[i]],
		})
	}
	return out, st, nil
}

// embedAll embeds texts in batches, up to Concurrency calls at a time, and
// returns the vectors in order. The first error cancels the calls still
// running.
func (e *Embedder) embedAll(ctx context.Context, texts []string) (vecs [][]float32, calls, tokens int, err error) {
	vecs = make([][]float32, len(texts))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		sem  = make(chan struct{}, e.Concurrency)
		ferr error
	)
	for start := 0; start < len(texts); start += e.Batch {
		end := min(start+e.Batch, len(texts))
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			t0 := time.Now()
			vs, tok, err := e.Model.Embed(ctx, texts[start:end])
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if ferr == nil {
					ferr = err
					cancel()
				}
				return
			}
			copy(vecs[start:end], vs)
			batchDuration.WithLabelValues(e.Model.Model).Observe(time.Since(t0).Seconds())
			calls++
			tokens += tok
			elog.Debug(elog.MsgEmbedded, elog.Model, e.Model.Model, elog.Count, end-start,
				elog.Tokens, tok, elog.Took, time.Since(t0).Round(time.Millisecond).String())
		}()
	}
	wg.Wait()
	if ferr != nil {
		return nil, 0, 0, ferr
	}
	return vecs, calls, tokens, nil
}
