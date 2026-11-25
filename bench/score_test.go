package bench

import (
	"math"
	"testing"
)

func TestAUC(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pos, neg []float64
		want     float64
	}{
		{"separated", []float64{0.9, 0.8}, []float64{0.1, 0.2, 0.3}, 1},
		{"reversed", []float64{0.1}, []float64{0.5, 0.6}, 0},
		{"ties count half", []float64{0.5}, []float64{0.5}, 0.5},
		{"one of two above", []float64{0.4}, []float64{0.3, 0.6}, 0.5},
		{"empty", nil, []float64{1}, 0},
	} {
		if got := AUC(tc.pos, tc.neg); math.Abs(got-tc.want) > 1e-9 {
			t.Errorf("%s: AUC = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Two stories of two posts each and one unrelated post, in 2-d: story a
// points right, story b up, the unrelated post in between.
func TestScore(t *testing.T) {
	posts := []Post{
		{Kind: "story", Story: "a", URI: "1"},
		{Kind: "story", Story: "a", URI: "2"},
		{Kind: "story", Story: "b", URI: "3", Bot: true},
		{Kind: "story", Story: "b", URI: "4", Bot: true},
		{Kind: "unrelated", URI: "5"},
	}
	r := float32(math.Sqrt(0.5))
	vecs := [][]float32{{1, 0}, {0.995, 0.0998}, {0, 1}, {0.0998, 0.995}, {r, r}}

	s := Score(posts, vecs, false)
	if s.Posts != 4 || s.Stories != 2 {
		t.Fatalf("posts, stories = %d, %d; want 4, 2", s.Posts, s.Stories)
	}
	if s.AUC != 1 {
		t.Errorf("AUC = %v, want 1: every same-story pair is closer than any other", s.AUC)
	}
	if s.Neighbours != 1 {
		t.Errorf("neighbours = %v, want 1: each post's nearest (k = 1) is its partner", s.Neighbours)
	}
	if s.Same.P50 < 0.99 || s.Other.P95 > 0.2 {
		t.Errorf("same %+v, other %+v", s.Same, s.Other)
	}

	nb := Score(posts, vecs, true)
	if nb.Posts != 2 || nb.Stories != 1 {
		t.Errorf("without bots: posts, stories = %d, %d; want 2, 1", nb.Posts, nb.Stories)
	}
}

func TestRangeOf(t *testing.T) {
	v := make([]float64, 101)
	for i := range v {
		v[i] = float64(100 - i)
	}
	if got := rangeOf(v); got != (Range{5, 50, 95}) {
		t.Errorf("rangeOf = %+v", got)
	}
}

func TestAboveAtRate(t *testing.T) {
	s := []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0}
	if got := Above(s, 0.75); got != 0.3 {
		t.Errorf("Above(0.75) = %v, want 0.3", got)
	}
	if got := AtRate(s, 0.3); got != 0.8 {
		t.Errorf("AtRate(0.3) = %v, want 0.8", got)
	}
	if got := Above(s, AtRate(s, 0.25)); got > 0.25 {
		t.Errorf("AtRate(0.25) lets %v through", got)
	}
	if got := AtRate([]float64{0.5, 0.5, 0.5, 0.9}, 0.5); got != 0.9 {
		t.Errorf("ties: AtRate = %v, want 0.9", got)
	}
}
