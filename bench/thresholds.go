package bench

import (
	"math"
	"path/filepath"
	"slices"

	"github.com/jrniemiec/embercast/embed"
)

// Pairs returns the cosine of every same-story pair and every
// different-story pair (story–story across stories, and story–unrelated),
// as Score counts them. With noBot, bot stories are left out.
func Pairs(posts []Post, vecs [][]float32, noBot bool) (same, diff []float64) {
	keep := func(p Post) bool { return p.Kind != "story" || !(noBot && p.Bot) }
	for i, p := range posts {
		if p.Kind != "story" || !keep(p) {
			continue
		}
		for j, q := range posts {
			if j == i || !keep(q) {
				continue
			}
			s := float64(embed.Dot(vecs[i], vecs[j]))
			switch {
			case q.Kind != "story":
				diff = append(diff, s)
			case j < i: // each story pair once
			case q.Story == p.Story:
				same = append(same, s)
			default:
				diff = append(diff, s)
			}
		}
	}
	slices.Sort(same)
	slices.Sort(diff)
	return same, diff
}

// Above is the share of sorted scores at or above t.
func Above(sorted []float64, t float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i, _ := slices.BinarySearch(sorted, t)
	return float64(len(sorted)-i) / float64(len(sorted))
}

// AtRate is the lowest score t in sorted with at most rate of the scores at
// or above it: the cutoff that lets rate of them through.
func AtRate(sorted []float64, rate float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	i := min(int(math.Ceil((1-rate)*float64(n))), n-1)
	for i < n-1 && Above(sorted, sorted[i]) > rate { // ties
		i++
	}
	return sorted[i]
}

// LoadVectors reads the vectors bench embed saved for model name in out.
func LoadVectors(out, name string, posts []Post) ([][]float32, error) {
	vecs, _, err := loadVectors(filepath.Join(out, "vectors_"+name+".parquet"),
		filepath.Join(out, "vectors_"+name+".json"), posts)
	return vecs, err
}
