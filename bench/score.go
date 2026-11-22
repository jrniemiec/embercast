package bench

import (
	"slices"

	"github.com/jrniemiec/embercast/embed"
)

// Range is where a set of cosine scores falls: the 5th, 50th (median) and
// 95th percentiles.
type Range struct {
	P5, P50, P95 float64
}

// Scores are one model's measures over a golden set.
type Scores struct {
	Posts      int     // story posts scored
	Stories    int     //
	AUC        float64 // chance a random same-story pair scores above a random different-story pair; 0.5 is chance
	Neighbours float64 // mean share of a story post's k nearest posts from its own story; k = min(10, story size - 1)
	Same       Range   // two posts of one story
	Other      Range   // posts of two different stories
	Unrelated  Range   // a story post and an unrelated post
}

// Score measures vecs (unit vectors, one per post). Different-story pairs
// are story–story across stories and story–unrelated; unrelated–unrelated
// pairs have no label (two random posts may share a topic) and are left out.
// With noBot, posts of bot stories are left out entirely.
func Score(posts []Post, vecs [][]float32, noBot bool) Scores {
	var story, all []int
	size := map[string]int{}
	for i, p := range posts {
		switch {
		case p.Kind != "story":
			all = append(all, i)
		case !(noBot && p.Bot):
			story = append(story, i)
			all = append(all, i)
			size[p.Story]++
		}
	}

	var same, other, unrel []float64
	var nb float64
	near := make([]nearPost, 0, len(all))
	for _, i := range story {
		near = near[:0]
		for _, j := range all {
			if j == i {
				continue
			}
			s := embed.Dot(vecs[i], vecs[j])
			isStory := posts[j].Kind == "story"
			match := isStory && posts[j].Story == posts[i].Story
			near = append(near, nearPost{s, match})
			switch {
			case !isStory:
				unrel = append(unrel, float64(s))
			case j < i: // each story pair once
			case match:
				same = append(same, float64(s))
			default:
				other = append(other, float64(s))
			}
		}
		nb += neighbours(near, size[posts[i].Story]-1)
	}
	return Scores{
		Posts:      len(story),
		Stories:    len(size),
		AUC:        AUC(same, append(slices.Clone(other), unrel...)),
		Neighbours: nb / float64(len(story)),
		Same:       rangeOf(same),
		Other:      rangeOf(other),
		Unrelated:  rangeOf(unrel),
	}
}

// nearPost is one other post's score against a story post, and whether it is
// from the same story.
type nearPost struct {
	s     float32
	match bool
}

// neighbours is the share of the k highest-scoring posts in near that share
// the story, k = min(10, others), others being how many other posts the
// story has. It sorts near.
func neighbours(near []nearPost, others int) float64 {
	k := min(10, others, len(near))
	if k <= 0 {
		return 0
	}
	slices.SortFunc(near, func(a, b nearPost) int {
		switch {
		case a.s > b.s:
			return -1
		case a.s < b.s:
			return 1
		}
		return 0
	})
	hits := 0
	for _, n := range near[:k] {
		if n.match {
			hits++
		}
	}
	return float64(hits) / float64(k)
}

// AUC is the chance that a random score from pos is above a random score
// from neg, ties counting half (the Mann–Whitney U statistic over
// len(pos)·len(neg)).
func AUC(pos, neg []float64) float64 {
	if len(pos) == 0 || len(neg) == 0 {
		return 0
	}
	type sc struct {
		v   float64
		pos bool
	}
	all := make([]sc, 0, len(pos)+len(neg))
	for _, v := range pos {
		all = append(all, sc{v, true})
	}
	for _, v := range neg {
		all = append(all, sc{v, false})
	}
	slices.SortFunc(all, func(a, b sc) int {
		switch {
		case a.v < b.v:
			return -1
		case a.v > b.v:
			return 1
		}
		return 0
	})
	var rankSum float64
	for i := 0; i < len(all); {
		j := i
		for j < len(all) && all[j].v == all[i].v {
			j++
		}
		rank := float64(i+j+1) / 2 // mean of ranks i+1 … j
		for k := i; k < j; k++ {
			if all[k].pos {
				rankSum += rank
			}
		}
		i = j
	}
	np, nn := float64(len(pos)), float64(len(neg))
	return (rankSum - np*(np+1)/2) / (np * nn)
}

func rangeOf(v []float64) Range {
	if len(v) == 0 {
		return Range{}
	}
	s := slices.Clone(v)
	slices.Sort(s)
	at := func(p float64) float64 { return s[int(p*float64(len(s)-1)+0.5)] }
	return Range{at(0.05), at(0.50), at(0.95)}
}
